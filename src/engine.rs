//! DuckDB-backed engine. The source file is *streamed* into an on-disk DuckDB
//! database (DuckDB's CSV reader is vectorised/parallel and never needs the
//! whole file in RAM). After that the UI only ever asks for small windows of rows.
//!
//! Layout inside the database file:
//!   data(...)   the imported rows (insertion order == file order, addressed by `rowid`)
//!   tags(rid)   rows the user ticked
//!   view(rid,pos) materialised result of the current filter+sort (rowid of every
//!               visible row and its position); only rowids are stored, so it is
//!               tiny compared to the data and DuckDB spills it to disk if needed.

use anyhow::{Context, Result, bail};
use duckdb::Connection;
use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};

/// Cells are capped at this many characters when sent to the UI.
pub const MAX_CELL_CHARS: usize = 4096;

#[derive(Clone, Debug)]
pub struct Column {
    pub name: String,
    pub dtype: String,
}

/// Everything that defines which rows are visible and in what order.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ViewSpec {
    /// Global search: case-insensitive substring over all columns.
    pub search: String,
    /// One filter per column. See `ColFilter`.
    pub col_filters: Vec<ColFilter>,
    /// (column index, descending) in priority order.
    pub sort: Vec<(usize, bool)>,
    pub tagged_only: bool,
    /// Filter expression in Timeline-Explorer style, evaluated by DuckDB. See `translate_query`.
    pub query: String,
    /// Group rows by these columns, outermost first (nested groups, collapsed by default).
    pub group: Vec<usize>,
}

#[derive(Clone, Debug)]
pub struct GroupHdr {
    /// Group id (unique across all levels).
    pub gpos: i64,
    /// Nesting depth, 0 = outermost.
    pub level: usize,
    pub label: String,
    pub count: u64,
    pub expanded: bool,
}

#[derive(Clone, Debug)]
pub struct Row {
    /// rowid in `data`; -1 for a group header line.
    pub rid: i64,
    pub cells: Vec<Option<String>>,
    /// 0 = no colour rule matched, k = rule k-1 (first match wins).
    pub rule: u8,
    pub group: Option<GroupHdr>,
}

#[derive(Clone, Copy, Debug)]
pub struct ViewInfo {
    /// Lines shown in the grid (group headers + expanded rows when grouped).
    pub visible: u64,
    /// Rows matching the filters (ignores grouping).
    pub matching: u64,
    /// False while only the first `QUICK_ROWS` matches are available and the full view is still being built.
    pub complete: bool,
}

/// Rows made available immediately (top-N / first-N) while the full view is built in the background.
pub const QUICK_ROWS: u64 = 100_000;

/// Group-by refuses columns with more distinct values than this (a group list that long is not browsable).
pub const MAX_GROUPS: i64 = 5_000_000;

/// "Expand all" also lists the data rows only up to this many matching rows.
pub const EXPAND_ALL_ROWS: i64 = 2_000_000;

pub struct Engine {
    conn: Connection,
    pub columns: Vec<Column>,
    pub total: u64,
    /// Rows in the current view.
    pub visible: u64,
    pub matching: u64,
    grouped: bool,
    /// True when the view is the identity (no filter, no sort): no view table needed.
    identity: bool,
    pub db_path: PathBuf,
    job_seq: u64,
    /// Interrupt handle of the running background build (cancelled when a newer view is requested).
    job: Option<(u64, std::sync::Arc<duckdb::InterruptHandle>)>,
    gctx: Option<GroupCtx>,
    pending_ctx: Option<GroupCtx>,
}

/// What expanding a group needs to know about the current grouped view.
#[derive(Clone)]
struct GroupCtx {
    where_sql: String,
    /// ORDER BY for the data rows inside a leaf group (always ends in rowid).
    order: String,
    sorted: bool,
    /// Quoted column name + descending flag, per nesting level.
    cols: Vec<(String, bool)>,
    /// Sequence handing out group ids.
    seq: String,
}

#[derive(Clone)]
pub struct Settings {
    pub memory_limit: String,
    pub threads: usize,
    pub cache_dir: PathBuf,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            memory_limit: "2GB".into(),
            threads: std::thread::available_parallelism().map(|n| n.get()).unwrap_or(2),
            cache_dir: std::env::temp_dir().join("timeline-explorer-rs"),
        }
    }
}

pub fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

pub fn quote_lit(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn configure(conn: &Connection, s: &Settings) -> Result<()> {
    let tmp = s.cache_dir.join("spill");
    std::fs::create_dir_all(&tmp)?;
    conn.execute_batch(&format!(
        "PRAGMA memory_limit={}; PRAGMA threads={}; PRAGMA temp_directory={};",
        quote_lit(&s.memory_limit),
        s.threads,
        quote_lit(&tmp.to_string_lossy())
    ))?;
    create_macros(conn)?;
    Ok(())
}

/// Helpers used by the filter language (case-insensitive, NULL-safe like Timeline Explorer). Per connection.
fn create_macros(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "CREATE OR REPLACE TEMP MACRO icontains(a, b) AS coalesce(strpos(lower(CAST(a AS VARCHAR)), lower(CAST(b AS VARCHAR))) > 0, false);
         CREATE OR REPLACE TEMP MACRO istartswith(a, b) AS coalesce(starts_with(lower(CAST(a AS VARCHAR)), lower(CAST(b AS VARCHAR))), false);
         CREATE OR REPLACE TEMP MACRO iendswith(a, b) AS coalesce(ends_with(lower(CAST(a AS VARCHAR)), lower(CAST(b AS VARCHAR))), false);
         CREATE OR REPLACE TEMP MACRO isnullorempty(a) AS (a IS NULL OR CAST(a AS VARCHAR) = '');
         CREATE OR REPLACE TEMP MACRO isnotnullorempty(a) AS (a IS NOT NULL AND CAST(a AS VARCHAR) <> '');",
    )?;
    Ok(())
}

/// Pull the column name out of DuckDB's `Error when converting column "X"` message.
fn failing_column(msg: &str) -> Option<String> {
    let i = msg.find("converting column \"")? + "converting column \"".len();
    let rest = &msg[i..];
    let j = rest.find("\"\n").or_else(|| rest.find("\". ")).or_else(|| rest.find('"'))?;
    Some(rest[..j].to_string())
}

fn first_line(s: &str) -> &str {
    s.lines().next().unwrap_or("error")
}

const IMPORT_VERSION: u32 = 2;

fn cache_key(path: &Path) -> Result<String> {
    let md = std::fs::metadata(path).with_context(|| format!("cannot stat {}", path.display()))?;
    let mtime = md.modified().ok().and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok());
    let mut h = DefaultHasher::new();
    IMPORT_VERSION.hash(&mut h); // bump when the importer changes in a way that alters the imported table
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf()).hash(&mut h);
    md.len().hash(&mut h);
    mtime.hash(&mut h);
    Ok(format!("{:016x}", h.finish()))
}

fn reader_sql(path: &Path, all_varchar: bool, lenient: bool, ragged: bool, dialect: &str, text_cols: &[String]) -> String {
    let p = quote_lit(&path.to_string_lossy());
    let ext = path.extension().and_then(|e| e.to_str()).unwrap_or("").to_ascii_lowercase();
    match ext.as_str() {
        "parquet" => format!("read_parquet({p})"),
        "json" | "jsonl" | "ndjson" => format!("read_json_auto({p})"),
        _ => format!(
            "read_csv({p}, header=true, null_padding={ragged}, sample_size=100000, \
             strict_mode={}, all_varchar={all_varchar}{}{}{dialect})",
            !lenient,
            // null_padding (short rows) does not work together with quoted newlines in the parallel scanner
            // (it errors or splits the value), so ragged files are read by one thread
            if ragged { ", parallel=false" } else { "" },
            if text_cols.is_empty() {
                String::new()
            } else {
                let m = text_cols.iter().map(|c| format!("{}: 'VARCHAR'", quote_lit(c))).collect::<Vec<_>>().join(", ");
                format!(", types={{{m}}}")
            }
        ),
    }
}

/// UTF-16 file (byte order mark)?
fn is_utf16(path: &Path) -> bool {
    use std::io::Read;
    let mut b = [0u8; 2];
    std::fs::File::open(path).and_then(|mut f| f.read_exact(&mut b)).is_ok() && (b == [0xFF, 0xFE] || b == [0xFE, 0xFF])
}

/// Copy `src` to `dst`, replacing every invalid UTF-8 byte sequence with U+FFFD. Streams line by line
/// (a line break byte never occurs inside a multi-byte character), so memory use stays small.
fn repair_utf8(src: &Path, dst: &Path) -> Result<()> {
    use std::io::{BufRead, BufReader, BufWriter, Write};
    let mut r = BufReader::with_capacity(8 << 20, std::fs::File::open(src)?);
    let mut w = BufWriter::with_capacity(8 << 20, std::fs::File::create(dst)?);
    let mut line = Vec::with_capacity(1 << 16);
    loop {
        line.clear();
        if r.read_until(b'\n', &mut line)? == 0 {
            break;
        }
                let text = String::from_utf8_lossy(&line);
        // Every row ends with a plain LF: DuckDB mis-detects mixed CRLF / LF files that contain multi-byte text.
        let body = text.strip_suffix('\n').unwrap_or(&text);
        let body = body.strip_suffix('\r').unwrap_or(body);
        let mut fixed = String::with_capacity(text.len());
        for c in body.chars() {
            fixed.push(if c == '\t' || !c.is_control() { c } else { '\u{FFFD}' });
        }
        fixed.push('\n');
        w.write_all(fixed.as_bytes())?;
    }
    w.flush()?;
    Ok(())
}

/// `, delim='…', quote='…', escape='…'` from sniffing the start of a CSV (quote / escape default to `"`).
fn csv_dialect(conn: &Connection, path: &Path) -> String {
    let ext = path.extension().and_then(|e| e.to_str()).unwrap_or("").to_ascii_lowercase();
    if matches!(ext.as_str(), "parquet" | "json" | "jsonl" | "ndjson") {
        return String::new();
    }
    let r = conn.query_row(
        &format!("SELECT Delimiter, Quote, Escape FROM sniff_csv({}, null_padding=true, max_line_size=67108864)", quote_lit(&path.to_string_lossy())),
        [],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?)),
    );
    let Ok((d, q, e)) = r else { return String::new() };
    let none = |s: &str| s.is_empty() || s == "(empty)";
    let q = if none(&q) { "\"".to_string() } else { q };
    let e = if none(&e) { q.clone() } else { e };
    let one = |s: &str| s.chars().count() == 1;
    if !(one(&d) && one(&q) && one(&e)) {
        return String::new();
    }
    format!(", delim={}, quote={}, escape={}", quote_lit(&d), quote_lit(&q), quote_lit(&e))
}

impl Engine {
    /// Open `path`, importing it (streaming) unless an up-to-date import is cached.
    /// `on_phase` is called with human-readable status strings.
    pub fn open(path: &Path, settings: &Settings, on_phase: &dyn Fn(&str)) -> Result<Engine> {
        std::fs::create_dir_all(&settings.cache_dir)?;
        let key = cache_key(path)?;
        let db_path = settings.cache_dir.join(format!("{key}.duckdb"));

        if !db_path.exists() {
            on_phase("Importing (streaming) …");
            let part = settings.cache_dir.join(format!("{key}.duckdb.part"));
            let _ = std::fs::remove_file(&part);
            let _ = std::fs::remove_file(part.with_extension("duckdb.part.wal"));
            {
                let conn = Connection::open(&part)?;
                configure(&conn, settings)?;
                // Strategy: keep auto-detected types. If a value deep in the file does not fit the
                // detected type of ONE column, force just that column to text and retry (so the other
                // columns stay numeric/timestamp). Only if that keeps failing, fall back to all-text,
                // and finally to lenient quote handling.
                // Fix the CSV dialect up front. Left to auto-detection from the first lines only, a quoted newline
                // that first appears deep in the file is read as a row break.
                let mut src = path.to_path_buf();
                let mut dialect = if is_utf16(path) { ", encoding='utf-16'".to_string() } else { csv_dialect(&conn, path) };
                let mut repaired = false;
                let mut raw_dialect = false;
                let mut max_line: u64 = 0; // 0 = DuckDB default (2 MB)
                let mut text_cols: Vec<String> = Vec::new();
                let mut stage = 0; // 0 = typed w/ per-column overrides, 1 = all text, 2 = all text + lenient
                let mut tries = 0;
                let mut ragged = false; // rows with too few columns: pad them, single-threaded
                loop {
                    tries += 1;
                    let _ = conn.execute_batch("DROP TABLE IF EXISTS data");
                    let sql = format!(
                        "CREATE TABLE data AS SELECT * FROM {}",
                        reader_sql(&src, stage >= 1, stage >= 2, ragged, &format!("{dialect}{}", if max_line > 0 { format!(", max_line_size={max_line}") } else { String::new() }), &text_cols)
                    );
                    match conn.execute_batch(&sql) {
                        Ok(()) => break,
                        Err(e) => {
                            let msg = e.to_string();
                            if !repaired && (msg.contains("not utf-8 encoded") || msg.contains("Invalid unicode")) {
                                // binary / mixed-encoding bytes: keep every valid UTF-8 character, show the rest as U+FFFD
                                on_phase("File contains bytes that are not valid UTF-8; making a cleaned copy (bad bytes become �) …");
                                let dst = settings.cache_dir.join(format!("{key}.utf8.csv"));
                                repair_utf8(path, &dst)?;
                                src = dst;
                                if !raw_dialect {
                                    dialect = csv_dialect(&conn, &src);
                                }
                                repaired = true;
                                continue;
                            }
                            if msg.contains("Maximum line size") && max_line < (1 << 30) {
                                // a single row (e.g. a huge base64 field) is longer than DuckDB's 2 MB default
                                max_line = if max_line == 0 { 64 << 20 } else { max_line * 4 };
                                on_phase(&format!("Very long rows found; allowing rows up to {} MB …", max_line >> 20));
                                continue;
                            }
                            if !raw_dialect && msg.contains("Error when sniffing") && max_line == 0 {
                                // the sample may contain a row longer than 2 MB: allow long rows before giving up on quotes
                                max_line = 64 << 20;
                                continue;
                            }
                            if !raw_dialect && msg.contains("Error when sniffing") {
                                // no consistent CSV dialect (binary junk, stray quotes): pick the delimiter that
                                // is most frequent on the header line and read without any quoting
                                let mut first = Vec::new();
                                if let Ok(f) = std::fs::File::open(&src) {
                                    use std::io::{BufRead, Read};
                                    let _ = std::io::BufReader::new(f.take(1 << 20)).read_until(b'\n', &mut first);
                                }
                                let first = &first[..];
                                let d = [b';', b',', b'|', b'\t'].into_iter().max_by_key(|d| first.iter().filter(|c| *c == d).count()).unwrap_or(b',');
                                let d = if d == b'\t' { "\\t".to_string() } else { (d as char).to_string() };
                                on_phase("No consistent CSV format found; reading without quote handling …");
                                dialect = format!(", delim='{d}', quote='', escape='', new_line='\\n'");
                                raw_dialect = true;
                                ragged = true;
                                continue;
                            }
                            if !ragged
                                && (msg.contains("Expected Number of Columns") || msg.contains("Too few columns") || msg.contains("Error when sniffing"))
                            {
                                on_phase("Rows with missing columns found; importing with the padding (single-threaded) reader …");
                                ragged = true;
                                continue;
                            }
                            if stage == 0 && tries <= 25 {
                                if let Some(col) = failing_column(&msg) {
                                    if !text_cols.contains(&col) {
                                        on_phase(&format!("Column \"{col}\" has mixed values; keeping it as text …"));
                                        text_cols.push(col);
                                        continue;
                                    }
                                }
                            }
                            if stage < 2 {
                                stage += 1;
                                on_phase(&format!("Import retry ({}) …", msg.lines().next().unwrap_or("")));
                                continue;
                            }
                            return Err(e.into());
                        }
                    }
                }
                conn.execute_batch("CREATE TABLE tags(rid BIGINT); CHECKPOINT;")?;
            }
            std::fs::rename(&part, &db_path)?;
            let _ = std::fs::remove_file(settings.cache_dir.join(format!("{key}.utf8.csv")));
        }

        on_phase("Opening …");
        let conn = Connection::open(&db_path)?;
        configure(&conn, settings)?;

        let mut columns = Vec::new();
        {
            let mut st = conn.prepare(
                "SELECT column_name, data_type FROM information_schema.columns \
                 WHERE table_name='data' ORDER BY ordinal_position",
            )?;
            let rows = st.query_map([], |r| Ok(Column { name: r.get(0)?, dtype: r.get(1)? }))?;
            for r in rows {
                columns.push(r?);
            }
        }
        if columns.is_empty() {
            bail!("no columns found in {}", path.display());
        }
        let total: i64 = conn.query_row("SELECT count(*) FROM data", [], |r| r.get(0))?;
        Ok(Engine {
            conn,
            columns,
            total: total as u64,
            visible: total as u64,
            matching: total as u64,
            grouped: false,
            identity: true,
            db_path,
            job_seq: 0,
            job: None,
            gctx: None,
            pending_ctx: None,
        })
    }

    /// Complete (untruncated) values of one data row, for the details pane.
    pub fn full_row(&self, rid: i64) -> Result<Vec<Option<String>>> {
        let casts = self.columns.iter().map(|c| format!("CAST({} AS VARCHAR)", quote_ident(&c.name))).collect::<Vec<_>>().join(", ");
        let mut st = self.conn.prepare(&format!("SELECT {casts} FROM data WHERE rowid = {rid}"))?;
        let n = self.columns.len();
        let mut rows = st.query([])?;
        let mut out = vec![None; n];
        if let Some(r) = rows.next()? {
            for (i, o) in out.iter_mut().enumerate() {
                *o = r.get::<_, Option<String>>(i)?;
            }
        }
        Ok(out)
    }

    fn cast_list(&self) -> String {
        self.columns
            .iter()
            .map(|c| format!("left(CAST({} AS VARCHAR), {MAX_CELL_CHARS})", quote_ident(&c.name)))
            .collect::<Vec<_>>()
            .join(", ")
    }

    fn where_clause(&self, spec: &ViewSpec) -> Result<String> {
        let mut preds: Vec<String> = Vec::new();
        let s = spec.search.trim();
        if !s.is_empty() {
            let all = self
                .columns
                .iter()
                .map(|c| format!("CAST({} AS VARCHAR)", quote_ident(&c.name)))
                .collect::<Vec<_>>()
                .join(", ");
            preds.push(format!(
                "strpos(lower(concat_ws(chr(31), {all})), lower({})) > 0",
                quote_lit(s)
            ));
        }
        for (i, f) in spec.col_filters.iter().enumerate() {
            if let Some(c) = self.columns.get(i) {
                if let Some(p) = f.to_sql(&quote_ident(&c.name)) {
                    preds.push(p);
                }
            }
        }
        if spec.tagged_only {
            preds.push("rowid IN (SELECT rid FROM tags)".into());
        }
        if !spec.query.trim().is_empty() {
            preds.push(format!("({})", translate_query(&spec.query)?));
        }
        Ok(if preds.is_empty() { "TRUE".into() } else { preds.join(" AND ") })
    }

    fn order_clause(&self, spec: &ViewSpec) -> String {
        let mut parts: Vec<String> = spec
            .sort
            .iter()
            .filter_map(|(i, desc)| {
                self.columns.get(*i).map(|c| {
                    format!("{} {} NULLS LAST", quote_ident(&c.name), if *desc { "DESC" } else { "ASC" })
                })
            })
            .collect();
        parts.push("rowid".into()); // stable, deterministic
        parts.join(", ")
    }

    /// Apply a new filter/sort/grouping synchronously (tests, tools): runs every stage of the build.
    pub fn set_view(&mut self, spec: &ViewSpec) -> Result<ViewInfo> {
        match self.begin_view(spec)? {
            Prepared::Done(i) => Ok(i),
            Prepared::Job(job) => self.run_job_sync(job),
        }
    }

    fn run_job_sync(&mut self, job: BuildJob) -> Result<ViewInfo> {
        let id = job.id;
        let mut built = vec![];
        job.execute(|b| built.push(b))?;
        let mut last = None;
        for b in built {
            last = self.install_view(id, b)?;
        }
        last.ok_or_else(|| anyhow::anyhow!("view build was superseded"))
    }

    /// Start a filter/sort/group without blocking: trivial views are done at once, everything else
    /// returns a [`BuildJob`] to run on another thread (own DuckDB connection, interruptible).
    pub fn begin_view(&mut self, spec: &ViewSpec) -> Result<Prepared> {
        self.cancel_job();
        let where_sql = self.where_clause(spec)?;
        let group: Vec<usize> = spec.group.iter().copied().filter(|g| *g < self.columns.len()).collect();
        if where_sql == "TRUE" && spec.sort.is_empty() && group.is_empty() {
            self.identity = true;
            self.grouped = false;
            self.gctx = None;
            self.visible = self.total;
            self.matching = self.total;
            self.conn.execute_batch("DROP TABLE IF EXISTS view")?;
            return Ok(Prepared::Done(ViewInfo { visible: self.visible, matching: self.matching, complete: true }));
        }
        // Bind-check first (unknown column, bad function, ...) so a typo never disturbs the current view.
        self.conn
            .prepare(&format!("SELECT 1 FROM data WHERE {where_sql} LIMIT 0"))
            .map_err(|e| anyhow::anyhow!("{}", first_line(&e.to_string())))?;
        let sorted = !spec.sort.is_empty();
        let order = self.order_clause(spec);
        let kind = if !group.is_empty() {
            let cols: Vec<(String, bool)> = group
                .iter()
                .map(|g| (quote_ident(&self.columns[*g].name), spec.sort.iter().any(|(c, d)| c == g && *d)))
                .collect();
            let cache = (where_sql == "TRUE").then(|| format!("gc2_{}", group[0]));
            let seq = format!("gseq_{}", self.job_seq + 1);
            let ctx = GroupCtx { where_sql: where_sql.clone(), order, sorted, cols, seq };
            self.pending_ctx = Some(ctx.clone());
            JobKind::GroupBuild { ctx, cache }
        } else {
            JobKind::Filter { where_sql, order: if sorted { order } else { String::new() } }
        };
        self.new_job(kind).map(Prepared::Job)
    }

    /// Expand / collapse one group (`gid`), or expand / collapse all of them.
    pub fn begin_expand(&mut self, gid: Option<i64>, expanded: bool) -> Result<Prepared> {
        if !self.grouped {
            bail!("view is not grouped");
        }
        let ctx = self.gctx.clone().context("no group context")?;
        self.cancel_job();
        let mut all = false;
        match gid {
            Some(g) => {
                let was: i64 = self.conn.query_row(&format!("SELECT count(*) FROM gexp WHERE gid = {g}"), [], |r| r.get(0))?;
                if was > 0 {
                    self.conn.execute_batch(&format!("DELETE FROM gexp WHERE gid = {g}"))?;
                } else {
                    self.conn.execute_batch(&format!("INSERT INTO gexp VALUES ({g})"))?;
                }
            }
            None if !expanded => self.conn.execute_batch("DELETE FROM gexp")?,
            None => all = true,
        }
        self.new_job(JobKind::Expand { ctx, all }).map(Prepared::Job)
    }

    fn new_job(&mut self, kind: JobKind) -> Result<BuildJob> {
        self.job_seq += 1;
        let conn = self.conn.try_clone()?;
        create_macros(&conn)?;
        self.job = Some((self.job_seq, conn.interrupt_handle()));
        Ok(BuildJob { conn, id: self.job_seq, kind })
    }

    pub fn is_current_job(&self, id: u64) -> bool {
        self.job.as_ref().map(|j| j.0) == Some(id)
    }

    /// Cancel the running background build, if any.
    pub fn cancel_job(&mut self) {
        if let Some((_, h)) = self.job.take() {
            h.interrupt();
        }
    }

    /// Make the tables built by a job current. Returns None if the job was superseded.
    pub fn install_view(&mut self, job: u64, b: Built) -> Result<Option<ViewInfo>> {
        if !self.is_current_job(job) {
            let _ = self.conn.execute_batch(&format!("DROP TABLE IF EXISTS {}", quote_ident(&b.table)));
            if let Some(n) = &b.groups {
                let _ = self.conn.execute_batch(&format!(
                    "DROP TABLE IF EXISTS groups_{n}; DROP TABLE IF EXISTS gexp_{n}; DROP TABLE IF EXISTS gbuilt_{n}; DROP SEQUENCE IF EXISTS gseq_{n};"
                ));
            }
            return Ok(None);
        }
        let mut sql = String::from("BEGIN; ");
        if let Some(n) = &b.groups {
            sql += &format!(
                "DROP TABLE IF EXISTS groups; DROP TABLE IF EXISTS gexp; DROP TABLE IF EXISTS gbuilt;
                 ALTER TABLE groups_{n} RENAME TO groups; ALTER TABLE gexp_{n} RENAME TO gexp; ALTER TABLE gbuilt_{n} RENAME TO gbuilt; "
            );
        }
        sql += &format!("DROP TABLE IF EXISTS view; ALTER TABLE {} RENAME TO view; COMMIT;", quote_ident(&b.table));
        // a just-cancelled build may still hold the group tables for a moment: retry briefly
        let mut last = Ok(());
        for _ in 0..8 {
            last = self.conn.execute_batch(&sql);
            if last.is_ok() {
                break;
            }
            let _ = self.conn.execute_batch("ROLLBACK");
            std::thread::sleep(std::time::Duration::from_millis(250));
        }
        last?;
        self.identity = false;
        match b.mode {
            BuildMode::Filter => {
                self.grouped = false;
                self.gctx = None;
                self.matching = b.matching;
            }
            BuildMode::GroupBuild => {
                self.grouped = true;
                self.gctx = self.pending_ctx.take();
                self.matching = b.matching;
            }
            BuildMode::Expand => {}
        }
        self.visible = b.n;
        if b.complete {
            self.job = None;
        }
        Ok(Some(ViewInfo { visible: self.visible, matching: self.matching, complete: b.complete }))
    }

    pub fn toggle_group(&mut self, gpos: i64) -> Result<ViewInfo> {
        match self.begin_expand(Some(gpos), false)? {
            Prepared::Job(j) => self.run_job_sync(j),
            Prepared::Done(i) => Ok(i),
        }
    }

    pub fn set_all_groups(&mut self, expanded: bool) -> Result<ViewInfo> {
        match self.begin_expand(None, expanded)? {
            Prepared::Job(j) => self.run_job_sync(j),
            Prepared::Done(i) => Ok(i),
        }
    }

    /// `, CASE WHEN (rule1) THEN 1 ... ELSE 0 END` – evaluated by DuckDB only for the fetched window.
    fn rule_select(&self, rules: &[String]) -> Result<String> {
        let mut parts = String::new();
        for (i, r) in rules.iter().enumerate() {
            if r.trim().is_empty() {
                continue;
            }
            parts.push_str(&format!(" WHEN coalesce(({}), false) THEN {}", translate_query(r)?, i + 1));
        }
        Ok(if parts.is_empty() { ", 0".into() } else { format!(", CASE{parts} ELSE 0 END") })
    }

    /// Fetch lines at view positions [start, start+len).
    pub fn fetch(&self, start: u64, len: u64, rules: &[String]) -> Result<Vec<Row>> {
        let end = (start + len).min(self.visible);
        if start >= end {
            return Ok(vec![]);
        }
        let casts = self.cast_list();
        let rule_sql = self.rule_select(rules)?;
        let ncols = self.columns.len();
        let mut out = Vec::with_capacity((end - start) as usize);

        let read = |r: &duckdb::Row| -> duckdb::Result<Row> {
            let rid: i64 = r.get(0)?;
            let mut cells = Vec::with_capacity(ncols);
            for i in 0..ncols {
                cells.push(r.get::<_, Option<String>>(i + 1)?);
            }
            let rule: i32 = r.get(ncols + 1)?;
            Ok(Row { rid, cells, rule: rule as u8, group: None })
        };

        if self.identity {
            let mut st = self.conn.prepare(&format!(
                "SELECT rowid, {casts}{rule_sql} FROM data WHERE rowid >= {start} AND rowid < {end} ORDER BY rowid"
            ))?;
            for r in st.query_map([], read)? {
                out.push(r?);
            }
            return Ok(out);
        }

        // slots: (rid, optional group header)
        let mut slots: Vec<(i64, Option<GroupHdr>)> = Vec::with_capacity((end - start) as usize);
        if self.grouped {
            let mut st = self.conn.prepare(&format!(
                "SELECT v.rid, g.gid, g.level, left(coalesce(g.gk, '(empty)'), 200), g.cnt, (e.gid IS NOT NULL) FROM view v \
                 JOIN groups g ON g.gid = v.gid LEFT JOIN gexp e ON e.gid = g.gid \
                 WHERE v.pos >= {start} AND v.pos < {end} ORDER BY v.pos"
            ))?;
            let rows = st.query_map([], |r| {
                let rid: i64 = r.get(0)?;
                let hdr = GroupHdr { gpos: r.get(1)?, level: r.get::<_, i64>(2)? as usize, label: r.get(3)?, count: r.get::<_, i64>(4)? as u64, expanded: r.get(5)? };
                Ok((rid, hdr))
            })?;
            for r in rows {
                let (rid, hdr) = r?;
                slots.push((rid, if rid < 0 { Some(hdr) } else { None }));
            }
        } else {
            let mut st = self
                .conn
                .prepare(&format!("SELECT rid FROM view WHERE pos >= {start} AND pos < {end} ORDER BY pos"))?;
            for r in st.query_map([], |r| r.get::<_, i64>(0))? {
                slots.push((r?, None));
            }
        }
        let rids: Vec<i64> = slots.iter().map(|(r, _)| *r).filter(|r| *r >= 0).collect();
        let mut by_rid: HashMap<i64, Row> = HashMap::with_capacity(rids.len());
        if !rids.is_empty() {
            let list = rids.iter().map(|r| r.to_string()).collect::<Vec<_>>().join(",");
            let mut st = self
                .conn
                .prepare(&format!("SELECT rowid, {casts}{rule_sql} FROM data WHERE rowid IN ({list})"))?;
            for r in st.query_map([], read)? {
                let r = r?;
                by_rid.insert(r.rid, r);
            }
        }
        for (rid, hdr) in slots {
            match hdr {
                Some(h) => out.push(Row { rid: -1, cells: vec![None; ncols], rule: 0, group: Some(h) }),
                None => {
                    if let Some(r) = by_rid.remove(&rid) {
                        out.push(r);
                    }
                }
            }
        }
        Ok(out)
    }

    /// Text (TSV) for view positions [start, end) – used for copy. Capped at 500k lines.
    pub fn copy_text(&self, start: u64, end: u64, cols: &[usize], headers: bool) -> Result<String> {
        let end = end.min(self.visible).min(start + 500_000);
        let mut out = String::new();
        let clean = |s: &str| s.replace(['\t', '\r', '\n'], " ");
        if headers {
            out.push_str(&cols.iter().filter_map(|i| self.columns.get(*i)).map(|c| clean(&c.name)).collect::<Vec<_>>().join("\t"));
            out.push('\n');
        }
        let mut pos = start;
        while pos < end {
            let n = (end - pos).min(5000);
            for r in self.fetch(pos, n, &[])? {
                if let Some(g) = &r.group {
                    out.push_str(&format!("[{}] ({} rows)\n", clean(&g.label), g.count));
                    continue;
                }
                let line = cols
                    .iter()
                    .map(|i| clean(r.cells.get(*i).and_then(|c| c.as_deref()).unwrap_or("")))
                    .collect::<Vec<_>>()
                    .join("\t");
                out.push_str(&line);
                out.push('\n');
            }
            pos += n;
        }
        Ok(out)
    }

    /// Tag/untag the data rows at view positions [start, end) (group headers are skipped).
    pub fn tag_range(&self, start: u64, end: u64, on: bool) -> Result<()> {
        let end = end.min(self.visible);
        if start >= end {
            return Ok(());
        }
        let src = if self.identity {
            format!("SELECT rowid AS rid FROM data WHERE rowid >= {start} AND rowid < {end}")
        } else {
            format!("SELECT rid FROM view WHERE pos >= {start} AND pos < {end} AND rid >= 0")
        };
        self.conn.execute_batch(&format!("DELETE FROM tags WHERE rid IN ({src})"))?;
        if on {
            self.conn.execute_batch(&format!("INSERT INTO tags {src}"))?;
        }
        Ok(())
    }

    pub fn tagged(&self) -> Result<Vec<i64>> {
        let mut st = self.conn.prepare("SELECT rid FROM tags ORDER BY rid")?;
        let v = st.query_map([], |r| r.get::<_, i64>(0))?.collect::<duckdb::Result<Vec<_>>>()?;
        Ok(v)
    }

    pub fn set_tag(&self, rid: i64, on: bool) -> Result<()> {
        self.conn.execute_batch(&format!("DELETE FROM tags WHERE rid = {rid}"))?;
        if on {
            self.conn.execute_batch(&format!("INSERT INTO tags VALUES ({rid})"))?;
        }
        Ok(())
    }

    /// Tag/untag every row of the current view in one statement.
    pub fn set_tag_all_visible(&self, spec: &ViewSpec, on: bool) -> Result<()> {
        let w = self.where_clause(spec)?;
        self.conn.execute_batch(&format!("DELETE FROM tags WHERE rid IN (SELECT rowid FROM data WHERE {w})"))?;
        if on {
            self.conn
                .execute_batch(&format!("INSERT INTO tags SELECT rowid FROM data WHERE {w}"))?;
        }
        Ok(())
    }

    /// Export the current filter/sort (all matching rows, grouping ignored) with DuckDB's streaming COPY.
    /// Format from the extension: .csv (default) · .tsv · .parquet · .json
    pub fn export(&self, spec: &ViewSpec, visible_cols: &[usize], dest: &Path) -> Result<()> {
        let cols = visible_cols
            .iter()
            .filter_map(|i| self.columns.get(*i))
            .map(|c| quote_ident(&c.name))
            .collect::<Vec<_>>()
            .join(", ");
        let ext = dest.extension().and_then(|e| e.to_str()).unwrap_or("").to_ascii_lowercase();
        let fmt = match ext.as_str() {
            "tsv" => "FORMAT CSV, HEADER, DELIMITER '\t'",
            "parquet" => "FORMAT PARQUET",
            "json" => "FORMAT JSON, ARRAY true",
            _ => "FORMAT CSV, HEADER, DELIMITER ','",
        };
        let sql = format!(
            "COPY (SELECT {cols} FROM data WHERE {} ORDER BY {}) TO {} ({fmt})",
            self.where_clause(spec)?,
            self.order_clause(spec),
            quote_lit(&dest.to_string_lossy())
        );
        self.conn.execute_batch(&sql)?;
        Ok(())
    }

    /// Most frequent distinct values of a column over the whole table (for the pick-list).
    /// `contains` narrows the list; NULL is reported as `None`.
    pub fn distinct_values(&self, col: usize, contains: &str, limit: usize) -> Result<Vec<(Option<String>, u64)>> {
        let c = quote_ident(&self.columns.get(col).context("bad column")?.name);
        let s = format!("CAST({c} AS VARCHAR)");
        let filt = if contains.trim().is_empty() {
            "TRUE".to_string()
        } else {
            format!("strpos(lower({s}), lower({})) > 0", quote_lit(contains.trim()))
        };
        let mut st = self.conn.prepare(&format!(
            "SELECT left({s}, 200) AS v, count(*) AS n FROM data WHERE {filt} GROUP BY 1 ORDER BY n DESC, v LIMIT {limit}"
        ))?;
        let rows = st.query_map([], |r| Ok((r.get::<_, Option<String>>(0)?, r.get::<_, i64>(1)? as u64)))?;
        Ok(rows.collect::<duckdb::Result<Vec<_>>>()?)
    }

    /// Escape hatch: run arbitrary SQL against `data` and return first `limit` rows as text.
    pub fn sql_preview(&self, sql: &str, limit: usize) -> Result<(Vec<String>, Vec<Vec<Option<String>>>)> {
        let wrapped = format!("SELECT * FROM ({sql}) LIMIT {limit}");
        let mut st = self.conn.prepare(&wrapped)?;
        let mut rows = st.query([])?;
        let names: Vec<String> = rows.as_ref().map(|s| s.column_names()).unwrap_or_default();
        let n = names.len();
        let mut out = vec![];
        while let Some(r) = rows.next()? {
            let mut v = Vec::with_capacity(n);
            for i in 0..n {
                let val: duckdb::types::Value = r.get(i)?;
                v.push(match val {
                    duckdb::types::Value::Null => None,
                    duckdb::types::Value::Text(s) => Some(s),
                    other => Some(format!("{other:?}")),
                });
            }
            out.push(v);
        }
        Ok((names, out))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum TextOp { Contains, NotContains, Equals, NotEquals, StartsWith, EndsWith, Regex }
impl TextOp {
    pub const ALL: [TextOp; 7] = [Self::Contains, Self::NotContains, Self::Equals, Self::NotEquals, Self::StartsWith, Self::EndsWith, Self::Regex];
    pub fn label(self) -> &'static str {
        match self {
            Self::Contains => "contains", Self::NotContains => "does not contain", Self::Equals => "equals",
            Self::NotEquals => "does not equal", Self::StartsWith => "starts with", Self::EndsWith => "ends with",
            Self::Regex => "matches regex",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum CmpOp { Eq, Ne, Gt, Ge, Lt, Le, Between }
impl CmpOp {
    pub const ALL: [CmpOp; 7] = [Self::Eq, Self::Ne, Self::Gt, Self::Ge, Self::Lt, Self::Le, Self::Between];
    pub fn label(self, time: bool) -> &'static str {
        match (self, time) {
            (Self::Eq, false) => "=", (Self::Ne, false) => "≠", (Self::Gt, false) => ">", (Self::Ge, false) => "≥",
            (Self::Lt, false) => "<", (Self::Le, false) => "≤", (Self::Between, false) => "between",
            (Self::Eq, true) => "at exactly", (Self::Ne, true) => "not at", (Self::Gt, true) => "after",
            (Self::Ge, true) => "at or after", (Self::Lt, true) => "before", (Self::Le, true) => "at or before",
            (Self::Between, true) => "between",
        }
    }
    fn sql(self) -> &'static str {
        match self { Self::Eq => "=", Self::Ne => "<>", Self::Gt => ">", Self::Ge => ">=", Self::Lt => "<", Self::Le => "<=", Self::Between => "BETWEEN" }
    }
}

/// Typed per-column filter (what the filter dropdown produces).
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum ColFilter {
    #[default]
    None,
    /// Quick text-box syntax, see `column_predicate`.
    Raw(String),
    Text { op: TextOp, value: String },
    /// Numeric comparison (`TRY_CAST(col AS DOUBLE)`); `b` is only used by Between.
    Num { op: CmpOp, a: String, b: String },
    /// Timestamp/date comparison; values like `2024-03-01` or `2024-03-01 13:45:00`.
    Time { op: CmpOp, a: String, b: String },
    /// Calendar-day match (`2024-03-01`), ignoring time of day.
    OnDate(String),
    Bool(bool),
    /// Pick-list of exact values (None = NULL).
    Values(Vec<Option<String>>),
    /// true = only empty/NULL, false = only non-empty.
    Empty(bool),
}

impl From<&str> for ColFilter {
    fn from(s: &str) -> Self {
        if s.trim().is_empty() { ColFilter::None } else { ColFilter::Raw(s.to_string()) }
    }
}

/// Lenient check for `YYYY-MM-DD[ T]HH:MM[:SS[.fff]]` (also date only).
pub fn valid_timestamp(s: &str) -> bool {
    let s = s.trim();
    let b = s.as_bytes();
    let digits = |r: std::ops::Range<usize>| b.get(r).map_or(false, |x| x.iter().all(u8::is_ascii_digit));
    if b.len() < 10 || !digits(0..4) || b[4] != b'-' || !digits(5..7) || b[7] != b'-' || !digits(8..10) {
        return false;
    }
    let (mo, d) = (s[5..7].parse::<u32>().unwrap_or(0), s[8..10].parse::<u32>().unwrap_or(0));
    if !(1..=12).contains(&mo) || !(1..=31).contains(&d) { return false; }
    if b.len() == 10 { return true; }
    if b[10] != b' ' && b[10] != b'T' { return false; }
    let t = &s[11..];
    let main = t.split('.').next().unwrap_or("");
    let parts: Vec<&str> = main.split(':').collect();
    (parts.len() == 2 || parts.len() == 3)
        && parts.iter().all(|p| p.len() == 2 && p.bytes().all(|c| c.is_ascii_digit()))
        && parts[0].parse::<u32>().unwrap() < 24 && parts[1].parse::<u32>().unwrap() < 60
        && parts.get(2).map_or(true, |x| x.parse::<u32>().unwrap() < 60)
}

impl ColFilter {
    pub fn is_active(&self) -> bool {
        match self {
            ColFilter::None => false,
            ColFilter::Raw(s) => !s.trim().is_empty(),
            ColFilter::Values(v) => !v.is_empty(),
            _ => true,
        }
    }

    pub fn summary(&self) -> String {
        match self {
            ColFilter::None => String::new(),
            ColFilter::Raw(s) => s.clone(),
            ColFilter::Text { op, value } => format!("{} {value}", op.label()),
            ColFilter::Num { op: CmpOp::Between, a, b } => format!("between {a} and {b}"),
            ColFilter::Num { op, a, .. } => format!("{} {a}", op.label(false)),
            ColFilter::Time { op: CmpOp::Between, a, b } => format!("between {a} and {b}"),
            ColFilter::Time { op, a, .. } => format!("{} {a}", op.label(true)),
            ColFilter::OnDate(d) => format!("on {d}"),
            ColFilter::Bool(b) => format!("is {b}"),
            ColFilter::Values(v) => format!("{} value(s) selected", v.len()),
            ColFilter::Empty(true) => "is empty".into(),
            ColFilter::Empty(false) => "is not empty".into(),
        }
    }

    pub fn to_sql(&self, col: &str) -> Option<String> {
        let s = format!("CAST({col} AS VARCHAR)");
        let ci = |x: &str| format!("lower({})", quote_lit(x));
        match self {
            ColFilter::None => None,
            ColFilter::Raw(r) => column_predicate(col, r),
            ColFilter::Text { op, value } => {
                if value.is_empty() && !matches!(op, TextOp::Equals | TextOp::NotEquals) { return None; }
                let v = value.as_str();
                Some(match op {
                    TextOp::Contains => format!("coalesce(strpos(lower({s}), {}) > 0, false)", ci(v)),
                    TextOp::NotContains => format!("NOT coalesce(strpos(lower({s}), {}) > 0, false)", ci(v)),
                    TextOp::Equals => format!("coalesce(lower({s}) = {}, false)", ci(v)),
                    TextOp::NotEquals => format!("NOT coalesce(lower({s}) = {}, false)", ci(v)),
                    TextOp::StartsWith => format!("coalesce(starts_with(lower({s}), {}), false)", ci(v)),
                    TextOp::EndsWith => format!("coalesce(ends_with(lower({s}), {}), false)", ci(v)),
                    TextOp::Regex => format!("coalesce(regexp_matches({s}, {}), false)", quote_lit(v)),
                })
            }
            ColFilter::Num { op, a, b } => {
                let x: f64 = a.trim().parse().ok()?;
                let c = format!("TRY_CAST({col} AS DOUBLE)");
                if *op == CmpOp::Between {
                    let y: f64 = b.trim().parse().ok()?;
                    Some(format!("coalesce({c} BETWEEN {} AND {}, false)", x.min(y), x.max(y)))
                } else {
                    Some(format!("coalesce({c} {} {x}, false)", op.sql()))
                }
            }
            ColFilter::Time { op, a, b } => {
                if !valid_timestamp(a) { return None; }
                let c = format!("TRY_CAST({col} AS TIMESTAMP)");
                let lit = |x: &str| format!("CAST({} AS TIMESTAMP)", quote_lit(x.trim()));
                if *op == CmpOp::Between {
                    if !valid_timestamp(b) { return None; }
                    Some(format!("coalesce({c} BETWEEN {} AND {}, false)", lit(a), lit(b)))
                } else {
                    Some(format!("coalesce({c} {} {}, false)", op.sql(), lit(a)))
                }
            }
            ColFilter::OnDate(d) => {
                if !valid_timestamp(d) { return None; }
                Some(format!("coalesce(CAST(TRY_CAST({col} AS TIMESTAMP) AS DATE) = CAST({} AS DATE), false)", quote_lit(d.trim())))
            }
            ColFilter::Bool(b) => Some(format!("coalesce(lower({s}) IN ({}), false)",
                if *b { "'true','1','yes','y','t'" } else { "'false','0','no','n','f'" })),
            ColFilter::Values(v) => {
                if v.is_empty() { return None; }
                let lits: Vec<String> = v.iter().flatten().map(|x| quote_lit(x)).collect();
                let has_null = v.iter().any(|x| x.is_none());
                let mut parts = vec![];
                if !lits.is_empty() { parts.push(format!("{s} IN ({})", lits.join(","))); }
                if has_null { parts.push(format!("{col} IS NULL")); }
                Some(format!("coalesce(({}), false)", parts.join(" OR ")))
            }
            ColFilter::Empty(true) => Some(format!("({col} IS NULL OR {s} = '')")),
            ColFilter::Empty(false) => Some(format!("({col} IS NOT NULL AND {s} <> '')")),
        }
    }
}

/// Translate a Timeline-Explorer-style filter expression into a DuckDB boolean expression.
///
/// * `[Column Name]` → `"Column Name"`
/// * `Contains(a,b)`, `StartsWith`, `EndsWith`, `IsNullOrEmpty`, `IsNotNullOrEmpty` → case-insensitive helpers
/// * `==` → `=`; everything else is plain DuckDB SQL (`AND OR NOT IN BETWEEN LIKE ILIKE IS NULL`,
///   `regexp_matches()`, `TRY_CAST()`, date functions, arithmetic, sub-selects on `data`, ...)
/// Statements, comments and anything that reads files or changes state are rejected.
pub fn translate_query(q: &str) -> Result<String> {
    const DENY: &[&str] = &[
        "read_csv", "read_csv_auto", "read_json", "read_json_auto", "read_parquet", "read_text", "read_blob",
        "glob", "copy", "attach", "detach", "install", "load", "pragma", "drop", "delete", "insert", "update",
        "create", "alter", "set", "export", "import", "call", "checkpoint", "vacuum", "truncate", "getenv",
    ];
    let rewrite = |w: &str| -> Option<&'static str> {
        Some(match w {
            "contains" => "icontains",
            "startswith" => "istartswith",
            "endswith" => "iendswith",
            "isnullorempty" => "isnullorempty",
            "isnotnullorempty" => "isnotnullorempty",
            _ => return None,
        })
    };
    let c: Vec<char> = q.chars().collect();
    let mut out = String::with_capacity(q.len() + 16);
    let (mut i, mut depth) = (0usize, 0i32);
    while i < c.len() {
        let ch = c[i];
        match ch {
            '\'' => {
                out.push(ch);
                i += 1;
                while i < c.len() {
                    out.push(c[i]);
                    if c[i] == '\'' {
                        if i + 1 < c.len() && c[i + 1] == '\'' { out.push('\''); i += 2; continue; }
                        break;
                    }
                    i += 1;
                }
                i += 1;
            }
            '"' => {
                out.push(ch);
                i += 1;
                while i < c.len() {
                    out.push(c[i]);
                    if c[i] == '"' { break; }
                    i += 1;
                }
                i += 1;
            }
            '[' => {
                let prev = out.chars().last(); // no trim: only `x[1]` (adjacent) is list indexing
                let is_index = matches!(prev, Some(p) if p.is_alphanumeric() || p == '_' || p == ')' || p == ']' || p == '"');
                if is_index {
                    out.push(ch);
                    i += 1;
                } else {
                    let end = c[i + 1..].iter().position(|x| *x == ']').ok_or_else(|| anyhow::anyhow!("missing ']' after column name"))?;
                    let name: String = c[i + 1..i + 1 + end].iter().collect();
                    out.push_str(&quote_ident(name.trim()));
                    i += end + 2;
                }
            }
            ';' => bail!("';' is not allowed – a filter is a single expression"),
            '-' if c.get(i + 1) == Some(&'-') => bail!("comments are not allowed in a filter"),
            '/' if c.get(i + 1) == Some(&'*') => bail!("comments are not allowed in a filter"),
            '=' if c.get(i + 1) == Some(&'=') => {
                out.push('=');
                i += 2;
            }
            '(' => { depth += 1; out.push(ch); i += 1; }
            ')' => {
                depth -= 1;
                if depth < 0 { bail!("unbalanced ')'"); }
                out.push(ch);
                i += 1;
            }
            _ if ch.is_alphabetic() || ch == '_' => {
                let st = i;
                while i < c.len() && (c[i].is_alphanumeric() || c[i] == '_') { i += 1; }
                let w: String = c[st..i].iter().collect();
                let lw = w.to_lowercase();
                if DENY.contains(&lw.as_str()) {
                    bail!("'{w}' is not allowed in a filter expression");
                }
                let next = c[i..].iter().find(|x| !x.is_whitespace());
                match (next, rewrite(&lw)) {
                    (Some('('), Some(r)) => out.push_str(r),
                    _ => out.push_str(&w),
                }
            }
            _ => { out.push(ch); i += 1; }
        }
    }
    if depth != 0 { bail!("unbalanced '('"); }
    Ok(out)
}

/// Translate a per-column filter expression into SQL.
///
/// Syntax (Timeline-Explorer-ish):
///   text      case-insensitive contains
///   =text     equals (case-insensitive)
///   !text     does not contain          (also `!=text`)
///   ~regex    regular expression match   (`!~regex` negated)
///   >x >=x <x <=x   numeric compare if x is a number, else string/ISO-date compare
///   empty     NULL or empty string       (`!empty` for the opposite)
pub fn column_predicate(col: &str, filter: &str) -> Option<String> {
    let f = filter.trim();
    if f.is_empty() {
        return None;
    }
    let s = format!("CAST({col} AS VARCHAR)");
    let contains = |x: &str| format!("coalesce(strpos(lower({s}), lower({})) > 0, false)", quote_lit(x));

    if f.eq_ignore_ascii_case("empty") {
        return Some(format!("({col} IS NULL OR {s} = '')"));
    }
    if f.eq_ignore_ascii_case("!empty") {
        return Some(format!("({col} IS NOT NULL AND {s} <> '')"));
    }
    if let Some(r) = f.strip_prefix("!~") {
        return Some(format!("NOT coalesce(regexp_matches({s}, {}), false)", quote_lit(r)));
    }
    if let Some(r) = f.strip_prefix('~') {
        return Some(format!("coalesce(regexp_matches({s}, {}), false)", quote_lit(r)));
    }
    for op in [">=", "<=", ">", "<"] {
        if let Some(x) = f.strip_prefix(op) {
            let x = x.trim();
            return Some(match x.parse::<f64>() {
                Ok(n) => format!("coalesce(TRY_CAST({col} AS DOUBLE) {op} {n}, false)"),
                Err(_) => format!("coalesce({s} {op} {}, false)", quote_lit(x)),
            });
        }
    }
    if let Some(x) = f.strip_prefix("!=").or_else(|| f.strip_prefix('!')) {
        return Some(format!("NOT {}", contains(x.trim())));
    }
    if let Some(x) = f.strip_prefix('=') {
        return Some(format!("coalesce(lower({s}) = lower({}), false)", quote_lit(x.trim())));
    }
    Some(contains(f))
}

pub enum Prepared {
    Done(ViewInfo),
    Job(BuildJob),
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum BuildMode {
    Filter,
    GroupBuild,
    Expand,
}

/// One finished stage of a background build: a `view` candidate (plus a new `groups` table when grouping).
#[derive(Debug)]
pub struct Built {
    pub table: String,
    pub groups: Option<String>,
    pub mode: BuildMode,
    /// Lines in the view.
    pub n: u64,
    /// Rows matching the filter (ignored for Expand).
    pub matching: u64,
    pub complete: bool,
}

enum JobKind {
    Filter { where_sql: String, order: String },
    GroupBuild { ctx: GroupCtx, cache: Option<String> },
    Expand { ctx: GroupCtx, all: bool },
}

/// A filter/sort/group build that runs off the worker thread on its own connection.
pub struct BuildJob {
    conn: Connection,
    pub id: u64,
    kind: JobKind,
}

pub fn is_interrupt(e: &anyhow::Error) -> bool {
    e.to_string().to_uppercase().contains("INTERRUPT")
}

impl BuildJob {
    /// Run `sql` (which must create `table`), returning its row count. Cleans up on failure.
    fn run(&self, sql: &str, table: &str) -> Result<u64> {
        let t = quote_ident(table);
        let r = self
            .conn
            .execute_batch(&format!("DROP TABLE IF EXISTS {t}; {sql}"))
            .and_then(|_| self.conn.query_row(&format!("SELECT count(*) FROM {t}"), [], |r| r.get::<_, i64>(0)));
        match r {
            Ok(n) => Ok(n as u64),
            Err(e) => {
                let _ = self.conn.execute_batch(&format!("DROP TABLE IF EXISTS {t}"));
                Err(anyhow::anyhow!("{}", first_line(&e.to_string())))
            }
        }
    }

    /// Level-0 groups (one parallel hash aggregate over the first group column) + empty expand / built sets.
    fn group_build(&self, ctx: &GroupCtx, cache: Option<&str>) -> Result<Built> {
        let GroupCtx { where_sql, cols, seq, .. } = ctx;
        let l = cols.len();
        let n = self.id;
        let (gt, vt) = (format!("groups_{n}"), format!("view_{n}"));
        let (gcol, desc) = (&cols[0].0, cols[0].1);
        let dir = if desc { "DESC" } else { "ASC" };
        let cached = match cache {
            Some(c) => self
                .conn
                .query_row(&format!("SELECT count(*) FROM duckdb_tables() WHERE table_name = {}", quote_lit(c)), [], |r| r.get::<_, i64>(0))
                .map(|n| n > 0)
                .unwrap_or(false),
            None => false,
        };
        let cleanup = || {
            let _ = self.conn.execute_batch(&format!(
                "DROP TABLE IF EXISTS {gt}; DROP TABLE IF EXISTS gexp_{n}; DROP TABLE IF EXISTS gbuilt_{n}; DROP TABLE IF EXISTS {vt}; DROP SEQUENCE IF EXISTS {seq};"
            ));
        };
        if !cached {
            // HyperLogLog estimate: fast, parallel and tiny in memory, so unbrowsable group-bys fail in seconds
            let est: i64 = self
                .conn
                .query_row(&format!("SELECT approx_count_distinct({gcol}) FROM data WHERE {where_sql}"), [], |r| r.get(0))
                .map_err(|e| anyhow::anyhow!("{}", first_line(&e.to_string())))?;
            if est > MAX_GROUPS {
                bail!("this column has about {est} distinct values – too many to group by (limit {MAX_GROUPS}). Filter first or pick another column");
            }
        }
        let src = if cached {
            format!("SELECT gk, cnt FROM {}", quote_ident(cache.unwrap()))
        } else {
            format!("SELECT CAST(g AS VARCHAR) AS gk, cnt FROM (SELECT {gcol} AS g, count(*)::BIGINT AS cnt FROM data WHERE {where_sql} GROUP BY 1)")
        };
        let kdefs: String = (0..l).map(|i| format!(", k{i} VARCHAR, r{i} BIGINT")).collect();
        let knulls: String = (1..l).map(|_| ", NULL, NULL".to_string()).collect();
        let sql = format!(
            "DROP TABLE IF EXISTS gexp_{n}; DROP TABLE IF EXISTS gbuilt_{n}; DROP SEQUENCE IF EXISTS {seq};
             CREATE SEQUENCE {seq};
             CREATE TABLE gexp_{n} (gid BIGINT); CREATE TABLE gbuilt_{n} (gid BIGINT);
             CREATE TABLE {gt} (gid BIGINT, parent BIGINT, level INTEGER, gk VARCHAR, cnt BIGINT{kdefs});
             INSERT INTO {gt} SELECT nextval('{seq}'), -1, 0, gk, cnt, gk, (row_number() OVER (ORDER BY gk {dir}) - 1)::BIGINT{knulls} FROM ({src});"
        );
        let r = self.run(&sql, &gt).and_then(|_| {
            self.run(
                &format!("CREATE TABLE {vt} AS SELECT -1::BIGINT AS rid, r0 AS pos, gid FROM {gt}"),
                &vt,
            )
        });
        let nview = match r {
            Ok(v) => v,
            Err(e) => {
                cleanup();
                return Err(e);
            }
        };
        if let (Some(c), false) = (cache, cached) {
            let _ = self
                .conn
                .execute_batch(&format!("CREATE TABLE IF NOT EXISTS {} AS SELECT gk, cnt FROM {gt}", quote_ident(c)));
        }
        let matching: i64 = self
            .conn
            .query_row(&format!("SELECT coalesce(sum(cnt),0) FROM {gt}"), [], |r| r.get(0))
            .unwrap_or(0);
        Ok(Built { table: vt, groups: Some(n.to_string()), mode: BuildMode::GroupBuild, n: nview, matching: matching as u64, complete: true })
    }

    /// `d.col_i = __x.__k_i` for i in 0..=level: does a data row belong to the group on `alias`?
    fn path_match(ctx: &GroupCtx, level: usize, alias: &str) -> String {
        (0..=level)
            .map(|i| format!("CAST({} AS VARCHAR) IS NOT DISTINCT FROM {alias}.__k{i}", ctx.cols[i].0))
            .collect::<Vec<_>>()
            .join(" AND ")
    }

    /// The group columns of `groups` for the given level, renamed `__k0.., __r0..` and `__gid`.
    fn group_proj(l: usize) -> String {
        let mut p = String::from("gid AS __gid");
        for i in 0..l {
            p += &format!(", k{i} AS __k{i}, r{i} AS __r{i}");
        }
        p
    }

    /// Build the children of every open group whose children do not exist yet (one aggregate per level).
    fn build_children(&self, ctx: &GroupCtx, level: usize) -> Result<()> {
        let l = ctx.cols.len();
        let (ccol, cdesc) = &ctx.cols[level + 1];
        let dir = if *cdesc { "DESC" } else { "ASC" };
        let pm = Self::path_match(ctx, level, "__p");
        let proj = Self::group_proj(level + 1);
        let mut ksel = String::new();
        let mut rsel = String::new();
        for i in 0..l {
            if i <= level {
                ksel += &format!(", p.k{i}");
                rsel += &format!(", p.r{i}");
            } else if i == level + 1 {
                ksel += ", c.ck";
                rsel += ", (row_number() OVER (PARTITION BY c.pgid ORDER BY c.ck ".to_string().as_str();
                rsel += &format!("{dir}) - 1)::BIGINT");
            } else {
                ksel += ", NULL";
                rsel += ", NULL";
            }
        }
        // interleave k_i, r_i to match the column order  k0, r0, k1, r1 ...
        let mut cols_sel = String::new();
        for i in 0..l {
            let k = if i <= level { format!("p.k{i}") } else if i == level + 1 { "c.ck".to_string() } else { "NULL".to_string() };
            let r = if i <= level {
                format!("p.r{i}")
            } else if i == level + 1 {
                format!("(row_number() OVER (PARTITION BY c.pgid ORDER BY c.ck {dir}) - 1)::BIGINT")
            } else {
                "NULL".to_string()
            };
            cols_sel += &format!(", {k}, {r}");
        }
        let _ = (ksel, rsel);
        let w = &ctx.where_sql;
        let seq = &ctx.seq;
        let sql = format!(
            "BEGIN;
             INSERT INTO groups SELECT nextval('{seq}'), c.pgid, {lv}, c.ck, c.cnt{cols_sel}
               FROM (SELECT __p.__gid AS pgid, CAST({ccol} AS VARCHAR) AS ck, count(*)::BIGINT AS cnt
                       FROM data JOIN (SELECT {proj} FROM groups WHERE level = {level}
                            AND gid IN (SELECT gid FROM gexp) AND gid NOT IN (SELECT gid FROM gbuilt)) __p ON {pm}
                      WHERE {w} GROUP BY 1, 2) c
               JOIN groups p ON p.gid = c.pgid;
             INSERT INTO gbuilt SELECT gid FROM groups WHERE level = {level}
                  AND gid IN (SELECT gid FROM gexp) AND gid NOT IN (SELECT gid FROM gbuilt);
             COMMIT;",
            lv = level + 1
        );
        if let Err(e) = self.conn.execute_batch(&sql) {
            let _ = self.conn.execute_batch("ROLLBACK");
            return Err(anyhow::anyhow!("{}", first_line(&e.to_string())));
        }
        Ok(())
    }

    /// Visible groups (every ancestor open) as a recursive CTE named `vis`.
    const VIS: &'static str = "WITH RECURSIVE vis(gid) AS (
          SELECT gid FROM groups WHERE level = 0
          UNION ALL
          SELECT g.gid FROM groups g JOIN vis ON g.parent = vis.gid WHERE vis.gid IN (SELECT gid FROM gexp))";

    fn expand(&self, ctx: &GroupCtx, all: bool, cb: &mut impl FnMut(Built)) -> Result<()> {
        let l = ctx.cols.len();
        let GroupCtx { where_sql, order, sorted, .. } = ctx;
        // 1. make sure the children of every open group exist (level by level)
        // "Expand all" opens every group level; the data rows of the innermost groups only when the whole
        // view stays small (opening 50M rows would not be browsable anyway and needs a full sort).
        let rows_total: i64 = if all { self.conn.query_row("SELECT coalesce(sum(cnt),0) FROM groups WHERE level = 0", [], |r| r.get(0))? } else { 0 };
        for level in 0..l {
            if all && (level + 1 < l || rows_total <= EXPAND_ALL_ROWS) {
                self.conn.execute_batch(&format!(
                    "INSERT INTO gexp SELECT gid FROM groups WHERE level = {level} AND gid NOT IN (SELECT gid FROM gexp)"
                ))?;
            }
            if level + 1 < l {
                self.build_children(ctx, level)?;
                let total: i64 = self.conn.query_row("SELECT count(*) FROM groups", [], |r| r.get(0))?;
                if total > MAX_GROUPS {
                    bail!("{total} groups are too many to open at once (limit {MAX_GROUPS}) – open fewer groups");
                }
            }
        }
        // 2. the view: headers of visible groups + rows of open, visible leaf groups
        let rord: String = (0..l).map(|i| format!("r{i} NULLS FIRST")).collect::<Vec<_>>().join(", ");
        let rcols: String = (0..l).map(|i| format!(", r{i}")).collect();
        let leaf = l - 1;
        let proj = Self::group_proj(l);
        let pm = Self::path_match(ctx, leaf, "__g");
        let rsel: String = (0..l).map(|i| format!(", __g.__r{i} AS r{i}")).collect();
        let headers = format!("SELECT -1::BIGINT AS rid, g.gid{} , 0 AS kind, 0::BIGINT AS rn FROM groups g WHERE g.gid IN (SELECT gid FROM vis)",
            (0..l).map(|i| format!(", g.r{i} AS r{i}")).collect::<String>());
        let open: Vec<(i64, i64)> = {
            let mut st = self.conn.prepare(&format!(
                "{vis} SELECT gid, cnt FROM groups WHERE level = {leaf} AND gid IN (SELECT gid FROM gexp) AND gid IN (SELECT gid FROM vis) LIMIT 2",
                vis = Self::VIS
            ))?;
            let v = st.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<duckdb::Result<Vec<_>>>()?;
            v
        };
        if open.len() == 1 && open[0].1 as u64 > QUICK_ROWS {
            // exactly one big leaf group is open: show its first rows at once, the full view follows
            let gp = open[0].0;
            let table = format!("vq_{}", self.id);
            let ob = if *sorted { format!("ORDER BY {order}") } else { String::new() };
            let n = self.run(
                &format!(
                    "CREATE TABLE {t} AS {vis}
                     SELECT rid, (row_number() OVER (ORDER BY {rord}, kind, rn) - 1)::BIGINT AS pos, gid FROM (
                       {headers}
                       UNION ALL
                       SELECT rid, gid{rcols}, 1 AS kind, (row_number() OVER ())::BIGINT AS rn FROM
                         (SELECT data.rowid AS rid, __g.__gid AS gid{rsel} FROM data
                            JOIN (SELECT {proj} FROM groups WHERE gid = {gp}) __g ON {pm}
                           WHERE ({where_sql}) {ob} LIMIT {QUICK_ROWS}))",
                    t = quote_ident(&table),
                    vis = Self::VIS
                ),
                &table,
            )?;
            cb(Built { table, groups: None, mode: BuildMode::Expand, n, matching: 0, complete: false });
        }
        let table = format!("vf_{}", self.id);
        let rsel2: String = (0..l).map(|i| format!(", __g.__r{i} AS r{i}")).collect();
        let n = self.run(
            &format!(
                "CREATE TABLE {t} AS {vis}
                 SELECT rid, (row_number() OVER (ORDER BY {rord}, kind, rn) - 1)::BIGINT AS pos, gid FROM (
                   {headers}
                   UNION ALL
                   SELECT data.rowid AS rid, __g.__gid AS gid{rsel2}, 1 AS kind,
                          row_number() OVER (PARTITION BY __g.__gid ORDER BY {order}) AS rn
                     FROM data JOIN (SELECT {proj} FROM groups WHERE level = {leaf}
                                       AND gid IN (SELECT gid FROM gexp) AND gid IN (SELECT gid FROM vis)) __g ON {pm}
                    WHERE {where_sql})",
                t = quote_ident(&table),
                vis = Self::VIS
            ),
            &table,
        )?;
        cb(Built { table, groups: None, mode: BuildMode::Expand, n, matching: 0, complete: true });
        Ok(())
    }

    /// Run all stages, calling `cb` after each one (a quick first stage may be followed by the complete one).
    pub fn execute(&self, mut cb: impl FnMut(Built)) -> Result<()> {
        match &self.kind {
            JobKind::Filter { where_sql, order } => {
                // Stage 1: first QUICK_ROWS matches (LIMIT scan / top-N heap).
                let table = format!("vq_{}", self.id);
                let ob = if order.is_empty() { String::new() } else { format!("ORDER BY {order}") };
                let n = self.run(
                    &format!(
                        "CREATE TABLE {t} AS SELECT rid, (row_number() OVER ()) - 1 AS pos FROM \
                         (SELECT rowid AS rid FROM data WHERE {where_sql} {ob} LIMIT {QUICK_ROWS})",
                        t = quote_ident(&table)
                    ),
                    &table,
                )?;
                let complete = n < QUICK_ROWS;
                cb(Built { table, groups: None, mode: BuildMode::Filter, n, matching: n, complete });
                if complete {
                    return Ok(());
                }
                // Stage 2: the complete view.
                let table = format!("vf_{}", self.id);
                let over = if order.is_empty() { String::new() } else { format!("ORDER BY {order}") };
                let n = self.run(
                    &format!(
                        "CREATE TABLE {t} AS SELECT rowid AS rid, (row_number() OVER ({over}) - 1)::BIGINT AS pos FROM data WHERE {where_sql}",
                        t = quote_ident(&table)
                    ),
                    &table,
                )?;
                cb(Built { table, groups: None, mode: BuildMode::Filter, n, matching: n, complete: true });
            }
            JobKind::GroupBuild { ctx, cache } => cb(self.group_build(ctx, cache.as_deref())?),
            JobKind::Expand { ctx, all } => self.expand(ctx, *all, &mut cb)?,
        }
        Ok(())
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        self.cancel_job();
    }
}
