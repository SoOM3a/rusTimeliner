# Timeline Explorer (Rust + DuckDB)

Fast viewer for huge CSV/TSV/JSONL/Parquet timelines, modelled on Eric Zimmerman's Timeline Explorer.

    cargo run --release -- path/to/file.csv      # or File > Open / drag & drop
    cargo test --release                         # engine tests
    cargo run --release --example gen_csv -- /tmp/big.csv 50000000
    cargo run --release --example bench   -- /tmp/big.csv

## How big files are handled (never loaded into RAM)
* glogg never loads the file either: it scans it once in blocks to build a sparse line-offset index and re-reads only the lines on screen.
* Here DuckDB's parallel CSV reader *streams* the file into an on-disk `.duckdb` store (cache dir `$TMP/timeline-explorer-rs`, keyed by path+size+mtime, so reopening is instant). DuckDB memory is capped (`Settings::memory_limit`, default 2GB) and spills to disk.
* The UI holds only one window (~200 rows). Scrolling is custom (not egui's f32 scroll area), so 100M+ rows work.
* Filter/sort materialise a `view(rid,pos)` table of rowids only; pages are fetched by position. Identity view (no filter/sort) is a direct rowid range.
* All DuckDB work runs on a worker thread; scroll/filter requests are coalesced.

## Features (vs. Timeline Explorer)
* **Tabs** – open several files (File > Open, Ctrl+O, drag & drop, or pass paths on the command line).
* **Filtering** – per-column quick filter (click the box: pop-up list of all distinct values with counts, tick one or many; or type to narrow) + typed filter dropdown (text / number / date-time / on-date / boolean / pick-values with counts / empty), global search, "tagged only", and a **filter-expression bar** evaluated by DuckDB (`[Host] = 'DC01' AND Contains([Message],'x')`, any DuckDB function / sub-select).
* **Sorting** – click header, shift+click for multi-sort.
* **Group by** – right-click header > Group by; expand/collapse groups, Expand all / Collapse all.
* **Colour rules** – View > Colour rules; rule = filter-bar expression + colours (first match wins).
* **Drag & drop columns** – drag a header to reorder; drop it outside the header strip to hide it; drop it on the group bar to group by it (drag the group chip out to ungroup).
* **Columns** – right-click header: hide, move left/right, pin (frozen) columns, best fit; View > Column chooser.
* **Selection & clipboard** – click / shift+click / arrows / PgUp/PgDn / Ctrl+A; Ctrl+C copies rows (TSV), Ctrl+Shift+C with headers; right-click menu: copy cell, show only / hide this value, tag, group by.
* **Tags** – checkbox column, Space toggles selected rows, tag all in filter, export tagged. Tags persist per file.
* **Details pane** – full values of the selected row (View > Details pane).
* **Go to row** (Ctrl+G), **search focus** (Ctrl+F); "Line" column shows the original line number.
* **Export** current filter/sort to CSV / TSV / Parquet / JSON (DuckDB COPY, streaming).
* **Layouts** – File > Save/Load layout (JSON: columns, filters, sort, group, colour rules, query).

## Filter syntax (per column)
`text` contains · `=text` equals · `!text` not contains · `~regex` · `!~regex` · `>x >=x <x <=x` (numeric or ISO-date) · `empty` / `!empty`. Top bar searches all columns. Shift+click header = multi-sort.

## Not done yet
Group-by, conditional colouring, column/layout persistence, per-column type override, cell detail pane, xlsx input.

## Big tables: first rows in milliseconds

A filter, query, global search or sort no longer waits for the whole table:

1. **Stage 1 (ms – seconds):** the first 100,000 matches (a `LIMIT` scan, or a top-N heap when sorted) are shown at once.
2. **Stage 2 (background):** the full row count and sort order are built on a second DuckDB connection; the status
   bar says "first 100,000 matches shown · counting / sorting …". Scrolling, tagging and new filters keep working;
   a new filter cancels the running build (DuckDB interrupt).

Measured on 50M rows / 4 GB (2 cores): `Host = X` first rows 30 ms (full count 4 s), sort by a column 0.8–1.2 s
(full sort 13 s, was 10–14 s before first rows), query / global search that match few rows still need one scan
(3 s / 13 s) but no longer block the UI. `cargo run --release --example bench_async -- file.csv` reproduces it.

### Group-by

Group-by is one parallel hash aggregate over just the group column; no per-row table is built. Opening a group
builds only that group's rows (first 100,000 shown at once, the rest in the background). A group-by over the whole
table is cached in the database file, so repeating it is instant. Columns with more than 5,000,000 distinct values
are refused up front (HyperLogLog estimate, about a second) instead of running for minutes or running out of memory.
On 50M rows: group by Host 0.1 s (was ~25 s), expand a 10M-row group: first rows 65 ms, complete 1.9 s.
`cargo run --release --example bench_group -- file.csv <column index>` times any column.

### Nested groups

Drop several column headers on the group bar (or use the header menu → Group by) to nest groups, outermost first,
e.g. `Host ▸ User ▸ EventId`. Click a chip to remove that level, drag it out of the bar to remove it, or "Ungroup".
Only the outermost level is aggregated up front; the sub-groups of a group are computed when you open it, so
opening is a single scan of the group columns and big files stay fast. Open/closed state is remembered when a parent is
collapsed and re-opened. "Expand all" opens every group level; it lists the data rows too only when at most
2,000,000 rows match (otherwise open the leaf groups you want). Saved layouts keep the grouping.
