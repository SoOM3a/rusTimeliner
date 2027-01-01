//! Background thread that owns one DuckDB engine per open tab so the UI never blocks.
//! Requests are coalesced per tab: while the user drags the scrollbar only the most
//! recent `Fetch` is executed, and only the most recent `SetView`.

use crate::engine::{BuildJob, Built, Column, Engine, Prepared, Row, Settings, ViewInfo, ViewSpec, is_interrupt};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::thread;

pub type TabId = u64;

pub enum Cmd {
    Open { tab: TabId, path: PathBuf },
    Close { tab: TabId },
    SetView { tab: TabId, generation: u64, spec: ViewSpec },
    Fetch { tab: TabId, generation: u64, start: u64, len: u64, rules: Vec<String> },
    Tag { tab: TabId, rid: i64, on: bool },
    TagVisible { tab: TabId, spec: ViewSpec, on: bool },
    TagRange { tab: TabId, start: u64, end: u64, on: bool },
    ToggleGroup { tab: TabId, generation: u64, gpos: i64 },
    SetAllGroups { tab: TabId, generation: u64, expanded: bool },
    Export { tab: TabId, spec: ViewSpec, cols: Vec<usize>, dest: PathBuf },
    CopyRange { tab: TabId, start: u64, end: u64, cols: Vec<usize>, headers: bool },
    Distinct { tab: TabId, col: usize, contains: String },
    FullRow { tab: TabId, rid: i64 },
    CopyCell { tab: TabId, rid: i64, col: usize },
    /// Internal: a background build finished a stage.
    ViewBuilt { tab: TabId, generation: u64, job: u64, built: Built },
    ViewFailed { tab: TabId, generation: u64, job: u64, text: String },
    Shutdown,
}

pub enum Evt {
    Phase { tab: TabId, text: String },
    Opened { tab: TabId, path: PathBuf, columns: Vec<Column>, total: u64, tagged: Vec<i64> },
    ViewReady { tab: TabId, generation: u64, info: ViewInfo },
    Rows { tab: TabId, generation: u64, start: u64, rows: Vec<Row> },
    TagsChanged { tab: TabId, tagged: Vec<i64> },
    Distinct { tab: TabId, col: usize, values: Vec<(Option<String>, u64)> },
    FullRow { tab: TabId, rid: i64, cells: Vec<Option<String>> },
    Clipboard(String),
    Info(String),
    Error { tab: Option<TabId>, text: String },
}

pub struct Handle {
    pub tx: Sender<Cmd>,
    pub rx: Receiver<Evt>,
}

pub fn spawn(settings: Settings, wake: impl Fn() + Send + 'static) -> Handle {
    let (tx, crx) = channel::<Cmd>();
    let (etx, rx) = channel::<Evt>();
    let self_tx = tx.clone();
    thread::Builder::new()
        .name("duckdb-worker".into())
        .spawn(move || run(settings, crx, etx, wake, self_tx))
        .expect("spawn worker");
    Handle { tx, rx }
}

fn run(settings: Settings, crx: Receiver<Cmd>, etx: Sender<Evt>, wake: impl Fn(), self_tx: Sender<Cmd>) {
    let mut engines: HashMap<TabId, Engine> = HashMap::new();
    let send = |e: Evt| {
        let _ = etx.send(e);
        wake();
    };

    while let Ok(first) = crx.recv() {
        let mut batch = vec![first];
        while let Ok(c) = crx.try_recv() {
            batch.push(c);
        }
        // index of the last SetView / Fetch per tab – earlier ones are superseded
        let mut last_view: HashMap<TabId, usize> = HashMap::new();
        let mut last_fetch: HashMap<TabId, usize> = HashMap::new();
        for (i, c) in batch.iter().enumerate() {
            match c {
                Cmd::SetView { tab, .. } => {
                    last_view.insert(*tab, i);
                }
                Cmd::Fetch { tab, .. } => {
                    last_fetch.insert(*tab, i);
                }
                _ => {}
            }
        }

        for (i, cmd) in batch.into_iter().enumerate() {
            match cmd {
                Cmd::Shutdown => return,
                Cmd::Close { tab } => {
                    engines.remove(&tab);
                }
                Cmd::Open { tab, path } => {
                    engines.remove(&tab);
                    let phase = |s: &str| send(Evt::Phase { tab, text: s.to_string() });
                    match Engine::open(&path, &settings, &phase) {
                        Ok(e) => {
                            let tagged = e.tagged().unwrap_or_default();
                            send(Evt::Opened { tab, path, columns: e.columns.clone(), total: e.total, tagged });
                            engines.insert(tab, e);
                        }
                        Err(e) => send(Evt::Error { tab: Some(tab), text: format!("Open failed: {e:#}") }),
                    }
                }
                Cmd::SetView { tab, generation, spec } => {
                    if last_view.get(&tab) != Some(&i) {
                        continue;
                    }
                    if let Some(e) = engines.get_mut(&tab) {
                        send(Evt::Phase { tab, text: "Filtering / sorting …".into() });
                        match e.begin_view(&spec) {
                            Ok(Prepared::Done(info)) => send(Evt::ViewReady { tab, generation, info }),
                            Ok(Prepared::Job(job)) => spawn_job(job, tab, generation, self_tx.clone()),
                            Err(err) => send(Evt::Error { tab: Some(tab), text: format!("Filter error: {err:#}") }),
                        }
                    }
                }
                Cmd::ViewBuilt { tab, generation, job, built } => {
                    if let Some(e) = engines.get_mut(&tab) {
                        match e.install_view(job, built) {
                            Ok(Some(info)) => send(Evt::ViewReady { tab, generation, info }),
                            Ok(None) => {}
                            Err(err) => send(Evt::Error { tab: Some(tab), text: format!("Filter error: {err:#}") }),
                        }
                    }
                }
                Cmd::ViewFailed { tab, generation: _, job, text } => {
                    if engines.get(&tab).is_some_and(|e| e.is_current_job(job)) {
                        send(Evt::Error { tab: Some(tab), text: format!("Filter error: {text}") });
                    }
                }
                Cmd::Fetch { tab, generation, start, len, rules } => {
                    if last_fetch.get(&tab) != Some(&i) {
                        continue;
                    }
                    if let Some(e) = engines.get(&tab) {
                        let res = match e.fetch(start, len, &rules) {
                            Ok(rows) => Ok(rows),
                            Err(err) if !rules.is_empty() => {
                                // a broken colour rule must not blank the grid
                                send(Evt::Error { tab: Some(tab), text: format!("Colour rule error: {err:#}") });
                                e.fetch(start, len, &[])
                            }
                            Err(err) => Err(err),
                        };
                        match res {
                            Ok(rows) => send(Evt::Rows { tab, generation, start, rows }),
                            Err(err) => send(Evt::Error { tab: Some(tab), text: format!("Fetch error: {err:#}") }),
                        }
                    }
                }
                Cmd::Tag { tab, rid, on } => {
                    if let Some(e) = engines.get(&tab) {
                        if let Err(err) = e.set_tag(rid, on) {
                            send(Evt::Error { tab: Some(tab), text: format!("Tag error: {err:#}") });
                        }
                    }
                }
                Cmd::TagVisible { tab, spec, on } => {
                    if let Some(e) = engines.get(&tab) {
                        match e.set_tag_all_visible(&spec, on) {
                            Ok(()) => send(Evt::TagsChanged { tab, tagged: e.tagged().unwrap_or_default() }),
                            Err(err) => send(Evt::Error { tab: Some(tab), text: format!("Tag error: {err:#}") }),
                        }
                    }
                }
                Cmd::TagRange { tab, start, end, on } => {
                    if let Some(e) = engines.get(&tab) {
                        match e.tag_range(start, end, on) {
                            Ok(()) => send(Evt::TagsChanged { tab, tagged: e.tagged().unwrap_or_default() }),
                            Err(err) => send(Evt::Error { tab: Some(tab), text: format!("Tag error: {err:#}") }),
                        }
                    }
                }
                Cmd::ToggleGroup { tab, generation, gpos } => {
                    if let Some(e) = engines.get_mut(&tab) {
                        match e.begin_expand(Some(gpos), false) {
                            Ok(Prepared::Job(job)) => spawn_job(job, tab, generation, self_tx.clone()),
                            Ok(Prepared::Done(info)) => send(Evt::ViewReady { tab, generation, info }),
                            Err(err) => send(Evt::Error { tab: Some(tab), text: format!("Group error: {err:#}") }),
                        }
                    }
                }
                Cmd::SetAllGroups { tab, generation, expanded } => {
                    if let Some(e) = engines.get_mut(&tab) {
                        send(Evt::Phase { tab, text: "Updating groups …".into() });
                        match e.begin_expand(None, expanded) {
                            Ok(Prepared::Job(job)) => spawn_job(job, tab, generation, self_tx.clone()),
                            Ok(Prepared::Done(info)) => send(Evt::ViewReady { tab, generation, info }),
                            Err(err) => send(Evt::Error { tab: Some(tab), text: format!("Group error: {err:#}") }),
                        }
                    }
                }
                Cmd::Export { tab, spec, cols, dest } => {
                    if let Some(e) = engines.get(&tab) {
                        send(Evt::Phase { tab, text: "Exporting …".into() });
                        match e.export(&spec, &cols, &dest) {
                            Ok(()) => send(Evt::Info(format!("Exported to {}", dest.display()))),
                            Err(err) => send(Evt::Error { tab: Some(tab), text: format!("Export failed: {err:#}") }),
                        }
                    }
                }
                Cmd::CopyRange { tab, start, end, cols, headers } => {
                    if let Some(e) = engines.get(&tab) {
                        match e.copy_text(start, end, &cols, headers) {
                            Ok(t) => send(Evt::Clipboard(t)),
                            Err(err) => send(Evt::Error { tab: Some(tab), text: format!("Copy failed: {err:#}") }),
                        }
                    }
                }
                Cmd::CopyCell { tab, rid, col } => {
                    if let Some(e) = engines.get(&tab) {
                        match e.full_row(rid) {
                            Ok(cells) => send(Evt::Clipboard(cells.get(col).cloned().flatten().unwrap_or_default())),
                            Err(err) => send(Evt::Error { tab: Some(tab), text: format!("Copy failed: {err:#}") }),
                        }
                    }
                }
                Cmd::FullRow { tab, rid } => {
                    if let Some(e) = engines.get(&tab) {
                        match e.full_row(rid) {
                            Ok(cells) => send(Evt::FullRow { tab, rid, cells }),
                            Err(err) => send(Evt::Error { tab: Some(tab), text: format!("Row load failed: {err:#}") }),
                        }
                    }
                }
                Cmd::Distinct { tab, col, contains } => {
                    if let Some(e) = engines.get(&tab) {
                        match e.distinct_values(col, &contains, 500) {
                            Ok(values) => send(Evt::Distinct { tab, col, values }),
                            Err(err) => send(Evt::Error { tab: Some(tab), text: format!("Value list failed: {err:#}") }),
                        }
                    }
                }
            }
        }
    }
}

/// Run a background build on its own thread; every finished stage comes back as a `ViewBuilt` command.
fn spawn_job(job: BuildJob, tab: TabId, generation: u64, tx: Sender<Cmd>) {
    thread::spawn(move || {
        let id = job.id;
        let r = job.execute(|built| {
            let _ = tx.send(Cmd::ViewBuilt { tab, generation, job: id, built });
        });
        if let Err(e) = r {
            if !is_interrupt(&e) {
                let _ = tx.send(Cmd::ViewFailed { tab, generation, job: id, text: format!("{e:#}") });
            }
        }
    });
}
