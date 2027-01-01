//! One open file = one `Tab`: its own DuckDB engine on the worker thread, view state
//! (filters, sort, grouping, columns, selection, colour rules) and the virtual grid.
//!
//! The grid is *virtual*: we only ever hold one small window of rows (`cache`) and
//! implement scrolling ourselves (wheel / keys / custom scrollbar). That sidesteps
//! f32 precision limits of a native scroll area, so hundreds of millions of rows scroll.

use crate::engine::{valid_timestamp, CmpOp, ColFilter, Column as DbColumn, Row, TextOp, ViewSpec};
use crate::worker::{Cmd, Evt, TabId};
use egui::{Align, Color32, RichText, Sense, Vec2};
use egui_extras::{Column, TableBuilder};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::path::PathBuf;
use std::sync::mpsc::Sender;
use std::time::{Duration, Instant};

pub const ROW_H: f32 = 20.0;
pub const HEADER_H: f32 = 50.0;
const FILTER_DEBOUNCE: Duration = Duration::from_millis(300);

/// Colour rule: rows matching `expr` (same language as the filter bar) get these colours. First match wins.
#[derive(Clone, Serialize, Deserialize)]
pub struct Rule {
    pub name: String,
    pub expr: String,
    pub bg: [u8; 3],
    pub fg: [u8; 3],
    pub use_fg: bool,
    pub enabled: bool,
}

impl Rule {
    pub fn new(name: &str, expr: &str, bg: [u8; 3]) -> Rule {
        Rule { name: name.into(), expr: expr.into(), bg, fg: [255, 255, 255], use_fg: false, enabled: true }
    }
}

/// Name-based so a layout can be re-applied to another file with the same columns.
#[derive(Serialize, Deserialize, Default)]
pub struct Layout {
    pub order: Vec<String>,
    pub hidden: Vec<String>,
    pub pinned: usize,
    pub widths: Vec<(String, f32)>,
    pub rules: Vec<Rule>,
    pub query: String,
    pub search: String,
    pub tagged_only: bool,
    pub sort: Vec<(String, bool)>,
    #[serde(default)]
    pub group: Option<String>,
    #[serde(default)]
    pub groups: Vec<String>,
    pub filters: Vec<(String, ColFilter)>,
}

#[derive(Clone, Copy, PartialEq)]
enum HdrAct {
    SortAsc,
    SortDesc,
    SortNone,
    Hide,
    PinHere,
    Unpin,
    MoveLeft,
    MoveRight,
    BestFit,
    GroupBy,
    Ungroup,
    ClearFilter,
}

enum MenuAct {
    CopyCell(u64, usize),
    CopyRows(bool),
    ShowOnly(usize, String),
    Exclude(usize, String),
    ClearFilter(usize),
    Tag(bool),
    GroupBy(usize),
    Details,
}

#[derive(Clone, Copy)]
struct Drag {
    col: usize,
    from_group: bool,
}

enum DropTarget {
    None,
    Group,
    Hide,
    Move { target: usize, after: bool },
    Edge { end: bool },
}

#[derive(Default)]
struct Acts {
    toggle_tag: Option<(i64, bool)>,
    sort_click: Option<(usize, bool)>,
    filters_changed: bool,
    click: Option<(u64, Option<usize>, egui::Modifiers)>,
    ctx_set: Option<(u64, usize)>,
    toggle_group: Option<i64>,
    hdr: Option<(usize, HdrAct)>,
    menu: Option<MenuAct>,
    group_labels: Vec<(egui::Rect, usize, String, bool)>,
    hdr_rects: Vec<(egui::Rect, usize)>,
    drag_start: Option<usize>,
}

pub struct Tab {
    pub id: TabId,
    tx: Sender<Cmd>,
    pub title: String,
    pub path: Option<PathBuf>,
    pub loading: bool,

    pub columns: Vec<DbColumn>,
    /// display order of columns (indices into `columns`)
    pub order: Vec<usize>,
    pub hidden: Vec<bool>,
    /// number of leading visible columns that stay put while scrolling horizontally
    pub pinned: usize,
    widths: Vec<f32>,
    width_epoch: u32,

    pub total: u64,
    pub visible: u64,
    pub matching: u64,

    pub spec: ViewSpec,
    applied_spec: ViewSpec,
    spec_changed_at: Option<Instant>,
    generation: u64,
    view_pending: bool,

    /// virtual scroll position (fractional index of the first visible line)
    pub top: f64,
    page: usize,
    cache_start: u64,
    cache: Vec<Row>,
    fetch_inflight: Option<(u64, u64)>,

    pub anchor: Option<u64>,
    pub cursor: Option<u64>,
    sel_col: Option<usize>,
    pub tagged: HashSet<i64>,
    ctx_target: Option<(u64, usize)>,
    want_details: bool,
    /// untruncated values of the row shown in the details pane: (rid, cells)
    full_row: Option<(i64, Vec<Option<String>>)>,
    full_req: Option<i64>,
    quick_open: Option<usize>,
    /// user-adjustable size of the value drop-downs (shared by all columns)
    popup_w: f32,
    quick_filter_view: bool,
    popup_h: f32,
    drag: Option<Drag>,
    hdr_rects: Vec<(egui::Rect, usize)>,
    group_rect: egui::Rect,

    pub rules: Vec<Rule>,
    pub query_text: String,
    query_history: Vec<String>,
    distinct: HashMap<usize, Vec<(Option<String>, u64)>>,
    drafts: HashMap<usize, Draft>,

    pub status: String,
    pub error: Option<String>,
    pub busy: bool,
    pub busy_since: Option<Instant>,
}

impl Tab {
    pub fn new(id: TabId, tx: Sender<Cmd>, path: PathBuf) -> Tab {
        let title = path.file_name().map(|n| n.to_string_lossy().to_string()).unwrap_or_else(|| "file".into());
        Tab {
            id,
            tx,
            title,
            path: Some(path),
            loading: true,
            columns: vec![],
            order: vec![],
            hidden: vec![],
            pinned: 0,
            widths: vec![],
            width_epoch: 0,
            total: 0,
            visible: 0,
            matching: 0,
            spec: ViewSpec::default(),
            applied_spec: ViewSpec::default(),
            spec_changed_at: None,
            generation: 0,
            view_pending: false,
            top: 0.0,
            page: 30,
            cache_start: 0,
            cache: vec![],
            fetch_inflight: None,
            anchor: None,
            cursor: None,
            sel_col: None,
            tagged: HashSet::new(),
            ctx_target: None,
            want_details: false,
            full_row: None,
            full_req: None,
            quick_open: None,
            popup_w: 360.0,
            quick_filter_view: false,
            popup_h: 300.0,
            drag: None,
            hdr_rects: vec![],
            group_rect: egui::Rect::NOTHING,
            rules: vec![],
            query_text: String::new(),
            query_history: vec![],
            distinct: HashMap::new(),
            drafts: HashMap::new(),
            status: "Opening …".into(),
            error: None,
            busy: true,
            busy_since: Some(Instant::now()),
        }
    }

    fn send(&self, c: Cmd) {
        let _ = self.tx.send(c);
    }

    pub fn open_cmd(&self) {
        if let Some(p) = &self.path {
            self.send(Cmd::Open { tab: self.id, path: p.clone() });
        }
    }

    pub fn close(&self) {
        self.send(Cmd::Close { tab: self.id });
    }

    fn busy_on(&mut self) {
        self.busy = true;
        self.busy_since = Some(Instant::now());
    }

    // ---------------------------------------------------------------- events
    pub fn on_event(&mut self, ev: Evt) {
        match ev {
            Evt::Phase { text, .. } => self.status = text,
            Evt::Opened { path, columns, total, tagged, .. } => {
                let n = columns.len();
                self.hidden = vec![false; n];
                self.order = (0..n).collect();
                self.widths = columns
                    .iter()
                    .map(|c| match c.dtype.as_str() {
                        "BIGINT" | "INTEGER" | "SMALLINT" | "TINYINT" | "DOUBLE" | "BOOLEAN" => 90.0,
                        t if t.starts_with("TIMESTAMP") => 160.0,
                        _ => 180.0,
                    })
                    .collect();
                self.spec = ViewSpec { col_filters: vec![ColFilter::None; n], ..Default::default() };
                self.applied_spec = self.spec.clone();
                self.columns = columns;
                self.total = total;
                self.visible = total;
                self.matching = total;
                self.tagged = tagged.into_iter().collect();
                self.distinct.clear();
                self.drafts.clear();
                self.query_text.clear();
                self.path = Some(path.clone());
                self.reset_view_state();
                self.loading = false;
                self.busy = false;
                self.status = format!("{} rows", fmt_n(total));
            }
            Evt::ViewReady { generation, info, .. } => {
                if generation == self.generation {
                    self.visible = info.visible;
                    self.matching = info.matching;
                    self.view_pending = false;
                    self.busy = !info.complete; // keep the busy indicator while the full count / sort finishes
                    self.cache.clear();
                    self.fetch_inflight = None;
                    self.top = self.top.min(info.visible.saturating_sub(1) as f64);
                    self.status = if !info.complete && !self.spec.group.is_empty() {
                        format!("showing the first {} lines · loading the rest of the open group … (you can keep working)", fmt_n(info.visible))
                    } else if !info.complete {
                        format!("first {} matches shown · counting / sorting all {} rows … (you can keep working)", fmt_n(info.visible), fmt_n(self.total))
                    } else if !self.spec.group.is_empty() {
                        format!("{} rows in view · {} total", fmt_n(info.matching), fmt_n(self.total))
                    } else {
                        format!("{} of {} rows", fmt_n(info.visible), fmt_n(self.total))
                    };
                }
            }
            Evt::Rows { generation, start, rows, .. } => {
                if generation == self.generation {
                    self.cache_start = start;
                    self.cache = rows;
                    self.fetch_inflight = None;
                }
            }
            Evt::TagsChanged { tagged, .. } => self.tagged = tagged.into_iter().collect(),
            Evt::FullRow { rid, cells, .. } => {
                if self.full_req == Some(rid) {
                    self.full_req = None;
                }
                self.full_row = Some((rid, cells));
            }
            Evt::Distinct { col, values, .. } => {
                self.distinct.insert(col, values);
            }
            Evt::Error { text, .. } => {
                self.error = Some(text);
                self.busy = false;
                self.view_pending = false;
                self.loading = false;
            }
            Evt::Clipboard(_) | Evt::Info(_) => {}
        }
    }

    fn reset_view_state(&mut self) {
        self.generation += 1;
        self.cache.clear();
        self.cache_start = 0;
        self.fetch_inflight = None;
        self.anchor = None;
        self.cursor = None;
        self.sel_col = None;
        self.top = 0.0;
    }

    // ---------------------------------------------------------------- view spec
    pub fn mark_spec_changed(&mut self) {
        self.spec_changed_at = Some(Instant::now());
    }

    fn apply_now(&mut self) {
        self.spec_changed_at = Some(Instant::now() - FILTER_DEBOUNCE);
    }

    pub fn apply_view_if_due(&mut self, ctx: &egui::Context) {
        if let Some(t) = self.spec_changed_at {
            if t.elapsed() >= FILTER_DEBOUNCE {
                self.spec_changed_at = None;
                if self.spec != self.applied_spec {
                    self.applied_spec = self.spec.clone();
                    self.generation += 1;
                    self.view_pending = true;
                    self.busy_on();
                    self.error = None;
                    self.send(Cmd::SetView { tab: self.id, generation: self.generation, spec: self.spec.clone() });
                }
            } else {
                ctx.request_repaint_after(FILTER_DEBOUNCE);
            }
        }
    }

    /// Add a nesting level (innermost); a column that is already grouped is left where it is.
    pub fn add_group(&mut self, ci: usize) {
        if !self.spec.group.contains(&ci) {
            self.spec.group.push(ci);
            self.mark_spec_changed();
        }
    }

    pub fn clear_all_filters(&mut self) {
        self.spec.search.clear();
        self.spec.col_filters.iter_mut().for_each(|f| *f = ColFilter::None);
        self.spec.sort.clear();
        self.spec.tagged_only = false;
        self.spec.query.clear();
        self.spec.group.clear();
        self.query_text.clear();
        self.mark_spec_changed();
    }

    fn enabled_rules(&self) -> Vec<String> {
        // keep indices stable: disabled rules become empty expressions
        self.rules.iter().map(|r| if r.enabled { r.expr.clone() } else { String::new() }).collect()
    }

    pub fn rules_changed(&mut self) {
        self.cache.clear();
        self.fetch_inflight = None;
        self.error = None;
    }

    pub fn ensure_window(&mut self) {
        if self.columns.is_empty() || self.view_pending || self.visible == 0 {
            return;
        }
        let first = self.top as u64;
        let last = first + self.page as u64;
        let cache_end = self.cache_start + self.cache.len() as u64;
        let have = !self.cache.is_empty() && first >= self.cache_start && (last <= cache_end || cache_end >= self.visible);
        if have {
            return;
        }
        let len = (self.page as u64 * 4).max(200);
        let start = first.saturating_sub(len / 4);
        if self.fetch_inflight == Some((self.generation, start)) {
            return;
        }
        self.fetch_inflight = Some((self.generation, start));
        self.send(Cmd::Fetch { tab: self.id, generation: self.generation, start, len, rules: self.enabled_rules() });
    }

    fn row_at(&self, pos: u64) -> Option<&Row> {
        if pos < self.cache_start {
            return None;
        }
        self.cache.get((pos - self.cache_start) as usize)
    }

    pub fn scroll_by(&mut self, rows: f64) {
        let max = self.visible.saturating_sub(self.page as u64) as f64;
        self.top = (self.top + rows).clamp(0.0, max.max(0.0));
    }

    pub fn goto_row(&mut self, one_based: u64) {
        if self.visible == 0 {
            return;
        }
        let p = one_based.saturating_sub(1).min(self.visible - 1);
        self.anchor = Some(p);
        self.cursor = Some(p);
        self.top = (p as f64 - (self.page as f64) / 2.0).max(0.0);
        self.scroll_by(0.0);
    }

    pub fn vis_cols(&self) -> Vec<usize> {
        self.order.iter().copied().filter(|i| !self.hidden[*i]).collect()
    }

    fn sel_range(&self) -> Option<(u64, u64)> {
        let (a, c) = (self.anchor?, self.cursor?);
        Some((a.min(c), a.max(c)))
    }

    // ---------------------------------------------------------------- selection / keys
    pub fn handle_keys(&mut self, ctx: &egui::Context) {
        if ctx.egui_wants_keyboard_input() || self.visible == 0 {
            return;
        }
        let page = self.page as i64;
        let (up, down, pgup, pgdn, home, end, copy, shift, space, all) = ctx.input(|i| {
            (
                i.key_pressed(egui::Key::ArrowUp),
                i.key_pressed(egui::Key::ArrowDown),
                i.key_pressed(egui::Key::PageUp),
                i.key_pressed(egui::Key::PageDown),
                i.key_pressed(egui::Key::Home),
                i.key_pressed(egui::Key::End),
                i.key_pressed(egui::Key::C) && i.modifiers.command,
                i.modifiers.shift,
                i.key_pressed(egui::Key::Space),
                i.key_pressed(egui::Key::A) && i.modifiers.command,
            )
        });
        let d: i64 = if up { -1 } else if down { 1 } else if pgup { -page } else if pgdn { page } else if home { i64::MIN / 2 } else if end { i64::MAX / 2 } else { 0 };
        if d != 0 {
            let cur = self.cursor.unwrap_or(self.top as u64) as i64;
            let n = (cur + d).clamp(0, self.visible.saturating_sub(1) as i64) as u64;
            self.cursor = Some(n);
            if !shift || self.anchor.is_none() {
                self.anchor = Some(n);
            }
            if (n as f64) < self.top {
                self.top = n as f64;
            } else if n as f64 >= self.top + page as f64 {
                self.top = n as f64 - page as f64 + 1.0;
            }
            self.scroll_by(0.0);
        }
        if all {
            self.anchor = Some(0);
            self.cursor = Some(self.visible - 1);
        }
        if space {
            if let Some((a, b)) = self.sel_range() {
                let on = !self.row_at(a).map_or(false, |r| self.tagged.contains(&r.rid));
                self.tag_selection(a, b, on);
            }
        }
        if copy {
            let headers = ctx.input(|i| i.modifiers.shift);
            if !headers && self.sel_col.is_some() {
                self.copy_cells();
            } else {
                self.copy_selection(headers);
            }
        }
    }

    fn tag_selection(&mut self, a: u64, b: u64, on: bool) {
        if a == b {
            if let Some(rid) = self.row_at(a).map(|r| r.rid).filter(|r| *r >= 0) {
                if on { self.tagged.insert(rid); } else { self.tagged.remove(&rid); }
                self.send(Cmd::Tag { tab: self.id, rid, on });
            }
        } else {
            self.send(Cmd::TagRange { tab: self.id, start: a, end: b + 1, on });
        }
    }

    /// Ctrl+C on a clicked cell: that cell's complete value (one row) or that column of every selected row.
    fn copy_cells(&mut self) {
        let (Some(col), Some((a, b))) = (self.sel_col, self.sel_range()) else { return };
        if a == b {
            match self.row_at(a).map(|r| r.rid) {
                Some(rid) if rid >= 0 => self.send(Cmd::CopyCell { tab: self.id, rid, col }),
                _ => self.copy_selection(false),
            }
        } else {
            self.send(Cmd::CopyRange { tab: self.id, start: a, end: b + 1, cols: vec![col], headers: false });
        }
    }

    fn copy_selection(&mut self, headers: bool) {
        if let Some((a, b)) = self.sel_range() {
            self.send(Cmd::CopyRange { tab: self.id, start: a, end: b + 1, cols: self.vis_cols(), headers });
        }
    }

    // ---------------------------------------------------------------- column layout
    fn toggle_sort(&mut self, col: usize, multi: bool) {
        let cur = self.spec.sort.iter().position(|(c, _)| *c == col);
        match (cur, multi) {
            (Some(i), _) => {
                if self.spec.sort[i].1 {
                    self.spec.sort.remove(i);
                } else {
                    self.spec.sort[i].1 = true;
                }
            }
            (None, true) => self.spec.sort.push((col, false)),
            (None, false) => self.spec.sort = vec![(col, false)],
        }
        self.mark_spec_changed();
    }

    fn set_sort(&mut self, col: usize, desc: Option<bool>) {
        self.spec.sort.retain(|(c, _)| *c != col);
        if let Some(d) = desc {
            self.spec.sort = vec![(col, d)];
        }
        self.mark_spec_changed();
    }

    pub fn best_fit(&mut self, only: Option<usize>) {
        let cols: Vec<usize> = match only {
            Some(c) => vec![c],
            None => self.vis_cols(),
        };
        for ci in cols {
            let mut max = self.columns[ci].name.chars().count() + 4;
            for r in &self.cache {
                if let Some(Some(s)) = r.cells.get(ci) {
                    max = max.max(s.chars().count().min(120));
                }
            }
            self.widths[ci] = (max as f32 * 7.2 + 18.0).clamp(50.0, 900.0);
        }
        self.width_epoch += 1;
    }

    fn move_col(&mut self, ci: usize, dir: i32) {
        let vis = self.vis_cols();
        if let Some(p) = vis.iter().position(|c| *c == ci) {
            let np = p as i32 + dir;
            if np >= 0 && (np as usize) < vis.len() {
                let other = vis[np as usize];
                let (i, j) = (
                    self.order.iter().position(|c| *c == ci).unwrap(),
                    self.order.iter().position(|c| *c == other).unwrap(),
                );
                self.order.swap(i, j);
                self.width_epoch += 1;
            }
        }
    }

    fn do_hdr(&mut self, ci: usize, a: HdrAct) {
        match a {
            HdrAct::SortAsc => self.set_sort(ci, Some(false)),
            HdrAct::SortDesc => self.set_sort(ci, Some(true)),
            HdrAct::SortNone => self.set_sort(ci, None),
            HdrAct::Hide => {
                self.hidden[ci] = true;
                self.pinned = self.pinned.min(self.vis_cols().len());
                self.width_epoch += 1;
            }
            HdrAct::PinHere => {
                if let Some(p) = self.vis_cols().iter().position(|c| *c == ci) {
                    self.pinned = p + 1;
                    self.width_epoch += 1;
                }
            }
            HdrAct::Unpin => {
                self.pinned = 0;
                self.width_epoch += 1;
            }
            HdrAct::MoveLeft => self.move_col(ci, -1),
            HdrAct::MoveRight => self.move_col(ci, 1),
            HdrAct::BestFit => self.best_fit(Some(ci)),
            HdrAct::GroupBy => {
                self.add_group(ci);
            }
            HdrAct::Ungroup => {
                self.spec.group.clear();
                self.mark_spec_changed();
            }
            HdrAct::ClearFilter => {
                self.spec.col_filters[ci] = ColFilter::None;
                self.mark_spec_changed();
            }
        }
    }

    // ---------------------------------------------------------------- layout save / load
    pub fn to_layout(&self) -> Layout {
        let name = |i: usize| self.columns[i].name.clone();
        Layout {
            order: self.order.iter().map(|i| name(*i)).collect(),
            hidden: (0..self.columns.len()).filter(|i| self.hidden[*i]).map(name).collect(),
            pinned: self.pinned,
            widths: (0..self.columns.len()).map(|i| (name(i), self.widths[i])).collect(),
            rules: self.rules.clone(),
            query: self.spec.query.clone(),
            search: self.spec.search.clone(),
            tagged_only: self.spec.tagged_only,
            sort: self.spec.sort.iter().map(|(c, d)| (name(*c), *d)).collect(),
            group: None,
            groups: self.spec.group.iter().map(|c| name(*c)).collect(),
            filters: self
                .spec
                .col_filters
                .iter()
                .enumerate()
                .filter(|(_, f)| f.is_active())
                .map(|(i, f)| (name(i), f.clone()))
                .collect(),
        }
    }

    pub fn apply_layout(&mut self, l: Layout) {
        let idx = |n: &str| self.columns.iter().position(|c| c.name == n);
        let mut order: Vec<usize> = l.order.iter().filter_map(|n| idx(n)).collect();
        for i in 0..self.columns.len() {
            if !order.contains(&i) {
                order.push(i);
            }
        }
        let hidden: Vec<usize> = l.hidden.iter().filter_map(|n| idx(n)).collect();
        let widths: Vec<(usize, f32)> = l.widths.iter().filter_map(|(n, w)| idx(n).map(|i| (i, *w))).collect();
        let sort: Vec<(usize, bool)> = l.sort.iter().filter_map(|(n, d)| idx(n).map(|i| (i, *d))).collect();
        let mut group: Vec<usize> = l.groups.iter().filter_map(|n| idx(n)).collect();
        if group.is_empty() {
            group = l.group.as_deref().and_then(|n| idx(n)).into_iter().collect();
        }
        let filters: Vec<(usize, ColFilter)> = l.filters.iter().filter_map(|(n, f)| idx(n).map(|i| (i, f.clone()))).collect();

        self.order = order;
        self.hidden = vec![false; self.columns.len()];
        for i in hidden { self.hidden[i] = true; }
        for (i, w) in widths { self.widths[i] = w; }
        self.pinned = l.pinned.min(self.vis_cols().len());
        self.rules = l.rules;
        self.spec.query = l.query.clone();
        self.query_text = l.query;
        self.spec.search = l.search;
        self.spec.tagged_only = l.tagged_only;
        self.spec.sort = sort;
        self.spec.group = group;
        self.spec.col_filters = vec![ColFilter::None; self.columns.len()];
        for (i, f) in filters { self.spec.col_filters[i] = f; }
        self.width_epoch += 1;
        self.rules_changed();
        self.apply_now();
    }

    // ---------------------------------------------------------------- UI: filter bar
    pub fn query_bar(&mut self, ui: &mut egui::Ui) {
        let mut run = false;
        ui.horizontal(|ui| {
            ui.label("Filter:");
            let w = (ui.available_width() - 330.0).max(200.0);
            let r = ui.add(
                egui::TextEdit::singleline(&mut self.query_text)
                    .hint_text("[Host] = 'DC01' AND Contains([Message], 'login') AND [Bytes] > 5000   (Enter to run)")
                    .font(egui::TextStyle::Monospace)
                    .desired_width(w),
            );
            if r.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter)) {
                run = true;
            }
            if ui.button("Run").clicked() {
                run = true;
            }
            if ui.button("Clear").clicked() {
                self.query_text.clear();
                run = true;
            }
            ui.menu_button("Columns ▾", |ui| {
                egui::ScrollArea::vertical().max_height(360.0).show(ui, |ui| {
                    for c in &self.columns {
                        if ui.button(format!("{}  ({})", c.name, c.dtype)).clicked() {
                            if !self.query_text.is_empty() && !self.query_text.ends_with(' ') {
                                self.query_text.push(' ');
                            }
                            self.query_text.push_str(&format!("[{}] ", c.name));
                            ui.close();
                        }
                    }
                });
            });
            ui.menu_button("History ▾", |ui| {
                if self.query_history.is_empty() {
                    ui.label(RichText::new("empty").weak());
                }
                for h in self.query_history.clone().iter().rev() {
                    if ui.button(h).clicked() {
                        self.query_text = h.clone();
                        ui.close();
                    }
                }
            });
            ui.menu_button("?", |ui| {
                ui.set_max_width(560.0);
                ui.label(RichText::new("Filter expressions are evaluated by DuckDB").strong());
                ui.label("Columns:  [Column Name]   (or \"Column Name\")");
                ui.label("Logic:  AND  OR  NOT  ( )     Compare:  =  ==  <>  !=  >  >=  <  <=");
                ui.label("Sets/ranges:  [Id] IN (4624, 4625)   ·   [Time] BETWEEN '2024-03-01' AND '2024-03-02 12:00'");
                ui.label("Text:  Contains([Msg],'x')  StartsWith()  EndsWith()  (case-insensitive)");
                ui.label("          [Msg] LIKE '%fail%'   [Msg] ILIKE '%FAIL%'   regexp_matches([Msg], '^Err\\d+')");
                ui.label("Empty:  IsNullOrEmpty([Msg])   IsNotNullOrEmpty([Msg])   [Msg] IS NULL");
                ui.label("Types:  TRY_CAST([Bytes] AS BIGINT) > 1000   ·   TRY_CAST([Time] AS TIMESTAMP) >= '2024-03-01'");
                ui.label("Any DuckDB function works: lower() length() strftime() date_trunc() ...");
                ui.label("Sub-queries on the table:  [Host] IN (SELECT Host FROM data GROUP BY 1 HAVING count(*) > 1000)");
                ui.label("The same language is used by Colour Rules.");
                ui.label(RichText::new("Not allowed: ;  comments  file readers  DROP/INSERT/UPDATE/…").weak());
            });
        });
        if run {
            let q = self.query_text.trim().to_string();
            if q != self.spec.query {
                if !q.is_empty() {
                    self.query_history.retain(|h| *h != q);
                    self.query_history.push(q.clone());
                    if self.query_history.len() > 30 {
                        self.query_history.remove(0);
                    }
                }
                self.spec.query = q;
                self.apply_now();
            }
        }
        if let Some(e) = &self.error {
            if e.starts_with("Filter error") || e.starts_with("Colour rule") {
                ui.colored_label(Color32::LIGHT_RED, e);
            }
        }
    }

    // ---------------------------------------------------------------- UI: grid
    pub fn grid(&mut self, ui: &mut egui::Ui) {
        let avail_h = ui.available_height();
        self.page = (((avail_h - HEADER_H - 8.0) / ROW_H).floor().max(1.0)) as usize;

        if ui.rect_contains_pointer(ui.max_rect()) {
            let dy = ui.input(|i| i.smooth_scroll_delta.y);
            if dy != 0.0 {
                self.scroll_by(-(dy as f64) / ROW_H as f64);
            }
        }

        let first = self.top as u64;
        let n_show = (self.visible.saturating_sub(first)).min(self.page as u64) as usize;
        let vis = self.vis_cols();
        let pinned = self.pinned.min(vis.len());
        let (left_cols, right_cols) = vis.split_at(pinned);
        let (left_cols, right_cols) = (left_cols.to_vec(), right_cols.to_vec());

        let mut acts = Acts::default();
        ui.horizontal_top(|ui| {
            ui.spacing_mut().item_spacing.x = 0.0;
            ui.vertical(|ui| {
                self.table(ui, &left_cols, true, first, n_show, &mut acts);
            });
            if pinned > 0 {
                ui.separator();
            }
            egui::ScrollArea::horizontal().auto_shrink([false, false]).show(ui, |ui| {
                ui.vertical(|ui| {
                    self.table(ui, &right_cols, false, first, n_show, &mut acts);
                });
            });
        });

        // group header rows are painted last, as one band across both tables (pinned + scrolling)
        let (left, right) = (ui.max_rect().left(), ui.max_rect().right());
        for (rc, level, text, expanded) in &acts.group_labels {
            let band = egui::Rect::from_x_y_ranges(left..=right, rc.top()..=rc.bottom());
            // outer levels are a little brighter than inner ones
            let t = 4u8.saturating_sub((*level as u8).min(4));
            ui.painter().rect_filled(band, 0.0, Color32::from_rgb(40 + 5 * t, 46 + 6 * t, 62 + 7 * t));
            ui.painter().line_segment([band.left_bottom(), band.right_bottom()], egui::Stroke::new(1.0, Color32::from_rgb(20, 24, 32)));
            let x0 = left + 12.0 + 18.0 * *level as f32;
            let c = band.center().y;
            let col = if *expanded { Color32::from_rgb(190, 215, 255) } else { Color32::from_rgb(225, 225, 225) };
            // chevron: ▾ when open, ▸ when closed (drawn, not a font glyph)
            let pts = if *expanded {
                vec![egui::pos2(x0, c - 2.5), egui::pos2(x0 + 8.0, c - 2.5), egui::pos2(x0 + 4.0, c + 3.5)]
            } else {
                vec![egui::pos2(x0 + 1.0, c - 4.5), egui::pos2(x0 + 1.0, c + 4.5), egui::pos2(x0 + 7.0, c)]
            };
            ui.painter().add(egui::Shape::convex_polygon(pts, col, egui::Stroke::NONE));
            ui.painter().text(egui::pos2(x0 + 16.0, c), egui::Align2::LEFT_CENTER, text, egui::FontId::proportional(13.5), col);
        }
        self.hdr_rects = std::mem::take(&mut acts.hdr_rects);
        if let Some(c) = acts.drag_start.take() {
            self.drag = Some(Drag { col: c, from_group: false });
        }
        self.apply_acts(ui.ctx(), acts);
        self.drag_tick(ui.ctx());
    }

    fn table_salt(&self, gutter: bool) -> u64 {
        let mut h = std::collections::hash_map::DefaultHasher::new();
        (self.id, gutter, &self.order, &self.hidden, self.pinned, self.width_epoch).hash(&mut h);
        h.finish()
    }

    fn table(&mut self, ui: &mut egui::Ui, cols: &[usize], gutter: bool, first: u64, n_show: usize, acts: &mut Acts) {
        let mut tb = TableBuilder::new(ui)
            .id_salt(("tbl", self.table_salt(gutter)))
            .striped(true)
            .vscroll(false)
            .sense(Sense::click());
        if gutter {
            tb = tb.column(Column::exact(28.0)).column(Column::exact(70.0));
        }
        for i in cols {
            tb = tb.column(Column::initial(self.widths[*i]).at_least(40.0).clip(true).resizable(true));
        }
        let sel = self.sel_range();
        let group_cols = self.spec.group.clone();

        tb.header(HEADER_H, |mut h| {
            if gutter {
                h.col(|_| {});
                h.col(|ui| {
                    ui.label(RichText::new("Line").weak());
                });
            }
            for &ci in cols {
                let (hrect, _) = h.col(|ui| {
                    ui.vertical(|ui| {
                        let name = self.columns[ci].name.clone();
                        let mut mark = match self.spec.sort.iter().position(|(c, _)| *c == ci) {
                            Some(p) => format!(
                                " {}{}",
                                if self.spec.sort[p].1 { "▼" } else { "▲" },
                                if self.spec.sort.len() > 1 { (p + 1).to_string() } else { String::new() }
                            ),
                            None => String::new(),
                        };
                        if group_cols.contains(&ci) {
                            mark.push_str(" •");
                        }
                        let r = ui.add(
                            egui::Label::new(RichText::new(format!("{name}{mark}")).strong()).truncate().selectable(false).sense(Sense::click_and_drag()),
                        );
                        if r.drag_started() {
                            acts.drag_start = Some(ci);
                        }
                        if r.clicked() {
                            acts.sort_click = Some((ci, ui.input(|i| i.modifiers.shift)));
                        }
                        r.context_menu(|ui| {
                            let items: [(&str, HdrAct); 12] = [
                                ("Sort ascending", HdrAct::SortAsc),
                                ("Sort descending", HdrAct::SortDesc),
                                ("Clear sort", HdrAct::SortNone),
                                ("Group by this column", HdrAct::GroupBy),
                                ("Ungroup", HdrAct::Ungroup),
                                ("Best fit", HdrAct::BestFit),
                                ("Pin columns up to here", HdrAct::PinHere),
                                ("Unpin all", HdrAct::Unpin),
                                ("Move left", HdrAct::MoveLeft),
                                ("Move right", HdrAct::MoveRight),
                                ("Hide column", HdrAct::Hide),
                                ("Clear this column's filter", HdrAct::ClearFilter),
                            ];
                            for (label, a) in items {
                                if ui.button(label).clicked() {
                                    acts.hdr = Some((ci, a));
                                    ui.close();
                                }
                            }
                        });
                        let _ = r.on_hover_text(format!("{} ({})\nclick: sort · shift+click: multi-sort · drag: reorder / hide / group · right-click: menu", name, self.columns[ci].dtype));
                        ui.horizontal(|ui| {
                            let active = self.spec.col_filters[ci].is_active();
                            let structured = !matches!(self.spec.col_filters[ci], ColFilter::None | ColFilter::Raw(_));
                            let w = (ui.available_width() - 26.0).max(20.0);
                            let box_rect;
                            let mut box_clicked = false;
                            if structured {
                                let summary = self.spec.col_filters[ci].summary();
                                let r = ui.add_sized(
                                    [w, 18.0],
                                    egui::Button::new(RichText::new(summary).color(Color32::LIGHT_BLUE)).truncate(),
                                );
                                box_rect = Some(r.rect);
                                if matches!(self.spec.col_filters[ci], ColFilter::Values(_)) {
                                    box_clicked = r.clicked();
                                    r.on_hover_text("Click to change the selected values · funnel for more filter types");
                                } else {
                                    r.on_hover_text("Use the funnel button to edit or clear this filter");
                                }
                            } else {
                                let mut q = match &self.spec.col_filters[ci] {
                                    ColFilter::Raw(s) => s.clone(),
                                    _ => String::new(),
                                };
                                let te = ui.add(egui::TextEdit::singleline(&mut q).hint_text("click for values / type to filter").desired_width(w));
                                box_rect = Some(te.rect);
                                if te.changed() {
                                    self.spec.col_filters[ci] = q.as_str().into();
                                    acts.filters_changed = true;
                                    if self.quick_open == Some(ci) {
                                        self.send(Cmd::Distinct { tab: self.id, col: ci, contains: q.clone() });
                                    }
                                }
                                box_clicked = te.clicked() || te.gained_focus();
                                if box_clicked && self.quick_open != Some(ci) {
                                    // values not loaded yet -> open on the Filter tab so the filter options are usable at once
                                    self.quick_filter_view = !self.distinct.contains_key(&ci);
                                    let d = Draft::from_filter(&self.spec.col_filters[ci], &self.columns[ci].dtype);
                                    self.drafts.insert(ci, d);
                                    self.send(Cmd::Distinct { tab: self.id, col: ci, contains: q });
                                }
                            }
                            let fb = ui.add(egui::Button::new("▼").selected(active));
                            if fb.clicked() {
                                let d = Draft::from_filter(&self.spec.col_filters[ci], &self.columns[ci].dtype);
                                self.drafts.insert(ci, d);
                                self.send(Cmd::Distinct { tab: self.id, col: ci, contains: String::new() });
                            }
                            egui::Popup::from_toggle_button_response(&fb)
                                .close_behavior(egui::PopupCloseBehavior::CloseOnClickOutside)
                                .show(|ui| {
                                    if let Some(res) = self.filter_editor(ui, ci) {
                                        self.spec.col_filters[ci] = res;
                                        acts.filters_changed = true;
                                        ui.close();
                                    }
                                });
                            // value list that pops up when the quick-filter box is clicked
                            if self.quick_open == Some(ci) {
                                let mut open = true;
                                let anchor = box_rect.unwrap_or(fb.rect);
                                egui::Popup::from_response(&fb)
                                    .id(egui::Id::new(("quick_values", ci)))
                                    .anchor(anchor)
                                    .open_bool(&mut open)
                                    .close_behavior(egui::PopupCloseBehavior::CloseOnClickOutside)
                                    .show(|ui| {
                                        if let Some(res) = self.quick_values(ui, ci) {
                                            self.spec.col_filters[ci] = res;
                                            acts.filters_changed = true;
                                        }
                                    });
                                if !open {
                                    self.quick_open = None;
                                }
                            }
                            if box_clicked {
                                self.quick_open = Some(ci);
                            }
                        });
                    });
                });
                acts.hdr_rects.push((hrect, ci));
            }
        })
        .body(|body| {
            body.rows(ROW_H, n_show, |mut row| {
                let pos = first + row.index() as u64;
                let selected = sel.map_or(false, |(a, b)| pos >= a && pos <= b);
                row.set_selected(selected);
                let data = self.row_at(pos);
                let hdr = data.and_then(|r| r.group.clone());
                let rid = data.map(|r| r.rid);
                let rule = data.map_or(0, |r| r.rule as usize);
                let rule_style = if rule > 0 { self.rules.get(rule - 1).cloned() } else { None };
                let mut rects: Vec<(egui::Rect, Option<usize>)> = Vec::new();

                if gutter {
                    let (rc, _) = row.col(|ui| {
                        if let (Some(rid), None) = (rid, &hdr) {
                            let mut t = self.tagged.contains(&rid);
                            if ui.checkbox(&mut t, "").changed() {
                                acts.toggle_tag = Some((rid, t));
                            }
                        }
                    });
                    rects.push((rc, None));
                    let (rc, _) = row.col(|ui| {
                        // original line number in the file (stays the same when sorted / filtered)
                        match (rid, &hdr) {
                            (Some(r), None) => { ui.label(RichText::new(fmt_n(r as u64 + 1)).weak()); }
                            (None, None) => { ui.label(RichText::new("…").weak()); }
                            _ => {}
                        }
                    });
                    rects.push((rc, None));
                }
                for (k, &ci) in cols.iter().enumerate() {
                    let (rc, _) = row.col(|ui| {
                        if hdr.is_some() {
                            return; // the group band is painted over the whole row afterwards
                        }
                        if self.sel_col == Some(ci) && self.cursor == Some(pos) && self.anchor == Some(pos) {
                            ui.painter().rect_stroke(
                                ui.max_rect().expand2(Vec2::new(3.0, 1.0)),
                                0.0,
                                egui::Stroke::new(1.5, Color32::from_rgb(120, 180, 255)),
                                egui::StrokeKind::Inside,
                            );
                        }
                        let mut text_col: Option<Color32> = None;
                        if let Some(rs) = &rule_style {
                            let r = ui.max_rect();
                            ui.painter().rect_filled(
                                r.expand2(Vec2::new(3.0, 0.0)),
                                0.0,
                                Color32::from_rgb(rs.bg[0], rs.bg[1], rs.bg[2]),
                            );
                            if rs.use_fg {
                                text_col = Some(Color32::from_rgb(rs.fg[0], rs.fg[1], rs.fg[2]));
                            }
                        }
                        match data {
                            Some(r) => {
                                if let Some(s) = &r.cells[ci] {
                                    let mut t = RichText::new(s.as_str());
                                    if let Some(c) = text_col {
                                        t = t.color(c);
                                    }
                                    ui.add(egui::Label::new(t).truncate().selectable(false));
                                }
                            }
                            None => {
                                ui.label(RichText::new("…").weak());
                            }
                        }
                        let _ = k;
                    });
                    rects.push((rc, Some(ci)));
                }
                if gutter && hdr.is_some() {
                    // group header: remember where to paint the band + label (done after both tables are drawn)
                    let rc = row.response().rect;
                    let h = hdr.as_ref().unwrap();
                    acts.group_labels.push((
                        rc,
                        h.level,
                        format!(
                            "{}: {}   ({} rows)",
                            group_cols.get(h.level).map(|c| self.columns[*c].name.clone()).unwrap_or_default(),
                            h.label,
                            fmt_n(h.count)
                        ),
                        h.expanded,
                    ));
                }
                let resp = row.response();
                let pointer = resp.interact_pointer_pos().or_else(|| resp.ctx.pointer_latest_pos());
                let col_at = |p: Option<egui::Pos2>| -> Option<usize> {
                    let p = p?;
                    rects.iter().find(|(r, _)| p.x >= r.left() && p.x <= r.right()).and_then(|(_, c)| *c)
                };
                if resp.clicked() {
                    if let Some(h) = &hdr {
                        acts.toggle_group = Some(h.gpos);
                    } else {
                        let mods = resp.ctx.input(|i| i.modifiers);
                        acts.click = Some((pos, col_at(pointer), mods));
                    }
                }
                if hdr.is_none() {
                    let fallback = cols.first().copied().or(self.vis_cols().first().copied()).unwrap_or(0);
                    let new_t = (pos, col_at(pointer).unwrap_or(fallback));
                    if resp.secondary_clicked() {
                        acts.ctx_set = Some(new_t);
                    }
                    let tgt = if resp.secondary_clicked() { new_t } else { self.ctx_target.unwrap_or(new_t) };
                    resp.context_menu(|ui| self.cell_menu(ui, tgt, acts));
                }
            });
        });
    }

    fn cell_menu(&self, ui: &mut egui::Ui, (pos, col): (u64, usize), acts: &mut Acts) {
        let val = self.row_at(pos).and_then(|r| r.cells.get(col).cloned().flatten());
        let name = self.columns.get(col).map(|c| c.name.clone()).unwrap_or_default();
        let short = |s: &str| if s.chars().count() > 40 { format!("{}…", s.chars().take(40).collect::<String>()) } else { s.to_string() };
        if let Some(v) = &val {
            if ui.button(format!("Copy cell: {}", short(v))).clicked() {
                acts.menu = Some(MenuAct::CopyCell(pos, col));
                ui.close();
            }
        }
        if ui.button("Copy selected rows   (Ctrl+C)").clicked() {
            acts.menu = Some(MenuAct::CopyRows(false));
            ui.close();
        }
        if ui.button("Copy selected rows with headers   (Ctrl+Shift+C)").clicked() {
            acts.menu = Some(MenuAct::CopyRows(true));
            ui.close();
        }
        ui.separator();
        if let Some(v) = &val {
            if ui.button(format!("Show only {name} = '{}'", short(v))).clicked() {
                acts.menu = Some(MenuAct::ShowOnly(col, v.clone()));
                ui.close();
            }
            if ui.button(format!("Hide rows where {name} = '{}'", short(v))).clicked() {
                acts.menu = Some(MenuAct::Exclude(col, v.clone()));
                ui.close();
            }
        }
        if self.spec.col_filters.get(col).map_or(false, |f| f.is_active()) && ui.button(format!("Clear filter on {name}")).clicked() {
            acts.menu = Some(MenuAct::ClearFilter(col));
            ui.close();
        }
        ui.separator();
        if ui.button("Tag selected rows   (Space)").clicked() {
            acts.menu = Some(MenuAct::Tag(true));
            ui.close();
        }
        if ui.button("Untag selected rows").clicked() {
            acts.menu = Some(MenuAct::Tag(false));
            ui.close();
        }
        ui.separator();
        if ui.button(format!("Group by {name}")).clicked() {
            acts.menu = Some(MenuAct::GroupBy(col));
            ui.close();
        }
        if ui.button("Show details pane").clicked() {
            acts.menu = Some(MenuAct::Details);
            ui.close();
        }
    }

    /// Returns true when the details pane should be shown (set by the context menu).
    pub fn take_open_details(&mut self) -> bool {
        std::mem::take(&mut self.want_details)
    }

    fn apply_acts(&mut self, _ctx: &egui::Context, acts: Acts) {
        if let Some((rid, on)) = acts.toggle_tag {
            if on { self.tagged.insert(rid); } else { self.tagged.remove(&rid); }
            self.send(Cmd::Tag { tab: self.id, rid, on });
        }
        if let Some((c, multi)) = acts.sort_click {
            self.toggle_sort(c, multi);
        }
        if acts.filters_changed {
            self.mark_spec_changed();
        }
        if let Some((pos, col, mods)) = acts.click {
            if mods.shift && self.anchor.is_some() {
                self.cursor = Some(pos);
            } else {
                self.anchor = Some(pos);
                self.cursor = Some(pos);
            }
            if col.is_some() {
                self.sel_col = col;
            }
        }
        if let Some(t) = acts.ctx_set {
            self.ctx_target = Some(t);
            self.sel_col = Some(t.1);
            let inside = self.sel_range().map_or(false, |(a, b)| t.0 >= a && t.0 <= b);
            if !inside {
                self.anchor = Some(t.0);
                self.cursor = Some(t.0);
            }
        }
        if let Some(g) = acts.toggle_group {
            self.generation += 1;
            self.view_pending = true;
            self.busy_on();
            self.send(Cmd::ToggleGroup { tab: self.id, generation: self.generation, gpos: g });
        }
        if let Some((ci, a)) = acts.hdr {
            self.do_hdr(ci, a);
        }
        if let Some(m) = acts.menu {
            match m {
                MenuAct::CopyCell(pos, col) => match self.row_at(pos).map(|r| r.rid) {
                    Some(rid) if rid >= 0 => self.send(Cmd::CopyCell { tab: self.id, rid, col }),
                    _ => {}
                },
                MenuAct::CopyRows(h) => self.copy_selection(h),
                MenuAct::ShowOnly(c, v) => {
                    self.spec.col_filters[c] = ColFilter::Values(vec![Some(v)]);
                    self.mark_spec_changed();
                }
                MenuAct::Exclude(c, v) => {
                    self.spec.col_filters[c] = ColFilter::Text { op: TextOp::NotEquals, value: v };
                    self.mark_spec_changed();
                }
                MenuAct::ClearFilter(c) => {
                    self.spec.col_filters[c] = ColFilter::None;
                    self.mark_spec_changed();
                }
                MenuAct::Tag(on) => {
                    if let Some((a, b)) = self.sel_range() {
                        self.tag_selection(a, b, on);
                    }
                }
                MenuAct::GroupBy(c) => self.add_group(c),
                MenuAct::Details => self.want_details = true,
            }
        }
    }

    // ---------------------------------------------------------------- UI: panels
    /// Group panel: drop a column header here to group by it (like Timeline Explorer).
    pub fn group_bar(&mut self, ui: &mut egui::Ui) {
        let dragging_over = self.drag.is_some() && ui.ctx().input(|i| i.pointer.latest_pos()).map_or(false, |p| self.group_rect.contains(p));
        let stroke = if dragging_over {
            egui::Stroke::new(2.0, Color32::from_rgb(255, 200, 60))
        } else {
            egui::Stroke::new(1.0, ui.visuals().widgets.noninteractive.bg_stroke.color)
        };
        let out = egui::Frame::NONE
            .stroke(stroke)
            .inner_margin(egui::Margin::symmetric(6, 3))
            .show(ui, |ui| {
                ui.set_width(ui.available_width());
                ui.horizontal(|ui| {
                    if self.spec.group.is_empty() {
                        ui.label(RichText::new("Drag column headers here to group by them (several columns = nested groups)").weak());
                        return;
                    }
                    let groups = self.spec.group.clone();
                    for (i, g) in groups.iter().enumerate() {
                        if i > 0 {
                            ui.label(RichText::new("▸").weak());
                        }
                        let chip = ui.add(
                            egui::Label::new(RichText::new(format!("{} ×", self.columns[*g].name)).strong().color(Color32::from_rgb(255, 200, 60)))
                                .sense(Sense::click_and_drag()),
                        );
                        chip.clone().on_hover_text("Drag out of this bar to remove this level; click to remove it");
                        if chip.drag_started() {
                            self.drag = Some(Drag { col: *g, from_group: true });
                        }
                        if chip.clicked() {
                            self.spec.group.retain(|c| c != g);
                            self.mark_spec_changed();
                        }
                    }
                    if ui.small_button("Expand all").clicked() {
                        self.generation += 1;
                        self.view_pending = true;
                        self.busy_on();
                        self.send(Cmd::SetAllGroups { tab: self.id, generation: self.generation, expanded: true });
                    }
                    if ui.small_button("Collapse all").clicked() {
                        self.generation += 1;
                        self.view_pending = true;
                        self.busy_on();
                        self.send(Cmd::SetAllGroups { tab: self.id, generation: self.generation, expanded: false });
                    }
                    if ui.small_button("Ungroup").clicked() {
                        self.spec.group.clear();
                        self.mark_spec_changed();
                    }
                });
            });
        self.group_rect = out.response.rect;
    }

    fn classify_drop(&self, p: egui::Pos2) -> DropTarget {
        if self.group_rect.contains(p) {
            return DropTarget::Group;
        }
        if self.hdr_rects.is_empty() {
            return DropTarget::None;
        }
        let top = self.hdr_rects.iter().map(|(r, _)| r.top()).fold(f32::MAX, f32::min);
        let bottom = self.hdr_rects.iter().map(|(r, _)| r.bottom()).fold(f32::MIN, f32::max);
        let left = self.hdr_rects.iter().map(|(r, _)| r.left()).fold(f32::MAX, f32::min);
        let right = self.hdr_rects.iter().map(|(r, _)| r.right()).fold(f32::MIN, f32::max);
        if p.y < top - 4.0 || p.y > bottom + 4.0 {
            return DropTarget::Hide; // dropped outside the header strip
        }
        if let Some((r, c)) = self.hdr_rects.iter().find(|(r, _)| p.x >= r.left() && p.x <= r.right()) {
            return DropTarget::Move { target: *c, after: p.x > r.center().x };
        }
        if p.x > right {
            DropTarget::Edge { end: true }
        } else if p.x < left {
            DropTarget::Edge { end: false }
        } else {
            DropTarget::None
        }
    }

    fn move_to(&mut self, col: usize, target: usize, after: bool) {
        if col == target {
            return;
        }
        let Some(from) = self.order.iter().position(|c| *c == col) else { return };
        self.order.remove(from);
        let Some(t) = self.order.iter().position(|c| *c == target) else {
            self.order.insert(from.min(self.order.len()), col);
            return;
        };
        self.order.insert(if after { t + 1 } else { t }, col);
        self.width_epoch += 1;
    }

    /// Drives an in-progress header drag: ghost + drop indicator while held, action on release.
    fn drag_tick(&mut self, ctx: &egui::Context) {
        let Some(d) = self.drag else { return };
        let (down, released, pos) = ctx.input(|i| (i.pointer.any_down(), i.pointer.any_released(), i.pointer.latest_pos()));
        let target = pos.map_or(DropTarget::None, |p| self.classify_drop(p));
        let hide_like = matches!(target, DropTarget::Hide);
        let name = self.columns[d.col].name.clone();

        if down {
            ctx.set_cursor_icon(egui::CursorIcon::Grabbing);
            ctx.request_repaint();
            let layer = egui::LayerId::new(egui::Order::Tooltip, egui::Id::new("col_drag_ghost"));
            let painter = ctx.layer_painter(layer);
            if let Some(p) = pos {
                let (txt, col, bg) = match (&target, d.from_group) {
                    (DropTarget::Hide, false) => (format!("× hide  {name}"), Color32::WHITE, Color32::from_rgb(150, 50, 50)),
                    (DropTarget::Group, _) => (format!("group by  {name}"), Color32::BLACK, Color32::from_rgb(255, 200, 60)),
                    (_, true) if !matches!(target, DropTarget::Group) => (format!("× ungroup  {name}"), Color32::WHITE, Color32::from_rgb(150, 50, 50)),
                    _ => (name.clone(), Color32::WHITE, Color32::from_rgb(50, 90, 140)),
                };
                let galley = painter.layout_no_wrap(txt, egui::FontId::proportional(13.0), col);
                let rect = egui::Rect::from_min_size(p + Vec2::new(12.0, 8.0), galley.size()).expand2(Vec2::new(8.0, 4.0));
                painter.rect_filled(rect, 4.0, bg);
                painter.galley(rect.min + Vec2::new(8.0, 4.0), galley, col);
            }
            if !d.from_group {
                if let DropTarget::Move { target: t, after } = target {
                    if let Some((r, _)) = self.hdr_rects.iter().find(|(_, c)| *c == t) {
                        let x = if after { r.right() } else { r.left() };
                        ctx.layer_painter(egui::LayerId::new(egui::Order::Foreground, egui::Id::new("col_drop_ind")))
                            .line_segment([egui::pos2(x, r.top()), egui::pos2(x, r.bottom())], egui::Stroke::new(3.0, Color32::from_rgb(255, 200, 60)));
                    }
                }
            }
            let _ = hide_like;
        }

        if released || !down {
            self.drag = None;
            if !released {
                return;
            }
            if d.from_group {
                if !matches!(target, DropTarget::Group) {
                    self.spec.group.retain(|c| *c != d.col);
                    self.mark_spec_changed();
                }
                return;
            }
            match target {
                DropTarget::Group => self.add_group(d.col),
                DropTarget::Hide => {
                    if self.vis_cols().len() > 1 {
                        self.hidden[d.col] = true;
                        self.pinned = self.pinned.min(self.vis_cols().len());
                        self.width_epoch += 1;
                    }
                }
                DropTarget::Move { target, after } => self.move_to(d.col, target, after),
                DropTarget::Edge { end } => {
                    let vis = self.vis_cols();
                    if let Some(t) = if end { vis.last() } else { vis.first() }.copied() {
                        self.move_to(d.col, t, end);
                    }
                }
                DropTarget::None => {}
            }
        }
    }

    pub fn details(&mut self, ui: &mut egui::Ui) {
        ui.heading("Details");
        let Some(pos) = self.cursor else {
            ui.label(RichText::new("Select a row").weak());
            return;
        };
        let Some(row) = self.row_at(pos).cloned() else {
            ui.spinner();
            return;
        };
        if row.group.is_some() {
            ui.label("Group header");
            return;
        }
        ui.label(RichText::new(format!("Row {}", fmt_n(pos + 1))).weak());
        // the grid only holds the first MAX_CELL_CHARS characters of a cell: fetch the whole row for this pane
        let clipped = row.cells.iter().flatten().any(|v| v.chars().nth(crate::engine::MAX_CELL_CHARS - 1).is_some());
        let mut cells = row.cells.clone();
        if clipped {
            match &self.full_row {
                Some((rid, full)) if *rid == row.rid => cells = full.clone(),
                _ => {
                    if self.full_req != Some(row.rid) {
                        self.full_req = Some(row.rid);
                        self.send(Cmd::FullRow { tab: self.id, rid: row.rid });
                    }
                    ui.label(RichText::new("loading the full values …").weak());
                }
            }
        }
        ui.separator();
        egui::ScrollArea::vertical().auto_shrink([false, false]).show(ui, |ui| {
            for &ci in &self.order {
                ui.label(RichText::new(&self.columns[ci].name).strong().color(Color32::LIGHT_BLUE));
                match &cells[ci] {
                    Some(v) => {
                        const SHOW: usize = 100_000; // egui lays out the whole text every frame: cap very large cells
                        match v.char_indices().nth(SHOW) {
                            Some((cut, _)) => {
                                ui.add(egui::Label::new(egui::RichText::new(&v[..cut]).monospace()).wrap().selectable(true));
                                ui.label(RichText::new(format!("… cell is {} characters; showing the first {}", fmt_n(v.chars().count() as u64), fmt_n(SHOW as u64))).weak());
                            }
                            None => {
                                ui.add(egui::Label::new(egui::RichText::new(v).monospace()).wrap().selectable(true));
                            }
                        }
                    }
                    None => {
                        ui.label(RichText::new("(null)").weak());
                    }
                }
                ui.add_space(4.0);
            }
        });
    }

    pub fn rules_window(&mut self, ctx: &egui::Context, open: &mut bool) {
        let mut changed = false;
        egui::Window::new("Colour rules").open(open).default_width(560.0).show(ctx, |ui| {
            ui.label("Rows matching a rule's expression are coloured (first matching rule wins). Same language as the filter bar.");
            let mut del: Option<usize> = None;
            for (i, r) in self.rules.iter_mut().enumerate() {
                ui.horizontal(|ui| {
                    changed |= ui.checkbox(&mut r.enabled, "").changed();
                    changed |= ui.add(egui::TextEdit::singleline(&mut r.name).desired_width(90.0)).changed();
                    changed |= ui.add(egui::TextEdit::singleline(&mut r.expr).font(egui::TextStyle::Monospace).desired_width(280.0)).changed();
                    changed |= ui.color_edit_button_srgb(&mut r.bg).changed();
                    changed |= ui.checkbox(&mut r.use_fg, "text").changed();
                    if r.use_fg {
                        changed |= ui.color_edit_button_srgb(&mut r.fg).changed();
                    }
                    if ui.small_button("✕").clicked() {
                        del = Some(i);
                    }
                });
            }
            if let Some(i) = del {
                self.rules.remove(i);
                changed = true;
            }
            ui.horizontal(|ui| {
                if ui.button("Add rule").clicked() {
                    self.rules.push(Rule::new("rule", "", [90, 60, 20]));
                }
                ui.menu_button("Examples ▾", |ui| {
                    let ex = [
                        ("Failures", "Contains([Message], 'fail')", [110, 35, 35]),
                        ("Tagged-like", "[Bytes] > 90000", [30, 80, 50]),
                        ("Empty message", "IsNullOrEmpty([Message])", [60, 60, 60]),
                    ];
                    for (n, e, c) in ex {
                        if ui.button(format!("{n}:  {e}")).clicked() {
                            self.rules.push(Rule::new(n, e, c));
                            changed = true;
                            ui.close();
                        }
                    }
                });
            });
        });
        if changed {
            self.rules_changed();
        }
    }

    pub fn columns_window(&mut self, ctx: &egui::Context, open: &mut bool) {
        let mut changed = false;
        egui::Window::new("Column chooser").open(open).default_width(340.0).show(ctx, |ui| {
            ui.horizontal(|ui| {
                if ui.button("Show all").clicked() {
                    self.hidden.iter_mut().for_each(|h| *h = false);
                    changed = true;
                }
                if ui.button("Best fit all").clicked() {
                    self.best_fit(None);
                }
                if ui.button("Reset order").clicked() {
                    self.order = (0..self.columns.len()).collect();
                    self.pinned = 0;
                    changed = true;
                }
            });
            ui.label(RichText::new("📌 pins this column and everything left of it").weak());
            ui.separator();
            egui::ScrollArea::vertical().max_height(480.0).show(ui, |ui| {
                let order = self.order.clone();
                let vis = self.vis_cols();
                for ci in order {
                    ui.horizontal(|ui| {
                        let mut shown = !self.hidden[ci];
                        if ui.checkbox(&mut shown, "").changed() {
                            self.hidden[ci] = !shown;
                            changed = true;
                        }
                        if ui.small_button("▲").clicked() {
                            self.move_col(ci, -1);
                        }
                        if ui.small_button("▼").clicked() {
                            self.move_col(ci, 1);
                        }
                        let p = vis.iter().position(|c| *c == ci);
                        let pinned_here = p.map_or(false, |p| p < self.pinned);
                        if p.is_some() && ui.selectable_label(pinned_here, "📌").clicked() {
                            self.pinned = if pinned_here && p == Some(self.pinned - 1) { p.unwrap() } else { p.unwrap() + 1 };
                            changed = true;
                        }
                        ui.label(format!("{}  ({})", self.columns[ci].name, self.columns[ci].dtype));
                    });
                }
            });
        });
        if changed {
            self.pinned = self.pinned.min(self.vis_cols().len());
            self.width_epoch += 1;
        }
    }

    pub fn scrollbar(&mut self, ui: &mut egui::Ui) {
        let rect = ui.available_rect_before_wrap();
        let resp = ui.allocate_rect(rect, Sense::click_and_drag());
        let max = self.visible.saturating_sub(self.page as u64) as f64;
        let painter = ui.painter_at(rect);
        painter.rect_filled(rect, 2.0, ui.visuals().extreme_bg_color);
        if max <= 0.0 {
            return;
        }
        let thumb_h = (rect.height() * (self.page as f32 / self.visible as f32)).clamp(24.0, rect.height());
        let track = rect.height() - thumb_h;
        if let Some(p) = resp.interact_pointer_pos() {
            if resp.dragged() || resp.clicked() {
                let f = ((p.y - rect.top() - thumb_h / 2.0) / track).clamp(0.0, 1.0);
                self.top = (f as f64 * max).round();
            }
        }
        let y = rect.top() + track * (self.top / max) as f32;
        let thumb = egui::Rect::from_min_size(egui::pos2(rect.left() + 2.0, y), Vec2::new(rect.width() - 4.0, thumb_h));
        painter.rect_filled(thumb, 3.0, ui.visuals().widgets.active.bg_fill);
    }

    pub fn status_line(&self, ui: &mut egui::Ui) {
        ui.horizontal(|ui| {
            if self.busy {
                ui.spinner();
                if let Some(t) = self.busy_since {
                    ui.label(format!("{:.0}s", t.elapsed().as_secs_f32()));
                }
            }
            ui.label(&self.status);
            if let Some(e) = &self.error {
                ui.colored_label(Color32::LIGHT_RED, e);
            }
            ui.with_layout(egui::Layout::right_to_left(Align::Center), |ui| {
                if self.visible > 0 {
                    let sel = self.sel_range().map_or(0, |(a, b)| b - a + 1);
                    ui.label(format!(
                        "line {} · selected {} · tagged {}",
                        fmt_n(self.cursor.unwrap_or(self.top as u64) + 1),
                        fmt_n(sel),
                        fmt_n(self.tagged.len() as u64)
                    ));
                }
            });
        });
    }

    pub fn tag_all_visible(&self, on: bool) {
        self.send(Cmd::TagVisible { tab: self.id, spec: self.spec.clone(), on });
    }

    pub fn export(&self, dest: PathBuf, tagged_only: bool) {
        let mut spec = self.spec.clone();
        if tagged_only {
            spec.tagged_only = true;
        }
        self.send(Cmd::Export { tab: self.id, spec, cols: self.vis_cols(), dest });
    }

    pub fn is_loaded(&self) -> bool {
        !self.columns.is_empty()
    }
}

// ---------------------------------------------------------------- filter dropdown (per column)
impl Tab {
    /// Bottom bar of the value pop-ups: drag the grip to make the list wider / taller, or fit to the longest value.
    fn size_grip(&mut self, ui: &mut egui::Ui, longest_chars: usize) {
        ui.horizontal(|ui| {
            if ui.small_button("↔ Fit width").on_hover_text("Widen to the longest value").clicked() {
                self.popup_w = (longest_chars as f32 * 7.2 + 90.0).clamp(280.0, 1400.0);
            }
            if ui.small_button("Reset size").clicked() {
                self.popup_w = 360.0;
                self.popup_h = 300.0;
            }
            ui.with_layout(egui::Layout::right_to_left(Align::Center), |ui| {
                let (rect, resp) = ui.allocate_exact_size(Vec2::new(60.0, 22.0), Sense::drag());
                ui.painter().rect_filled(rect, 3.0, ui.visuals().widgets.inactive.bg_fill);
                ui.painter().text(rect.center(), egui::Align2::CENTER_CENTER, "⤡", egui::FontId::proportional(16.0), ui.visuals().text_color());
                if resp.hovered() || resp.dragged() {
                    ui.ctx().set_cursor_icon(egui::CursorIcon::ResizeNwSe);
                }
                if resp.dragged() {
                    // pointer delta (not drag_delta): the grip moves while the popup grows, so use raw motion
                    let d = ui.ctx().input(|i| i.pointer.delta());
                    self.popup_w = (self.popup_w + d.x).clamp(260.0, 1800.0);
                    self.popup_h = (self.popup_h + d.y).clamp(80.0, 1400.0);
                }
                ui.label(RichText::new("drag to resize").weak());
            });
        });
    }

    /// Pop-up list of the column's distinct values (with counts); ticking values filters immediately.
    fn quick_values(&mut self, ui: &mut egui::Ui, ci: usize) -> Option<ColFilter> {
        ui.set_width(self.popup_w);
        ui.horizontal(|ui| {
            ui.selectable_value(&mut self.quick_filter_view, false, "Values");
            ui.selectable_value(&mut self.quick_filter_view, true, "Filter…");
            if !self.distinct.contains_key(&ci) {
                ui.spinner();
                ui.label(RichText::new("loading values…").weak());
            }
        });
        ui.separator();
        if self.quick_filter_view {
            return self.filter_editor(ui, ci);
        }
        let mut sel: Vec<Option<String>> = match &self.spec.col_filters[ci] {
            ColFilter::Values(v) => v.clone(),
            _ => vec![],
        };
        let mut changed = false;
        ui.horizontal(|ui| {
            ui.label(RichText::new(format!("{} value(s) selected", sel.len())).weak());
            if ui.small_button("Select all shown").clicked() {
                for (v, _) in self.distinct.get(&ci).into_iter().flatten() {
                    if !sel.contains(v) {
                        sel.push(v.clone());
                    }
                }
                changed = true;
            }
            if ui.small_button("Clear").clicked() {
                sel.clear();
                changed = true;
            }
        });
        ui.separator();
        let longest = self.distinct.get(&ci).map_or(0, |v| v.iter().map(|(s, _)| s.as_ref().map_or(6, |s| s.chars().count())).max().unwrap_or(0));
        egui::ScrollArea::both().min_scrolled_height(self.popup_h).max_height(self.popup_h).auto_shrink([false, true]).show(ui, |ui| match self.distinct.get(&ci) {
            None => {
                ui.spinner();
            }
            Some(vals) if vals.is_empty() => {
                ui.label(RichText::new("no matching values").weak());
            }
            Some(vals) => {
                ui.style_mut().wrap_mode = Some(egui::TextWrapMode::Extend);
                for (v, n) in vals {
                    let mut on = sel.contains(v);
                    let label = match v {
                        Some(s) if s.is_empty() => "(empty)".to_string(),
                        Some(s) => s.clone(),
                        None => "(NULL)".to_string(),
                    };
                    if ui.checkbox(&mut on, format!("{label}   ·  {}", fmt_n(*n))).changed() {
                        if on { sel.push(v.clone()); } else { sel.retain(|x| x != v); }
                        changed = true;
                    }
                }
                if vals.len() >= 500 {
                    ui.label(RichText::new("top 500 by count – type to narrow").weak());
                }
            }
        });
        self.size_grip(ui, longest);
        if changed {
            Some(if sel.is_empty() { ColFilter::None } else { ColFilter::Values(sel) })
        } else {
            None
        }
    }

    /// Dropdown editor for one column's filter. Returns Some(new filter) when Apply/Clear is pressed.
    fn filter_editor(&mut self, ui: &mut egui::Ui, ci: usize) -> Option<ColFilter> {
        ui.set_width(self.popup_w.max(380.0));
        let dtype = self.columns[ci].dtype.clone();
        let mut d = self
            .drafts
            .remove(&ci)
            .unwrap_or_else(|| Draft::from_filter(&self.spec.col_filters[ci], &dtype));
        let mut result: Option<ColFilter> = None;
        let mut want_values: Option<String> = None;

        ui.label(RichText::new(format!("{}  ({dtype})", self.columns[ci].name)).strong());
        ui.label("Filter type:");
        ui.horizontal_wrapped(|ui| {
            for m in Mode::ALL {
                ui.selectable_value(&mut d.mode, m, m.label());
            }
        });
        ui.separator();

        let mut valid = true;
        match d.mode {
            Mode::Text => {
                ui.horizontal_wrapped(|ui| {
                    for o in TextOp::ALL {
                        ui.selectable_value(&mut d.text_op, o, o.label());
                    }
                });
                ui.add(egui::TextEdit::singleline(&mut d.a).hint_text("text").desired_width(f32::INFINITY));
            }
            Mode::Number => {
                ui.horizontal_wrapped(|ui| {
                    for o in CmpOp::ALL {
                        ui.selectable_value(&mut d.cmp, o, o.label(false));
                    }
                });
                ui.add(egui::TextEdit::singleline(&mut d.a).hint_text("number").desired_width(f32::INFINITY));
                valid = d.a.trim().parse::<f64>().is_ok();
                if d.cmp == CmpOp::Between {
                    ui.add(egui::TextEdit::singleline(&mut d.b).hint_text("and number").desired_width(f32::INFINITY));
                    valid &= d.b.trim().parse::<f64>().is_ok();
                }
                if !valid {
                    ui.colored_label(Color32::LIGHT_RED, "enter a valid number");
                }
            }
            Mode::DateTime => {
                ui.horizontal_wrapped(|ui| {
                    for o in CmpOp::ALL {
                        ui.selectable_value(&mut d.cmp, o, o.label(true));
                    }
                });
                ui.add(egui::TextEdit::singleline(&mut d.a).hint_text("YYYY-MM-DD HH:MM:SS").desired_width(f32::INFINITY));
                valid = valid_timestamp(&d.a);
                if d.cmp == CmpOp::Between {
                    ui.add(egui::TextEdit::singleline(&mut d.b).hint_text("and YYYY-MM-DD HH:MM:SS").desired_width(f32::INFINITY));
                    valid &= valid_timestamp(&d.b);
                }
                if !valid {
                    ui.colored_label(Color32::LIGHT_RED, "use YYYY-MM-DD or YYYY-MM-DD HH:MM[:SS]");
                }
            }
            Mode::OnDate => {
                ui.add(egui::TextEdit::singleline(&mut d.a).hint_text("YYYY-MM-DD").desired_width(f32::INFINITY));
                valid = valid_timestamp(&d.a);
                if !valid {
                    ui.colored_label(Color32::LIGHT_RED, "use YYYY-MM-DD");
                }
            }
            Mode::Bool => {
                ui.radio_value(&mut d.bool_v, true, "true");
                ui.radio_value(&mut d.bool_v, false, "false");
            }
            Mode::Empty => {
                ui.radio_value(&mut d.empty, true, "is empty");
                ui.radio_value(&mut d.empty, false, "is not empty");
            }
            Mode::Values => {
                let r = ui.add(egui::TextEdit::singleline(&mut d.vsearch).hint_text("search values (Enter)").desired_width(f32::INFINITY));
                if r.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter)) {
                    want_values = Some(d.vsearch.clone());
                }
                ui.horizontal(|ui| {
                    if ui.small_button("Select all shown").clicked() {
                        for (v, _) in self.distinct.get(&ci).into_iter().flatten() {
                            d.selected.insert(v.clone());
                        }
                    }
                    if ui.small_button("Select none").clicked() {
                        d.selected.clear();
                    }
                    ui.label(RichText::new(format!("{} selected", d.selected.len())).weak());
                });
                egui::ScrollArea::both().min_scrolled_height(self.popup_h).max_height(self.popup_h).auto_shrink([false, true]).show(ui, |ui| match self.distinct.get(&ci) {
                    None => {
                        ui.spinner();
                    }
                    Some(vals) => {
                        ui.style_mut().wrap_mode = Some(egui::TextWrapMode::Extend);
                        for (v, n) in vals {
                            let mut on = d.selected.contains(v);
                            let label = match v {
                                Some(s) if s.is_empty() => "(empty)".to_string(),
                                Some(s) => s.clone(),
                                None => "(NULL)".to_string(),
                            };
                            if ui.checkbox(&mut on, format!("{label}   ·  {}", fmt_n(*n))).changed() {
                                if on { d.selected.insert(v.clone()); } else { d.selected.remove(v); }
                            }
                        }
                        if vals.len() >= 500 {
                            ui.label(RichText::new("top 500 by count – type a search to narrow").weak());
                        }
                    }
                });
            }
        }

        let longest = self.distinct.get(&ci).map_or(0, |v| v.iter().map(|(s, _)| s.as_ref().map_or(6, |s| s.chars().count())).max().unwrap_or(0));
        self.size_grip(ui, longest);
        ui.separator();
        ui.horizontal(|ui| {
            if ui.add_enabled(valid, egui::Button::new("Apply")).clicked() {
                result = Some(d.to_filter());
            }
            if ui.button("Clear").clicked() {
                result = Some(ColFilter::None);
            }
            if ui.button("Close").clicked() {
                ui.close();
            }
        });

        if let Some(q) = want_values {
            self.send(Cmd::Distinct { tab: self.id, col: ci, contains: q });
        }
        // keep the draft only while the popup is open (a fresh one is built on the next click)
        self.drafts.insert(ci, d);
        result
    }


}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Mode { Text, Number, DateTime, OnDate, Bool, Values, Empty }
impl Mode {
    const ALL: [Mode; 7] = [Mode::Text, Mode::Number, Mode::DateTime, Mode::OnDate, Mode::Bool, Mode::Values, Mode::Empty];
    fn label(self) -> &'static str {
        match self {
            Mode::Text => "Text", Mode::Number => "Number", Mode::DateTime => "Date / time",
            Mode::OnDate => "On date (whole day)", Mode::Bool => "Boolean", Mode::Values => "Pick values…",
            Mode::Empty => "Empty / not empty",
        }
    }
    fn for_dtype(t: &str) -> Mode {
        let t = t.to_ascii_uppercase();
        if t.starts_with("TIMESTAMP") || t == "DATE" { Mode::DateTime }
        else if t == "BOOLEAN" { Mode::Bool }
        else if matches!(t.as_str(), "BIGINT" | "INTEGER" | "SMALLINT" | "TINYINT" | "HUGEINT" | "UBIGINT" | "UINTEGER"
            | "USMALLINT" | "UTINYINT" | "DOUBLE" | "FLOAT" | "REAL") || t.starts_with("DECIMAL") { Mode::Number }
        else { Mode::Text }
    }
}

/// Editable state of one column's filter dropdown.
#[derive(Clone)]
pub struct Draft {
    mode: Mode,
    text_op: TextOp,
    cmp: CmpOp,
    a: String,
    b: String,
    bool_v: bool,
    empty: bool,
    selected: HashSet<Option<String>>,
    vsearch: String,
}

impl Draft {
    fn from_filter(f: &ColFilter, dtype: &str) -> Draft {
        let mut d = Draft {
            mode: Mode::for_dtype(dtype),
            text_op: TextOp::Contains,
            cmp: CmpOp::Ge,
            a: String::new(),
            b: String::new(),
            bool_v: true,
            empty: true,
            selected: HashSet::new(),
            vsearch: String::new(),
        };
        match f {
            ColFilter::Text { op, value } => { d.mode = Mode::Text; d.text_op = *op; d.a = value.clone(); }
            ColFilter::Num { op, a, b } => { d.mode = Mode::Number; d.cmp = *op; d.a = a.clone(); d.b = b.clone(); }
            ColFilter::Time { op, a, b } => { d.mode = Mode::DateTime; d.cmp = *op; d.a = a.clone(); d.b = b.clone(); }
            ColFilter::OnDate(x) => { d.mode = Mode::OnDate; d.a = x.clone(); }
            ColFilter::Bool(b) => { d.mode = Mode::Bool; d.bool_v = *b; }
            ColFilter::Empty(e) => { d.mode = Mode::Empty; d.empty = *e; }
            ColFilter::Values(v) => { d.mode = Mode::Values; d.selected = v.iter().cloned().collect(); }
            ColFilter::Raw(_) | ColFilter::None => {
                if d.mode == Mode::Number { d.cmp = CmpOp::Eq; }
            }
        }
        d
    }

    fn to_filter(&self) -> ColFilter {
        match self.mode {
            Mode::Text => ColFilter::Text { op: self.text_op, value: self.a.clone() },
            Mode::Number => ColFilter::Num { op: self.cmp, a: self.a.clone(), b: self.b.clone() },
            Mode::DateTime => ColFilter::Time { op: self.cmp, a: self.a.clone(), b: self.b.clone() },
            Mode::OnDate => ColFilter::OnDate(self.a.clone()),
            Mode::Bool => ColFilter::Bool(self.bool_v),
            Mode::Empty => ColFilter::Empty(self.empty),
            Mode::Values => {
                let mut v: Vec<_> = self.selected.iter().cloned().collect();
                v.sort();
                ColFilter::Values(v)
            }
        }
    }
}


pub fn fmt_n(n: u64) -> String {
    let s = n.to_string();
    let mut out = String::new();
    for (i, ch) in s.chars().enumerate() {
        if i > 0 && (s.len() - i) % 3 == 0 {
            out.push(',');
        }
        out.push(ch);
    }
    out
}
