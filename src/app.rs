//! Application shell: menu, tabs (one per open file), panels and dialogs.

use crate::tab::{fmt_n, Layout, Tab};
use crate::worker::{self, Cmd, Evt, Handle, TabId};
use egui::{Color32, RichText};
use std::path::PathBuf;
use std::time::Duration;

const SEARCH_ID: &str = "global_search";

pub struct App {
    worker: Handle,
    tabs: Vec<Tab>,
    active: usize,
    next_id: TabId,
    show_details: bool,
    show_rules: bool,
    show_cols: bool,
    goto: Option<String>,
    info: Option<String>,
}

impl App {
    pub fn new(cc: &eframe::CreationContext<'_>, initial: Vec<PathBuf>) -> Self {
        cc.egui_ctx.set_visuals(egui::Visuals::dark());
        let ctx = cc.egui_ctx.clone();
        let worker = worker::spawn(Default::default(), move || ctx.request_repaint());
        let mut app = App {
            worker,
            tabs: vec![],
            active: 0,
            next_id: 1,
            show_details: false,
            show_rules: false,
            show_cols: false,
            goto: None,
            info: None,
        };
        for p in initial {
            app.open(p);
        }
        app
    }

    fn open(&mut self, p: PathBuf) {
        let tab = Tab::new(self.next_id, self.worker.tx.clone(), p);
        self.next_id += 1;
        tab.open_cmd();
        self.tabs.push(tab);
        self.active = self.tabs.len() - 1;
    }

    fn close_tab(&mut self, i: usize) {
        let t = self.tabs.remove(i);
        t.close();
        if self.active >= self.tabs.len() {
            self.active = self.tabs.len().saturating_sub(1);
        }
    }

    fn drain_events(&mut self, ctx: &egui::Context) {
        while let Ok(ev) = self.worker.rx.try_recv() {
            match ev {
                Evt::Clipboard(t) => {
                    self.info = Some(format!("Copied {} characters", fmt_n(t.chars().count() as u64)));
                    ctx.copy_text(t);
                }
                Evt::Info(s) => self.info = Some(s),
                Evt::Error { tab: None, text } => self.info = Some(text),
                other => {
                    let id = match &other {
                        Evt::Phase { tab, .. }
                        | Evt::Opened { tab, .. }
                        | Evt::ViewReady { tab, .. }
                        | Evt::Rows { tab, .. }
                        | Evt::TagsChanged { tab, .. }
                        | Evt::Distinct { tab, .. }
                        | Evt::FullRow { tab, .. }
                        | Evt::Error { tab: Some(tab), .. } => *tab,
                        _ => continue,
                    };
                    if let Some(t) = self.tabs.iter_mut().find(|t| t.id == id) {
                        t.on_event(other);
                    }
                }
            }
        }
    }

    fn pick_and_open(&mut self) {
        if let Some(files) = rfd::FileDialog::new()
            .add_filter("Timeline data", &["csv", "tsv", "txt", "log", "json", "jsonl", "ndjson", "parquet"])
            .pick_files()
        {
            for f in files {
                self.open(f);
            }
        }
    }

    fn menu(&mut self, ui: &mut egui::Ui) {
        let has = self.tabs.get(self.active).map_or(false, |t| t.is_loaded());
        egui::MenuBar::new().ui(ui, |ui| {
            ui.menu_button("File", |ui| {
                if ui.button("Open…   (Ctrl+O)").clicked() {
                    ui.close();
                    self.pick_and_open();
                }
                ui.separator();
                if ui.add_enabled(has, egui::Button::new("Export current view…  (CSV / TSV / Parquet / JSON)")).clicked() {
                    ui.close();
                    if let Some(d) = rfd::FileDialog::new()
                        .add_filter("CSV", &["csv"]).add_filter("TSV", &["tsv"])
                        .add_filter("Parquet", &["parquet"]).add_filter("JSON", &["json"])
                        .set_file_name("export.csv").save_file()
                    {
                        self.tabs[self.active].busy = true;
                        self.tabs[self.active].export(d, false);
                    }
                }
                if ui.add_enabled(has, egui::Button::new("Export tagged rows (within current filter)…")).clicked() {
                    ui.close();
                    if let Some(d) = rfd::FileDialog::new().set_file_name("tagged.csv").save_file() {
                        self.tabs[self.active].busy = true;
                        self.tabs[self.active].export(d, true);
                    }
                }
                ui.separator();
                if ui.add_enabled(has, egui::Button::new("Save layout…")).clicked() {
                    ui.close();
                    if let Some(d) = rfd::FileDialog::new().add_filter("Layout", &["json"]).set_file_name("layout.json").save_file() {
                        match serde_json::to_string_pretty(&self.tabs[self.active].to_layout()) {
                            Ok(s) => self.info = Some(match std::fs::write(&d, s) {
                                Ok(()) => format!("Layout saved to {}", d.display()),
                                Err(e) => format!("Save failed: {e}"),
                            }),
                            Err(e) => self.info = Some(format!("Save failed: {e}")),
                        }
                    }
                }
                if ui.add_enabled(has, egui::Button::new("Load layout…")).clicked() {
                    ui.close();
                    if let Some(f) = rfd::FileDialog::new().add_filter("Layout", &["json"]).pick_file() {
                        match std::fs::read_to_string(&f).map_err(|e| e.to_string()).and_then(|s| serde_json::from_str::<Layout>(&s).map_err(|e| e.to_string())) {
                            Ok(l) => {
                                self.tabs[self.active].apply_layout(l);
                                self.info = Some("Layout applied".into());
                            }
                            Err(e) => self.info = Some(format!("Load failed: {e}")),
                        }
                    }
                }
            });
            ui.menu_button("View", |ui| {
                ui.checkbox(&mut self.show_details, "Details pane");
                if ui.button("Colour rules…").clicked() { self.show_rules = true; ui.close(); }
                if ui.button("Column chooser…").clicked() { self.show_cols = true; ui.close(); }
                if ui.button("Go to row…   (Ctrl+G)").clicked() { self.goto = Some(String::new()); ui.close(); }
                if ui.add_enabled(has, egui::Button::new("Best fit all columns")).clicked() {
                    self.tabs[self.active].best_fit(None);
                    ui.close();
                }
            });
            ui.menu_button("Tags", |ui| {
                if ui.add_enabled(has, egui::Button::new("Tag all rows in current filter")).clicked() {
                    ui.close();
                    self.tabs[self.active].tag_all_visible(true);
                }
                if ui.add_enabled(has, egui::Button::new("Untag all rows in current filter")).clicked() {
                    ui.close();
                    self.tabs[self.active].tag_all_visible(false);
                }
            });
            if let Some(t) = self.tabs.get_mut(self.active).filter(|t| t.is_loaded()) {
                ui.separator();
                ui.label("Search:");
                let r = ui.add(
                    egui::TextEdit::singleline(&mut t.spec.search)
                        .id(egui::Id::new(SEARCH_ID))
                        .hint_text("all columns…  (Ctrl+F)")
                        .desired_width(240.0),
                );
                if r.changed() {
                    t.mark_spec_changed();
                }
                if ui.checkbox(&mut t.spec.tagged_only, "Tagged only").changed() {
                    t.mark_spec_changed();
                }
                if ui.button("Clear filters").clicked() {
                    t.clear_all_filters();
                }
            }
        });
    }

    fn tab_bar(&mut self, ui: &mut egui::Ui) {
        let mut close: Option<usize> = None;
        ui.horizontal_wrapped(|ui| {
            for (i, t) in self.tabs.iter().enumerate() {
                let label = if t.loading { format!("⏳ {}", t.title) } else { t.title.clone() };
                if ui.selectable_label(self.active == i, label).on_hover_text(t.path.as_ref().map(|p| p.display().to_string()).unwrap_or_default()).clicked() {
                    self.active = i;
                }
                if ui.small_button("✕").clicked() {
                    close = Some(i);
                }
                ui.add_space(6.0);
            }
            if ui.button("＋").on_hover_text("Open file(s)").clicked() {
                self.pick_and_open();
            }
        });
        if let Some(i) = close {
            self.close_tab(i);
        }
    }
}

impl eframe::App for App {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        let ctx = ui.ctx().clone();
        let ctx = &ctx;
        self.drain_events(ctx);

        let dropped: Vec<PathBuf> = ctx.input(|i| i.raw.dropped_files.iter().map(|f| f.path().to_path_buf()).collect());
        for p in dropped {
            self.open(p);
        }

        // global shortcuts
        if ctx.input_mut(|i| i.consume_key(egui::Modifiers::COMMAND, egui::Key::O)) {
            self.pick_and_open();
        }
        if ctx.input_mut(|i| i.consume_key(egui::Modifiers::COMMAND, egui::Key::G)) {
            self.goto = Some(String::new());
        }
        if ctx.input_mut(|i| i.consume_key(egui::Modifiers::COMMAND, egui::Key::F)) {
            ctx.memory_mut(|m| m.request_focus(egui::Id::new(SEARCH_ID)));
        }

        egui::Panel::top("top").show(ui, |ui| {
            self.menu(ui);
            if !self.tabs.is_empty() {
                self.tab_bar(ui);
            }
            if let Some(t) = self.tabs.get_mut(self.active).filter(|t| t.is_loaded()) {
                t.query_bar(ui);
                t.group_bar(ui);
            }
        });
        egui::Panel::bottom("status").show(ui, |ui| {
            if let Some(t) = self.tabs.get(self.active) {
                t.status_line(ui);
            } else {
                ui.label("Open a CSV / TSV / JSON / Parquet file (File ▸ Open, Ctrl+O, or drag & drop)");
            }
            if let Some(i) = &self.info {
                ui.label(RichText::new(i).color(Color32::LIGHT_GREEN));
            }
        });

        let loaded = self.tabs.get(self.active).map_or(false, |t| t.is_loaded());
        if loaded {
            if self.tabs[self.active].take_open_details() {
                self.show_details = true;
            }
            if self.show_details {
                egui::Panel::right("details").default_size(360.0).show(ui, |ui| {
                    self.tabs[self.active].details(ui);
                });
            }
            egui::Panel::right("sb").exact_size(14.0).resizable(false).frame(egui::Frame::NONE).show(ui, |ui| {
                self.tabs[self.active].scrollbar(ui);
            });
        }
        egui::CentralPanel::default_margins().show(ui, |ui| match self.tabs.get_mut(self.active) {
            Some(t) if t.is_loaded() => t.grid(ui),
            Some(t) => {
                ui.centered_and_justified(|ui| {
                    if let Some(e) = &t.error {
                        ui.colored_label(Color32::LIGHT_RED, e);
                    } else {
                        ui.heading(format!("{}   {}", t.title, t.status));
                    }
                });
            }
            None => {
                ui.centered_and_justified(|ui| {
                    ui.heading("Drop a CSV / TSV / JSON / Parquet file here");
                });
            }
        });

        // windows
        if loaded {
            let t = &mut self.tabs[self.active];
            t.rules_window(ctx, &mut self.show_rules);
            t.columns_window(ctx, &mut self.show_cols);
        }
        let mut goto_to: Option<u64> = None;
        let mut close_goto = false;
        if let Some(text) = &mut self.goto {
            egui::Window::new("Go to row").collapsible(false).resizable(false).show(ctx, |ui| {
                let r = ui.add(egui::TextEdit::singleline(text).hint_text("row number"));
                r.request_focus();
                if ui.input(|i| i.key_pressed(egui::Key::Enter)) {
                    goto_to = text.replace([',', ' '], "").parse().ok();
                    close_goto = true;
                }
                if ui.input(|i| i.key_pressed(egui::Key::Escape)) {
                    close_goto = true;
                }
            });
        }
        if close_goto {
            self.goto = None;
        }
        if let (Some(n), true) = (goto_to, loaded) {
            self.tabs[self.active].goto_row(n);
        }

        if let Some(t) = self.tabs.get_mut(self.active) {
            t.handle_keys(ctx);
            t.apply_view_if_due(ctx);
            t.ensure_window();
            if t.busy {
                ctx.request_repaint_after(Duration::from_millis(250));
            }
        }
        if self.tabs.iter().any(|t| t.loading) {
            ctx.request_repaint_after(Duration::from_millis(250));
        }
    }
}

impl Drop for App {
    fn drop(&mut self) {
        let _ = self.worker.tx.send(Cmd::Shutdown);
    }
}
