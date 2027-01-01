use timeline_explorer_rs::app::App;

fn main() -> eframe::Result {
    let initial: Vec<std::path::PathBuf> = std::env::args().skip(1).map(std::path::PathBuf::from).collect();
    let opts = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([1500.0, 850.0])
            .with_drag_and_drop(true),
        ..Default::default()
    };
    eframe::run_native(
        "Timeline Explorer (Rust + DuckDB)",
        opts,
        Box::new(move |cc| Ok(Box::new(App::new(cc, initial.clone())))),
    )
}
