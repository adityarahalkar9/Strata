//! Native GPU-accelerated Strata operational console built with `egui`, `eframe`, and `wgpu`.

pub mod app;
pub mod state;
pub mod theme;
pub mod views;
pub mod worker;

pub use app::StrataConsoleApp;

/// Launches the native Strata Console desktop window.
pub fn run_console() -> eframe::Result {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_title("Strata Console")
            .with_inner_size(egui::vec2(1280.0, 820.0))
            .with_min_inner_size(egui::vec2(900.0, 600.0)),
        ..eframe::NativeOptions::default()
    };

    eframe::run_native(
        "Strata Console",
        options,
        Box::new(|cc| Ok(Box::new(StrataConsoleApp::new(cc)))),
    )
}
