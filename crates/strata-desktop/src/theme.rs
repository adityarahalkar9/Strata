//! Precision dark and light visual themes and reusable card primitives for Strata Console.

use egui::{Color32, Frame, Margin, RichText, Stroke, Ui, Visuals};

/// Primary dark canvas background (`#0E1116`).
pub const DARK_CANVAS: Color32 = Color32::from_rgb(14, 17, 22);
/// Elevated dark panel surface (`#151A22`).
pub const DARK_PANEL: Color32 = Color32::from_rgb(21, 26, 34);
/// Card container surface (`#1C232E`).
pub const DARK_CARD: Color32 = Color32::from_rgb(28, 35, 46);
/// Subtle dark border stroke (`#2B3545`).
pub const DARK_BORDER: Color32 = Color32::from_rgb(43, 53, 69);

/// Primary teal accent (`#2DD4BF`).
pub const ACCENT_TEAL: Color32 = Color32::from_rgb(45, 212, 191);
/// Healthy / nominal status color (`#34D399`).
pub const STATUS_OK: Color32 = Color32::from_rgb(52, 211, 153);
/// Warning / degraded status color (`#FBBF24`).
pub const STATUS_WARN: Color32 = Color32::from_rgb(251, 191, 36);
/// Critical / error status color (`#F87171`).
pub const STATUS_ERR: Color32 = Color32::from_rgb(248, 113, 113);
/// Muted secondary label color (`#94A3B8`).
pub const TEXT_MUTED: Color32 = Color32::from_rgb(148, 163, 184);

/// Console color scheme mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThemeMode {
    /// Graphite and charcoal dark theme with teal accents (default).
    Dark,
    /// High-contrast light operational theme.
    Light,
}

/// Builds the [`egui::Visuals`] matching the selected [`ThemeMode`].
#[must_use]
pub fn build_visuals(mode: ThemeMode) -> Visuals {
    match mode {
        ThemeMode::Dark => {
            let mut v = Visuals::dark();
            v.panel_fill = DARK_PANEL;
            v.window_fill = DARK_CARD;
            v.extreme_bg_color = DARK_CANVAS;
            v.faint_bg_color = DARK_CARD;
            v.selection.bg_fill = Color32::from_rgb(20, 78, 74);
            v.selection.stroke = Stroke::new(1.0, ACCENT_TEAL);
            v.widgets.noninteractive.bg_stroke = Stroke::new(1.0, DARK_BORDER);
            v.widgets.inactive.bg_fill = DARK_CARD;
            v.widgets.inactive.bg_stroke = Stroke::new(1.0, DARK_BORDER);
            v.widgets.hovered.bg_fill = Color32::from_rgb(35, 45, 59);
            v.widgets.hovered.bg_stroke = Stroke::new(1.0, ACCENT_TEAL);
            v
        }
        ThemeMode::Light => {
            let mut v = Visuals::light();
            v.selection.stroke = Stroke::new(1.0, Color32::from_rgb(13, 148, 136));
            v
        }
    }
}

/// Renders an elevated card container with consistent border and inner spacing.
pub fn card_frame(ui: &Ui, mode: ThemeMode) -> Frame {
    let base = Frame::group(ui.style());
    match mode {
        ThemeMode::Dark => base
            .fill(DARK_CARD)
            .stroke(Stroke::new(1.0, DARK_BORDER))
            .inner_margin(Margin::same(12)),
        ThemeMode::Light => base.inner_margin(Margin::same(12)),
    }
}

/// Renders a compact KPI metric card with title, primary value, and accent color.
pub fn kpi_card(ui: &mut Ui, mode: ThemeMode, label: &str, value: &str, accent: Color32) {
    card_frame(ui, mode).show(ui, |ui| {
        ui.vertical(|ui| {
            ui.set_min_width(160.0);
            ui.label(RichText::new(label).small().color(TEXT_MUTED));
            ui.add_space(4.0);
            ui.label(RichText::new(value).strong().size(20.0).color(accent));
        });
    });
}
