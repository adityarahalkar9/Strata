//! Top-level `eframe::App` shell for Strata Console.

use std::time::{Duration, Instant};

use egui::{RichText, Ui};

use crate::state::{ConnectionStatus, ConsoleState, NavSection};
use crate::theme::{self, ACCENT_TEAL, STATUS_OK, STATUS_WARN, TEXT_MUTED, ThemeMode};
use crate::views;
use crate::worker::{ConsoleWorker, WorkerCommand};

const AUTO_POLL_INTERVAL: Duration = Duration::from_secs(2);

/// Native GPU-accelerated Strata Console application.
pub struct StrataConsoleApp {
    state: ConsoleState,
    worker: ConsoleWorker,
    last_poll: Instant,
}

impl StrataConsoleApp {
    /// Creates a new console instance and spawns its non-blocking Tokio worker thread.
    #[must_use]
    pub fn new(cc: &eframe::CreationContext<'_>) -> Self {
        let state = ConsoleState::default();
        cc.egui_ctx.set_visuals(theme::build_visuals(state.theme));
        let worker = ConsoleWorker::spawn(cc.egui_ctx.clone());
        Self {
            state,
            worker,
            last_poll: Instant::now(),
        }
    }

    fn drain_worker_events(&mut self) {
        for evt in self.worker.drain_events() {
            self.state.apply_event(evt);
        }
    }

    fn maybe_auto_poll(&mut self, ui: &Ui) {
        if self.state.auto_poll
            && matches!(self.state.connection, ConnectionStatus::Connected { .. })
        {
            if self.last_poll.elapsed() >= AUTO_POLL_INTERVAL {
                self.last_poll = Instant::now();
                let _ = self.worker.send(WorkerCommand::RefreshCluster);
            }
            ui.ctx().request_repaint_after(Duration::from_millis(500));
        }
    }

    fn render_top_bar(&mut self, ui: &mut Ui) {
        ui.horizontal_centered(|ui| {
            ui.label(
                RichText::new("STRATA CONSOLE")
                    .strong()
                    .size(16.0)
                    .color(ACCENT_TEAL),
            );
            ui.separator();
            ui.label("Broker:");
            ui.text_edit_singleline(&mut self.state.broker_addr_input);

            match self.state.connection {
                ConnectionStatus::Disconnected => {
                    if ui.button("Connect").clicked() {
                        let _ = self.worker.send(WorkerCommand::Connect {
                            addr: self.state.broker_addr_input.trim().to_owned(),
                        });
                    }
                }
                ConnectionStatus::Connected { .. } => {
                    if ui.button("Refresh").clicked() {
                        let _ = self.worker.send(WorkerCommand::RefreshCluster);
                    }
                    if ui.button("Disconnect").clicked() {
                        let _ = self.worker.send(WorkerCommand::Disconnect);
                    }
                }
            }

            ui.checkbox(&mut self.state.auto_poll, "Auto-poll");
            ui.separator();
            let theme_label = match self.state.theme {
                ThemeMode::Dark => "Light Theme",
                ThemeMode::Light => "Dark Theme",
            };
            if ui.button(theme_label).clicked() {
                self.state.theme = match self.state.theme {
                    ThemeMode::Dark => ThemeMode::Light,
                    ThemeMode::Light => ThemeMode::Dark,
                };
                ui.ctx().set_visuals(theme::build_visuals(self.state.theme));
            }
        });
    }

    fn render_sidebar(&mut self, ui: &mut Ui) {
        ui.add_space(6.0);
        ui.label(RichText::new("NAVIGATION").small().color(TEXT_MUTED));
        ui.add_space(4.0);
        for section in NavSection::ALL {
            let selected = self.state.active_section == section;
            if ui.selectable_label(selected, section.label()).clicked() {
                self.state.active_section = section;
            }
        }
    }

    fn render_status_bar(&self, ui: &mut Ui) {
        ui.horizontal_centered(|ui| {
            let (badge, color) = match self.state.connection {
                ConnectionStatus::Connected { .. } => ("CONNECTED", STATUS_OK),
                ConnectionStatus::Disconnected => ("OFFLINE", STATUS_WARN),
            };
            ui.label(RichText::new(badge).small().strong().color(color));
            ui.separator();
            ui.label(
                RichText::new(&self.state.status_line)
                    .small()
                    .color(TEXT_MUTED),
            );
        });
    }
}

impl eframe::App for StrataConsoleApp {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        self.drain_worker_events();
        self.maybe_auto_poll(ui);

        egui::Panel::top("strata_top_bar")
            .exact_size(44.0)
            .show(ui, |ui| self.render_top_bar(ui));

        egui::Panel::bottom("strata_status_bar")
            .exact_size(28.0)
            .show(ui, |ui| self.render_status_bar(ui));

        egui::Panel::left("strata_nav")
            .default_size(190.0)
            .resizable(true)
            .show(ui, |ui| self.render_sidebar(ui));

        egui::CentralPanel::default().show(ui, |ui| {
            egui::ScrollArea::vertical().show(ui, |ui| match self.state.active_section {
                NavSection::Overview => views::render_overview(ui, &self.state),
                NavSection::Topology => views::render_topology(ui, &self.state),
                NavSection::Topics => views::render_topics(ui, &mut self.state, &self.worker),
                NavSection::Storage => views::render_storage(ui, &mut self.state, &self.worker),
                NavSection::Diagnostics => {
                    views::render_diagnostics(ui, &mut self.state, &self.worker);
                }
            });
        });
    }
}
