//! Operational view renderers for Strata Console.

use std::path::PathBuf;

use egui::{DragValue, Grid, Pos2, RichText, ScrollArea, Sense, Stroke, Ui, Vec2};
use egui_plot::{Legend, Line, Plot, PlotPoints};
use strata_storage::{IndexHealth, SegmentHealth};

use crate::state::{ConnectionStatus, ConsoleState};
use crate::theme::{
    self, ACCENT_TEAL, DARK_BORDER, DARK_CARD, STATUS_ERR, STATUS_OK, STATUS_WARN, TEXT_MUTED,
};
use crate::worker::{ConsoleWorker, WorkerCommand};

/// Renders the Overview tab with KPI cards, RTT telemetry plot, and explanation feed.
pub fn render_overview(ui: &mut Ui, state: &ConsoleState) {
    ui.heading("Cluster Overview");
    ui.add_space(8.0);

    let (cluster_label, broker_label, conn_accent) = match &state.connection {
        ConnectionStatus::Connected {
            cluster_id,
            broker_id,
            ..
        } => (
            short_id(cluster_id),
            format!("Broker #{broker_id}"),
            STATUS_OK,
        ),
        ConnectionStatus::Disconnected => ("Offline".to_owned(), "—".to_owned(), STATUS_WARN),
    };

    let topic_count = state
        .metadata
        .as_ref()
        .map_or(0, |m| m.topics.len())
        .to_string();
    let last_rtt = state
        .telemetry
        .back()
        .map_or_else(|| "—".to_owned(), |s| format!("{:.2} ms", s.rtt_ms));

    ui.horizontal_wrapped(|ui| {
        theme::kpi_card(ui, state.theme, "CLUSTER", &cluster_label, conn_accent);
        theme::kpi_card(
            ui,
            state.theme,
            "CONNECTED NODE",
            &broker_label,
            ACCENT_TEAL,
        );
        theme::kpi_card(ui, state.theme, "TOPICS", &topic_count, ACCENT_TEAL);
        theme::kpi_card(ui, state.theme, "HEARTBEAT RTT", &last_rtt, STATUS_OK);
    });

    ui.add_space(12.0);
    theme::card_frame(ui, state.theme).show(ui, |ui| {
        ui.label(RichText::new("Broker Heartbeat Latency (ms)").strong());
        ui.add_space(4.0);
        let points: PlotPoints<'_> = state
            .telemetry
            .iter()
            .map(|s| [f64::from(s.seq), s.rtt_ms])
            .collect();
        let line = Line::new("RTT (ms)", points).color(ACCENT_TEAL).width(2.0);
        Plot::new("strata_rtt_plot")
            .height(210.0)
            .legend(Legend::default())
            .show(ui, |plot_ui| {
                plot_ui.line(line);
            });
    });

    ui.add_space(12.0);
    render_explanations_panel(ui, state);
}

fn render_explanations_panel(ui: &mut Ui, state: &ConsoleState) {
    theme::card_frame(ui, state.theme).show(ui, |ui| {
        ui.label(RichText::new("Operational Explanations").strong());
        ui.add_space(4.0);
        if state.explanations.is_empty() {
            ui.label(
                RichText::new("No warnings or broker operational explanations recorded yet.")
                    .color(TEXT_MUTED),
            );
            return;
        }
        ScrollArea::vertical().max_height(220.0).show(ui, |ui| {
            for exp in state.explanations.iter().rev() {
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new(format!("[{:?}]", exp.reason))
                            .strong()
                            .color(STATUS_WARN),
                    );
                    ui.label(&exp.summary);
                });
                if !exp.factors.is_empty() {
                    ui.label(
                        RichText::new(exp.factors.join(" | "))
                            .small()
                            .color(TEXT_MUTED),
                    );
                }
                ui.separator();
            }
        });
    });
}

/// Renders the visual broker & topic partition topology canvas.
pub fn render_topology(ui: &mut Ui, state: &ConsoleState) {
    ui.heading("Cluster Topology");
    ui.add_space(8.0);

    theme::card_frame(ui, state.theme).show(ui, |ui| {
        let desired = Vec2::new(ui.available_width().max(320.0), 260.0);
        let (rect, _response) = ui.allocate_exact_size(desired, Sense::hover());
        let painter = ui.painter_at(rect);

        let center = rect.center();
        let broker_color = match state.connection {
            ConnectionStatus::Connected { .. } => STATUS_OK,
            ConnectionStatus::Disconnected => STATUS_WARN,
        };

        painter.circle_filled(center, 34.0, DARK_CARD);
        painter.circle_stroke(center, 34.0, Stroke::new(2.5, broker_color));
        let broker_text = match &state.connection {
            ConnectionStatus::Connected { broker_id, .. } => format!("B{broker_id}"),
            ConnectionStatus::Disconnected => "OFF".to_owned(),
        };
        painter.text(
            center,
            egui::Align2::CENTER_CENTER,
            broker_text,
            egui::FontId::proportional(15.0),
            broker_color,
        );

        if let Some(meta) = &state.metadata {
            draw_topic_ring(&painter, center, meta);
        }
    });
}

fn draw_topic_ring(
    painter: &egui::Painter,
    center: Pos2,
    meta: &strata_protocol::ClusterMetadataResponse,
) {
    let count = u16::try_from(meta.topics.len().min(12)).unwrap_or(12);
    if count == 0 {
        return;
    }
    let radius = 98.0_f32;
    for (idx, topic) in meta.topics.iter().take(usize::from(count)).enumerate() {
        let idx_u16 = u16::try_from(idx).unwrap_or(0);
        let angle = std::f32::consts::TAU * (f32::from(idx_u16) / f32::from(count));
        let node_pos = Pos2::new(
            center.x + radius * angle.cos(),
            center.y + radius * angle.sin(),
        );
        painter.line_segment([center, node_pos], Stroke::new(1.2, DARK_BORDER));
        painter.circle_filled(node_pos, 18.0, DARK_CARD);
        painter.circle_stroke(node_pos, 18.0, Stroke::new(1.5, ACCENT_TEAL));
        painter.text(
            node_pos,
            egui::Align2::CENTER_CENTER,
            format!("{}p", topic.partitions),
            egui::FontId::proportional(11.0),
            ACCENT_TEAL,
        );
        painter.text(
            Pos2::new(node_pos.x, node_pos.y + 26.0),
            egui::Align2::CENTER_CENTER,
            &topic.name,
            egui::FontId::proportional(11.0),
            TEXT_MUTED,
        );
    }
}

/// Renders the Topics lifecycle manager and live Produce/Fetch event explorer.
pub fn render_topics(ui: &mut Ui, state: &mut ConsoleState, worker: &ConsoleWorker) {
    ui.heading("Topics & Event Explorer");
    ui.add_space(8.0);

    theme::card_frame(ui, state.theme).show(ui, |ui| {
        ui.horizontal(|ui| {
            ui.label("New topic:");
            ui.text_edit_singleline(&mut state.new_topic_name);
            ui.label("Partitions:");
            ui.add(DragValue::new(&mut state.new_topic_partitions).range(1..=256));
            if ui.button("Create").clicked() && !state.new_topic_name.trim().is_empty() {
                let _ = worker.send(WorkerCommand::CreateTopic {
                    topic: state.new_topic_name.trim().to_owned(),
                    partitions: state.new_topic_partitions,
                    replication_factor: 1,
                });
                let _ = worker.send(WorkerCommand::RefreshCluster);
            }
        });
    });

    ui.add_space(8.0);
    render_topic_table(ui, state, worker);
    ui.add_space(8.0);
    render_event_explorer(ui, state, worker);
}

fn render_topic_table(ui: &mut Ui, state: &mut ConsoleState, worker: &ConsoleWorker) {
    theme::card_frame(ui, state.theme).show(ui, |ui| {
        ui.label(RichText::new("Registered Topics").strong());
        let Some(meta) = &state.metadata else {
            ui.label(RichText::new("Connect to a broker to view topics.").color(TEXT_MUTED));
            return;
        };
        if meta.topics.is_empty() {
            ui.label(RichText::new("No topics created yet.").color(TEXT_MUTED));
            return;
        }
        Grid::new("strata_topics_grid")
            .striped(true)
            .show(ui, |ui| {
                ui.strong("Topic");
                ui.strong("Partitions");
                ui.strong("Topic ID");
                ui.strong("Actions");
                ui.end_row();
                for t in &meta.topics {
                    ui.monospace(&t.name);
                    ui.label(t.partitions.to_string());
                    ui.monospace(short_id(&t.topic_id));
                    ui.horizontal(|ui| {
                        if ui.button("Explore").clicked() {
                            state.explorer_topic.clone_from(&t.name);
                            state.explorer_partition = 0;
                            let _ = worker.send(WorkerCommand::QueryOffsets {
                                topic: t.name.clone(),
                                partition: 0,
                            });
                        }
                        if ui.button("Delete").clicked() {
                            let _ = worker.send(WorkerCommand::DeleteTopic {
                                topic: t.name.clone(),
                            });
                            let _ = worker.send(WorkerCommand::RefreshCluster);
                        }
                    });
                    ui.end_row();
                }
            });
    });
}

fn render_event_explorer(ui: &mut Ui, state: &mut ConsoleState, worker: &ConsoleWorker) {
    theme::card_frame(ui, state.theme).show(ui, |ui| {
        ui.label(RichText::new("Partition Produce & Fetch").strong());
        ui.horizontal_wrapped(|ui| {
            ui.label("Topic:");
            ui.text_edit_singleline(&mut state.explorer_topic);
            ui.label("Part:");
            ui.add(DragValue::new(&mut state.explorer_partition).range(0..=255));
            ui.label("Offset:");
            ui.add(DragValue::new(&mut state.explorer_start_offset));
            ui.label("Max:");
            ui.add(DragValue::new(&mut state.explorer_max_records).range(1..=500));
            if ui.button("Offsets").clicked() {
                let _ = worker.send(WorkerCommand::QueryOffsets {
                    topic: state.explorer_topic.clone(),
                    partition: state.explorer_partition,
                });
            }
            if ui.button("Fetch").clicked() {
                let _ = worker.send(WorkerCommand::FetchEvents {
                    topic: state.explorer_topic.clone(),
                    partition: state.explorer_partition,
                    start_offset: state.explorer_start_offset,
                    max_records: state.explorer_max_records,
                });
            }
        });

        ui.horizontal_wrapped(|ui| {
            ui.label("Key:");
            ui.text_edit_singleline(&mut state.produce_key);
            ui.label("Payload:");
            ui.text_edit_singleline(&mut state.produce_payload);
            if ui.button("Produce").clicked() {
                let _ = worker.send(WorkerCommand::ProduceEvent {
                    topic: state.explorer_topic.clone(),
                    partition: state.explorer_partition,
                    key: state.produce_key.clone(),
                    payload: state.produce_payload.clone(),
                });
            }
        });

        if let Some(bounds) = &state.offset_bounds {
            ui.label(
                RichText::new(format!(
                    "{}[{}]: earliest={} .. latest={}",
                    bounds.topic, bounds.partition, bounds.earliest, bounds.latest
                ))
                .color(ACCENT_TEAL),
            );
        }

        ScrollArea::vertical().max_height(200.0).show(ui, |ui| {
            for rec in &state.fetched_records {
                let key_str = String::from_utf8_lossy(&rec.key);
                let val_str = String::from_utf8_lossy(&rec.value);
                ui.monospace(format!(
                    "offset={} ts={} key='{}' value='{}'",
                    rec.offset, rec.broker_timestamp_ms, key_str, val_str
                ));
            }
        });
    });
}

/// Renders the offline read-only local storage segment & CRC32C inspector.
pub fn render_storage(ui: &mut Ui, state: &mut ConsoleState, worker: &ConsoleWorker) {
    ui.heading("Offline Storage Inspector");
    ui.add_space(8.0);

    theme::card_frame(ui, state.theme).show(ui, |ui| {
        ui.horizontal(|ui| {
            ui.label("Partition directory:");
            ui.text_edit_singleline(&mut state.storage_path_input);
            if ui.button("Inspect (Read-Only)").clicked()
                && !state.storage_path_input.trim().is_empty()
            {
                let _ = worker.send(WorkerCommand::InspectStorage {
                    path: PathBuf::from(state.storage_path_input.trim()),
                });
            }
        });
    });

    ui.add_space(8.0);
    if let Some((path, report)) = &state.storage_report {
        theme::card_frame(ui, state.theme).show(ui, |ui| {
            ui.label(RichText::new(format!("Path: {}", path.display())).strong());
            let health_color = if report.is_fully_healthy() {
                STATUS_OK
            } else {
                STATUS_ERR
            };
            ui.label(
                RichText::new(format!(
                    "Healthy: {} | Next Offset: {} | Total Bytes: {}",
                    report.is_fully_healthy(),
                    report.next_logical_offset,
                    report.total_segment_bytes
                ))
                .color(health_color),
            );
            ui.add_space(6.0);
            Grid::new("strata_storage_grid")
                .striped(true)
                .show(ui, |ui| {
                    ui.strong("Base Offset");
                    ui.strong("Bytes");
                    ui.strong("Segment Health");
                    ui.strong("Index Health");
                    ui.end_row();
                    for seg in &report.segments {
                        ui.monospace(seg.base_offset.to_string());
                        ui.monospace(seg.size_bytes.to_string());
                        let seg_text = match &seg.health {
                            SegmentHealth::Healthy => "Healthy".to_owned(),
                            SegmentHealth::TornTail { trailing_bytes } => {
                                format!("TornTail ({trailing_bytes} B)")
                            }
                            SegmentHealth::CorruptedCommitted { byte_offset, .. } => {
                                format!("Corrupted @ {byte_offset}")
                            }
                        };
                        ui.label(seg_text);
                        let idx_text = match seg.index_health {
                            IndexHealth::Valid => "Valid",
                            IndexHealth::MissingOrCorrupted => "Rebuild Needed",
                        };
                        ui.label(idx_text);
                        ui.end_row();
                    }
                });
        });
    }
}

/// Renders the offline sanitized diagnostic bundle viewer.
pub fn render_diagnostics(ui: &mut Ui, state: &mut ConsoleState, worker: &ConsoleWorker) {
    ui.heading("Sanitized Diagnostic Bundles");
    ui.add_space(8.0);

    theme::card_frame(ui, state.theme).show(ui, |ui| {
        ui.horizontal(|ui| {
            ui.label("Bundle JSON path:");
            ui.text_edit_singleline(&mut state.bundle_path_input);
            if ui.button("Load Offline").clicked() && !state.bundle_path_input.trim().is_empty() {
                let _ = worker.send(WorkerCommand::LoadDiagnosticBundle {
                    path: PathBuf::from(state.bundle_path_input.trim()),
                });
            }
        });
    });

    ui.add_space(8.0);
    if let Some((path, bundle)) = &state.loaded_bundle {
        theme::card_frame(ui, state.theme).show(ui, |ui| {
            ui.label(RichText::new(format!("Loaded: {}", path.display())).strong());
            ui.monospace(format!(
                "Strata v{} | Cluster {} | Broker {} | Partitions {} | Audits {}",
                bundle.strata_version,
                bundle.cluster_id,
                bundle.broker_id,
                bundle.storage_summaries.len(),
                bundle.audit_events.len()
            ));
            for summary in &bundle.storage_summaries {
                ui.label(format!(
                    "{}: next_offset={} bytes={} healthy={}",
                    summary.partition_label,
                    summary.next_logical_offset,
                    summary.total_segment_bytes,
                    summary.fully_healthy
                ));
            }
        });
    }
}

fn short_id(id: &str) -> String {
    if id.len() > 12 {
        format!("{}...", &id[..12])
    } else {
        id.to_owned()
    }
}
