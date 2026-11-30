//! Application state, bounded telemetry ring buffers, and worker-event reducers.

use std::collections::VecDeque;
use std::path::PathBuf;

use strata_core::OperationalExplanation;
use strata_diagnostics::DiagnosticBundle;
use strata_protocol::{ClusterMetadataResponse, FetchedRecord};
use strata_storage::PartitionInspectionReport;

use crate::theme::ThemeMode;
use crate::worker::WorkerEvent;

/// Maximum number of RTT telemetry points retained in memory.
pub const MAX_TELEMETRY_SAMPLES: usize = 120;
/// Maximum number of operational explanations retained in the console feed.
pub const MAX_EXPLANATIONS: usize = 50;

/// Primary navigation tabs in the Strata Console sidebar.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NavSection {
    /// High-level KPIs, live heartbeat RTT chart, and operational explanation feed.
    Overview,
    /// Visual broker/partition topology map.
    Topology,
    /// Topic lifecycle, partition offset watermarks, produce/fetch event explorer.
    Topics,
    /// Offline read-only local storage segment & CRC32C verifier.
    Storage,
    /// Offline sanitized diagnostic bundle viewer.
    Diagnostics,
}

impl NavSection {
    /// All navigation sections in display order.
    pub const ALL: [Self; 5] = [
        Self::Overview,
        Self::Topology,
        Self::Topics,
        Self::Storage,
        Self::Diagnostics,
    ];

    /// Human-readable sidebar label.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Overview => "Overview",
            Self::Topology => "Topology",
            Self::Topics => "Topics & Events",
            Self::Storage => "Storage Inspector",
            Self::Diagnostics => "Diagnostics",
        }
    }
}

/// Live broker connection lifecycle state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectionStatus {
    /// Not connected to any broker.
    Disconnected,
    /// Active handshaked broker session.
    Connected {
        /// Remote socket address string.
        addr: String,
        /// Cluster UUID string.
        cluster_id: String,
        /// Broker numeric ID.
        broker_id: u64,
    },
}

/// Single point in the bounded heartbeat latency time series.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TelemetrySample {
    /// Monotonic poll sequence number.
    pub seq: u32,
    /// Measured heartbeat round-trip latency in milliseconds.
    pub rtt_ms: f64,
    /// Number of topics observed during this poll.
    pub topic_count: u32,
}

/// Cached partition offset bounds returned by `ListOffsets`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetBounds {
    /// Topic name.
    pub topic: String,
    /// Partition index.
    pub partition: u32,
    /// Earliest retained offset.
    pub earliest: u64,
    /// Latest offset (high watermark).
    pub latest: u64,
}

/// Full UI state for Strata Console, updated strictly from user input and [`WorkerEvent`]s.
pub struct ConsoleState {
    /// Active visual theme.
    pub theme: ThemeMode,
    /// Active navigation section.
    pub active_section: NavSection,
    /// Target broker address input field.
    pub broker_addr_input: String,
    /// Whether periodic background polling is enabled while connected.
    pub auto_poll: bool,
    /// Current connection status.
    pub connection: ConnectionStatus,
    /// Most recent cluster metadata snapshot.
    pub metadata: Option<ClusterMetadataResponse>,
    /// Monotonic sample counter.
    pub sample_seq: u32,
    /// Bounded heartbeat RTT telemetry history.
    pub telemetry: VecDeque<TelemetrySample>,
    /// Bounded feed of structured operational explanations.
    pub explanations: VecDeque<OperationalExplanation>,
    /// Last status or error banner line.
    pub status_line: String,
    /// New topic form: name.
    pub new_topic_name: String,
    /// New topic form: partition count.
    pub new_topic_partitions: u32,
    /// Explorer form: selected topic.
    pub explorer_topic: String,
    /// Explorer form: partition index.
    pub explorer_partition: u32,
    /// Explorer form: starting fetch offset.
    pub explorer_start_offset: u64,
    /// Explorer form: maximum records per fetch.
    pub explorer_max_records: u32,
    /// Explorer form: test event key.
    pub produce_key: String,
    /// Explorer form: test event payload.
    pub produce_payload: String,
    /// Last queried partition offset bounds.
    pub offset_bounds: Option<OffsetBounds>,
    /// Last fetched batch high watermark.
    pub fetched_hwm: u64,
    /// Last fetched records.
    pub fetched_records: Vec<FetchedRecord>,
    /// Offline storage inspector path input.
    pub storage_path_input: String,
    /// Last offline storage inspection result.
    pub storage_report: Option<(PathBuf, PartitionInspectionReport)>,
    /// Offline diagnostic bundle path input.
    pub bundle_path_input: String,
    /// Last loaded diagnostic bundle.
    pub loaded_bundle: Option<(PathBuf, Box<DiagnosticBundle>)>,
}

impl Default for ConsoleState {
    fn default() -> Self {
        Self {
            theme: ThemeMode::Dark,
            active_section: NavSection::Overview,
            broker_addr_input: "127.0.0.1:9092".to_owned(),
            auto_poll: true,
            connection: ConnectionStatus::Disconnected,
            metadata: None,
            sample_seq: 0,
            telemetry: VecDeque::with_capacity(MAX_TELEMETRY_SAMPLES),
            explanations: VecDeque::with_capacity(MAX_EXPLANATIONS),
            status_line: "Ready. Connect to a Strata broker or inspect local storage offline."
                .to_owned(),
            new_topic_name: "orders".to_owned(),
            new_topic_partitions: 4,
            explorer_topic: String::new(),
            explorer_partition: 0,
            explorer_start_offset: 0,
            explorer_max_records: 50,
            produce_key: "order-1".to_owned(),
            produce_payload: r#"{"event":"created","amount":42}"#.to_owned(),
            offset_bounds: None,
            fetched_hwm: 0,
            fetched_records: Vec::new(),
            storage_path_input: String::new(),
            storage_report: None,
            bundle_path_input: String::new(),
            loaded_bundle: None,
        }
    }
}

impl ConsoleState {
    /// Applies a single [`WorkerEvent`] to the console state.
    pub fn apply_event(&mut self, event: WorkerEvent) {
        match event {
            WorkerEvent::Connected {
                addr,
                cluster_id,
                broker_id,
            } => {
                self.status_line = format!("Connected to broker {broker_id} at {addr}");
                self.connection = ConnectionStatus::Connected {
                    addr,
                    cluster_id,
                    broker_id,
                };
            }
            WorkerEvent::Disconnected => {
                self.connection = ConnectionStatus::Disconnected;
                "Disconnected from broker.".clone_into(&mut self.status_line);
            }
            WorkerEvent::ClusterSnapshot { metadata, rtt_ms } => {
                self.apply_cluster_snapshot(metadata, rtt_ms);
            }
            WorkerEvent::TopicCreated {
                topic,
                topic_id,
                partitions,
            } => {
                self.explorer_topic.clone_from(&topic);
                self.status_line =
                    format!("Created topic '{topic}' ({partitions} partitions, id={topic_id}).");
            }
            WorkerEvent::TopicDeleted { topic, existed } => {
                self.status_line = if existed {
                    format!("Deleted topic '{topic}'.")
                } else {
                    format!("Topic '{topic}' did not exist.")
                };
            }
            WorkerEvent::OffsetsLoaded {
                topic,
                partition,
                earliest,
                latest,
            } => {
                self.status_line = format!(
                    "Offsets for {topic}[{partition}]: earliest={earliest}, latest={latest}."
                );
                self.offset_bounds = Some(OffsetBounds {
                    topic,
                    partition,
                    earliest,
                    latest,
                });
            }
            WorkerEvent::EventProduced {
                offset,
                high_watermark,
            } => {
                self.status_line =
                    format!("Produced event at offset {offset} (HWM={high_watermark}).");
            }
            WorkerEvent::EventsFetched {
                high_watermark,
                records,
            } => {
                self.status_line = format!(
                    "Fetched {} record(s) (HWM={high_watermark}).",
                    records.len()
                );
                self.fetched_hwm = high_watermark;
                self.fetched_records = records;
            }
            WorkerEvent::StorageInspected { path, report } => {
                self.status_line = format!(
                    "Inspected {} ({} segment(s), healthy={}).",
                    path.display(),
                    report.segments.len(),
                    report.is_fully_healthy()
                );
                self.storage_report = Some((path, report));
            }
            WorkerEvent::BundleLoaded { path, bundle } => {
                self.status_line = format!(
                    "Loaded diagnostic bundle v{} from {}.",
                    bundle.bundle_version,
                    path.display()
                );
                self.loaded_bundle = Some((path, bundle));
            }
            WorkerEvent::Error {
                message,
                explanation,
            } => {
                self.status_line = format!("Error: {message}");
                if let Some(exp) = explanation {
                    self.push_explanation(*exp);
                }
            }
        }
    }

    fn apply_cluster_snapshot(&mut self, metadata: ClusterMetadataResponse, rtt_ms: f64) {
        self.sample_seq = self.sample_seq.saturating_add(1);
        let topic_count = u32::try_from(metadata.topics.len()).unwrap_or(u32::MAX);
        if self.explorer_topic.is_empty()
            && let Some(first) = metadata.topics.first()
        {
            self.explorer_topic.clone_from(&first.name);
        }
        self.push_telemetry(TelemetrySample {
            seq: self.sample_seq,
            rtt_ms,
            topic_count,
        });
        self.metadata = Some(metadata);
        self.status_line = format!("Cluster refreshed ({rtt_ms:.2} ms RTT).");
    }

    fn push_telemetry(&mut self, sample: TelemetrySample) {
        if self.telemetry.len() >= MAX_TELEMETRY_SAMPLES {
            let _ = self.telemetry.pop_front();
        }
        self.telemetry.push_back(sample);
    }

    fn push_explanation(&mut self, exp: OperationalExplanation) {
        if self.explanations.len() >= MAX_EXPLANATIONS {
            let _ = self.explanations.pop_front();
        }
        self.explanations.push_back(exp);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn telemetry_ring_buffer_enforces_upper_bound() {
        let mut state = ConsoleState::default();
        assert_eq!(state.telemetry.len(), 0);

        for i in 0..150_u32 {
            state.apply_event(WorkerEvent::ClusterSnapshot {
                metadata: ClusterMetadataResponse {
                    cluster_id: "test-cluster".to_owned(),
                    broker_id: 1,
                    topics: Vec::new(),
                },
                rtt_ms: f64::from(i),
            });
        }

        assert_eq!(state.telemetry.len(), MAX_TELEMETRY_SAMPLES);
        assert_eq!(state.telemetry.front().map(|s| s.seq), Some(31));
        assert_eq!(state.telemetry.back().map(|s| s.seq), Some(150));
    }

    #[test]
    fn connection_and_disconnection_events_update_state() {
        let mut state = ConsoleState::default();
        state.apply_event(WorkerEvent::Connected {
            addr: "127.0.0.1:9092".to_owned(),
            cluster_id: "cid-1".to_owned(),
            broker_id: 7,
        });
        assert_eq!(
            state.connection,
            ConnectionStatus::Connected {
                addr: "127.0.0.1:9092".to_owned(),
                cluster_id: "cid-1".to_owned(),
                broker_id: 7,
            }
        );

        state.apply_event(WorkerEvent::Disconnected);
        assert_eq!(state.connection, ConnectionStatus::Disconnected);
    }
}
