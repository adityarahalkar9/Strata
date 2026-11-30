//! Non-blocking background Tokio worker for live broker RPCs and offline disk inspection.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::mpsc as std_mpsc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use strata_client::{ClientError, StrataClient, StrataClientConfig};
use strata_core::{ClusterId, OperationalExplanation, PartitionId, TopicId};
use strata_diagnostics::DiagnosticBundle;
use strata_protocol::{
    ClusterMetadataResponse, FetchRequest, FetchedRecord, ProduceRecord, ProduceRequest,
};
use strata_storage::{PartitionInspectionReport, PartitionLogConfig, inspect_partition_readonly};
use tokio::sync::mpsc as tokio_mpsc;

/// Commands dispatched from the UI thread to the background worker.
#[derive(Debug, Clone)]
pub enum WorkerCommand {
    /// Connect to a broker socket address and fetch initial cluster metadata.
    Connect {
        /// Target broker address (e.g., `127.0.0.1:9092`).
        addr: String,
    },
    /// Disconnect the active broker session.
    Disconnect,
    /// Refresh cluster metadata and measure heartbeat round-trip latency.
    RefreshCluster,
    /// Create a new topic on the connected broker.
    CreateTopic {
        /// Topic name.
        topic: String,
        /// Partition count.
        partitions: u32,
        /// Replication factor.
        replication_factor: u32,
    },
    /// Delete a topic from the connected broker.
    DeleteTopic {
        /// Topic name to remove.
        topic: String,
    },
    /// Query `(earliest, latest)` offsets for a topic partition.
    QueryOffsets {
        /// Topic name.
        topic: String,
        /// Partition index.
        partition: u32,
    },
    /// Publish a single test event to a topic partition.
    ProduceEvent {
        /// Target topic.
        topic: String,
        /// Target partition.
        partition: u32,
        /// Optional UTF-8 key.
        key: String,
        /// UTF-8 payload value.
        payload: String,
    },
    /// Fetch events starting from `start_offset` on a topic partition.
    FetchEvents {
        /// Target topic.
        topic: String,
        /// Target partition.
        partition: u32,
        /// Starting logical offset.
        start_offset: u64,
        /// Maximum records to fetch.
        max_records: u32,
    },
    /// Inspect a local partition directory offline in strict read-only mode.
    InspectStorage {
        /// Local filesystem path to a Strata partition directory.
        path: PathBuf,
    },
    /// Load an exported sanitized [`DiagnosticBundle`] JSON file offline.
    LoadDiagnosticBundle {
        /// Local filesystem path to the JSON bundle.
        path: PathBuf,
    },
}

/// Asynchronous events emitted by the background worker back to the UI thread.
#[derive(Debug)]
pub enum WorkerEvent {
    /// Successfully connected to a broker and completed handshake.
    Connected {
        /// Connected address string.
        addr: String,
        /// Cluster UUID string.
        cluster_id: String,
        /// Connected broker numeric ID.
        broker_id: u64,
    },
    /// Disconnected from the active broker.
    Disconnected,
    /// Fresh cluster metadata and heartbeat RTT measurement.
    ClusterSnapshot {
        /// Cluster metadata response.
        metadata: ClusterMetadataResponse,
        /// Heartbeat round-trip latency in milliseconds.
        rtt_ms: f64,
    },
    /// Topic creation succeeded.
    TopicCreated {
        /// Created topic name.
        topic: String,
        /// Assigned topic UUID.
        topic_id: String,
        /// Partition count.
        partitions: u32,
    },
    /// Topic deletion completed.
    TopicDeleted {
        /// Deleted topic name.
        topic: String,
        /// Whether the topic existed.
        existed: bool,
    },
    /// Partition offset bounds retrieved.
    OffsetsLoaded {
        /// Topic name.
        topic: String,
        /// Partition index.
        partition: u32,
        /// Earliest retained offset.
        earliest: u64,
        /// Next offset to be assigned (high watermark).
        latest: u64,
    },
    /// Single event publish acknowledged.
    EventProduced {
        /// Assigned logical offset.
        offset: u64,
        /// Updated partition high watermark.
        high_watermark: u64,
    },
    /// Fetched event batch from broker.
    EventsFetched {
        /// Partition high watermark.
        high_watermark: u64,
        /// Returned records.
        records: Vec<FetchedRecord>,
    },
    /// Offline read-only storage inspection result.
    StorageInspected {
        /// Inspected directory path.
        path: PathBuf,
        /// Verification report.
        report: PartitionInspectionReport,
    },
    /// Offline diagnostic bundle loaded.
    BundleLoaded {
        /// Source file path.
        path: PathBuf,
        /// Parsed diagnostic bundle.
        bundle: Box<DiagnosticBundle>,
    },
    /// Structured error or operational explanation from a command.
    Error {
        /// Human-readable error summary.
        message: String,
        /// Optional structured explanation from the broker.
        explanation: Option<Box<OperationalExplanation>>,
    },
}

/// Handle owned by the UI thread for non-blocking communication with the Tokio worker.
pub struct ConsoleWorker {
    cmd_tx: tokio_mpsc::Sender<WorkerCommand>,
    evt_rx: std_mpsc::Receiver<WorkerEvent>,
}

impl ConsoleWorker {
    /// Spawns a dedicated background Tokio runtime thread that wakes `egui_ctx` on events.
    #[must_use]
    pub fn spawn(egui_ctx: egui::Context) -> Self {
        let (cmd_tx, cmd_rx) = tokio_mpsc::channel(64);
        let (evt_tx, evt_rx) = std_mpsc::channel();

        let _handle = thread::Builder::new()
            .name("strata-console-worker".to_owned())
            .spawn(move || run_worker_thread(cmd_rx, evt_tx, egui_ctx));

        Self { cmd_tx, evt_rx }
    }

    /// Enqueues a command without blocking the UI thread.
    #[must_use]
    pub fn send(&self, cmd: WorkerCommand) -> bool {
        self.cmd_tx.try_send(cmd).is_ok()
    }

    /// Drains all pending [`WorkerEvent`]s produced since the last frame.
    #[must_use]
    pub fn drain_events(&self) -> Vec<WorkerEvent> {
        let mut out = Vec::new();
        while let Ok(evt) = self.evt_rx.try_recv() {
            out.push(evt);
        }
        out
    }
}

fn run_worker_thread(
    mut cmd_rx: tokio_mpsc::Receiver<WorkerCommand>,
    evt_tx: std_mpsc::Sender<WorkerEvent>,
    egui_ctx: egui::Context,
) {
    let Ok(rt) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    else {
        return;
    };

    rt.block_on(async move {
        let mut client: Option<StrataClient> = None;
        while let Some(cmd) = cmd_rx.recv().await {
            handle_command(cmd, &mut client, &evt_tx).await;
            egui_ctx.request_repaint();
        }
    });
}

async fn handle_command(
    cmd: WorkerCommand,
    client: &mut Option<StrataClient>,
    evt_tx: &std_mpsc::Sender<WorkerEvent>,
) {
    match cmd {
        WorkerCommand::Connect { addr } => handle_connect(&addr, client, evt_tx).await,
        WorkerCommand::Disconnect => {
            *client = None;
            let _ = evt_tx.send(WorkerEvent::Disconnected);
        }
        WorkerCommand::RefreshCluster => handle_refresh(client.as_ref(), evt_tx).await,
        WorkerCommand::CreateTopic {
            topic,
            partitions,
            replication_factor,
        } => {
            handle_create_topic(
                client.as_ref(),
                topic,
                partitions,
                replication_factor,
                evt_tx,
            )
            .await;
        }
        WorkerCommand::DeleteTopic { topic } => {
            handle_delete_topic(client.as_ref(), topic, evt_tx).await;
        }
        WorkerCommand::QueryOffsets { topic, partition } => {
            handle_query_offsets(client.as_ref(), topic, partition, evt_tx).await;
        }
        WorkerCommand::ProduceEvent {
            topic,
            partition,
            key,
            payload,
        } => handle_produce(client.as_ref(), topic, partition, key, payload, evt_tx).await,
        WorkerCommand::FetchEvents {
            topic,
            partition,
            start_offset,
            max_records,
        } => {
            handle_fetch(
                client.as_ref(),
                topic,
                partition,
                start_offset,
                max_records,
                evt_tx,
            )
            .await;
        }
        WorkerCommand::InspectStorage { path } => handle_inspect_storage(path, evt_tx),
        WorkerCommand::LoadDiagnosticBundle { path } => handle_load_bundle(path, evt_tx),
    }
}

async fn handle_connect(
    addr_str: &str,
    client: &mut Option<StrataClient>,
    evt_tx: &std_mpsc::Sender<WorkerEvent>,
) {
    let Ok(addr) = addr_str.parse::<SocketAddr>() else {
        let _ = evt_tx.send(WorkerEvent::Error {
            message: format!("invalid socket address '{addr_str}' (expected host:port)"),
            explanation: None,
        });
        return;
    };

    let cfg = StrataClientConfig {
        client_name: "strata-console".to_owned(),
        request_timeout: Duration::from_secs(4),
        ..StrataClientConfig::default()
    };

    match StrataClient::connect(addr, cfg).await {
        Ok(connected) => {
            let hs = connected.handshake().clone();
            let _ = evt_tx.send(WorkerEvent::Connected {
                addr: addr_str.to_owned(),
                cluster_id: hs.cluster_id,
                broker_id: hs.broker_id,
            });
            *client = Some(connected);
            handle_refresh(client.as_ref(), evt_tx).await;
        }
        Err(e) => send_client_error(evt_tx, &e),
    }
}

async fn handle_refresh(client: Option<&StrataClient>, evt_tx: &std_mpsc::Sender<WorkerEvent>) {
    let Some(c) = client else {
        send_not_connected(evt_tx);
        return;
    };
    let start = Instant::now();
    if let Err(e) = c.heartbeat().await {
        send_client_error(evt_tx, &e);
        return;
    }
    let rtt_ms = start.elapsed().as_secs_f64() * 1000.0;
    match c.fetch_metadata().await {
        Ok(metadata) => {
            let _ = evt_tx.send(WorkerEvent::ClusterSnapshot { metadata, rtt_ms });
        }
        Err(e) => send_client_error(evt_tx, &e),
    }
}

async fn handle_create_topic(
    client: Option<&StrataClient>,
    topic: String,
    partitions: u32,
    replication_factor: u32,
    evt_tx: &std_mpsc::Sender<WorkerEvent>,
) {
    let Some(c) = client else {
        send_not_connected(evt_tx);
        return;
    };
    match c.create_topic(topic, partitions, replication_factor).await {
        Ok(resp) => {
            let _ = evt_tx.send(WorkerEvent::TopicCreated {
                topic: resp.topic,
                topic_id: resp.topic_id,
                partitions: resp.partitions,
            });
        }
        Err(e) => send_client_error(evt_tx, &e),
    }
}

async fn handle_delete_topic(
    client: Option<&StrataClient>,
    topic: String,
    evt_tx: &std_mpsc::Sender<WorkerEvent>,
) {
    let Some(c) = client else {
        send_not_connected(evt_tx);
        return;
    };
    match c.delete_topic(topic.clone()).await {
        Ok(existed) => {
            let _ = evt_tx.send(WorkerEvent::TopicDeleted { topic, existed });
        }
        Err(e) => send_client_error(evt_tx, &e),
    }
}

async fn handle_query_offsets(
    client: Option<&StrataClient>,
    topic: String,
    partition: u32,
    evt_tx: &std_mpsc::Sender<WorkerEvent>,
) {
    let Some(c) = client else {
        send_not_connected(evt_tx);
        return;
    };
    match c.list_offsets(topic.clone(), partition).await {
        Ok((earliest, latest)) => {
            let _ = evt_tx.send(WorkerEvent::OffsetsLoaded {
                topic,
                partition,
                earliest: earliest.as_u64(),
                latest: latest.as_u64(),
            });
        }
        Err(e) => send_client_error(evt_tx, &e),
    }
}

async fn handle_produce(
    client: Option<&StrataClient>,
    topic: String,
    partition: u32,
    key: String,
    payload: String,
    evt_tx: &std_mpsc::Sender<WorkerEvent>,
) {
    let Some(c) = client else {
        send_not_connected(evt_tx);
        return;
    };
    let ts = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
    )
    .unwrap_or(i64::MAX);
    let req = ProduceRequest {
        topic,
        partition,
        producer_id: 0,
        producer_epoch: 0,
        base_sequence: 0,
        records: vec![ProduceRecord {
            key: Bytes::from(key.into_bytes()),
            value: Bytes::from(payload.into_bytes()),
            timestamp_ms: ts,
        }],
    };
    match c.produce_raw(&req).await {
        Ok(resp) => {
            let _ = evt_tx.send(WorkerEvent::EventProduced {
                offset: resp.base_offset,
                high_watermark: resp.high_watermark,
            });
        }
        Err(e) => send_client_error(evt_tx, &e),
    }
}

async fn handle_fetch(
    client: Option<&StrataClient>,
    topic: String,
    partition: u32,
    start_offset: u64,
    max_records: u32,
    evt_tx: &std_mpsc::Sender<WorkerEvent>,
) {
    let Some(c) = client else {
        send_not_connected(evt_tx);
        return;
    };
    let req = FetchRequest {
        topic,
        partition,
        start_offset,
        max_records,
    };
    match c.fetch_raw(&req).await {
        Ok(resp) => {
            let _ = evt_tx.send(WorkerEvent::EventsFetched {
                high_watermark: resp.high_watermark,
                records: resp.records,
            });
        }
        Err(e) => send_client_error(evt_tx, &e),
    }
}

fn handle_inspect_storage(path: PathBuf, evt_tx: &std_mpsc::Sender<WorkerEvent>) {
    let cfg = PartitionLogConfig {
        cluster_id: ClusterId::new(),
        topic_id: TopicId::new(),
        partition_id: PartitionId::new(0),
        segment_max_bytes: 512 * 1024 * 1024,
        index_interval_bytes: 4096,
        max_frame_bytes: 64 * 1024 * 1024,
        max_decompressed_bytes: 64 * 1024 * 1024,
    };
    match inspect_partition_readonly(&path, cfg) {
        Ok(report) => {
            let _ = evt_tx.send(WorkerEvent::StorageInspected { path, report });
        }
        Err(e) => {
            let _ = evt_tx.send(WorkerEvent::Error {
                message: format!("storage inspection failed: {e}"),
                explanation: None,
            });
        }
    }
}

fn handle_load_bundle(path: PathBuf, evt_tx: &std_mpsc::Sender<WorkerEvent>) {
    match DiagnosticBundle::load_json(&path) {
        Ok(bundle) => {
            let _ = evt_tx.send(WorkerEvent::BundleLoaded {
                path,
                bundle: Box::new(bundle),
            });
        }
        Err(e) => {
            let _ = evt_tx.send(WorkerEvent::Error {
                message: format!("failed to load diagnostic bundle: {e}"),
                explanation: None,
            });
        }
    }
}

fn send_not_connected(evt_tx: &std_mpsc::Sender<WorkerEvent>) {
    let _ = evt_tx.send(WorkerEvent::Error {
        message: "not connected to a Strata broker".to_owned(),
        explanation: None,
    });
}

fn send_client_error(evt_tx: &std_mpsc::Sender<WorkerEvent>, err: &ClientError) {
    let explanation = match err {
        ClientError::Broker { explanation, .. } => explanation.clone(),
        ClientError::Network(_) | ClientError::Decode(_) => None,
    };
    let _ = evt_tx.send(WorkerEvent::Error {
        message: err.to_string(),
        explanation,
    });
}
