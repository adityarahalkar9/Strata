//! Per-partition group-commit writer that coalesces concurrent appends into a single `fsync`.

use std::sync::mpsc::{self, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use strata_core::{
    EventOffset, ExplanationReason, OperationalExplanation, ProducerEpoch, ProducerId,
    RaftLogIndex, Result, StrataError,
};
use strata_protocol::ProduceRecord;
use strata_storage::{CompressionCodec, EventRecord, PartitionLog, RecordBatch};
use tokio::sync::oneshot;

use crate::engine::ProduceAck;

/// Maximum queued concurrent produce batches per partition before applying backpressure.
const QUEUE_CAPACITY: usize = 1024;
/// Maximum number of concurrent requests coalesced into a single `fsync` group.
const MAX_GROUP_BATCHES: usize = 64;

/// Configuration for a per-partition [`GroupCommitWriter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupCommitConfig {
    /// Maximum time to wait for additional writers to join a single commit group.
    pub max_wait: Duration,
    /// Whether to invoke `sync_data()` and flush indexes durably on each group commit.
    pub sync: bool,
}

struct PendingWrite {
    producer_id: u64,
    producer_epoch: u32,
    base_sequence: u32,
    records: Vec<ProduceRecord>,
    reply: oneshot::Sender<Result<ProduceAck>>,
}

/// Non-blocking handle to a dedicated per-partition group-commit disk writer thread.
pub struct GroupCommitWriter {
    tx: Option<SyncSender<PendingWrite>>,
    worker: Option<JoinHandle<()>>,
}

impl GroupCommitWriter {
    /// Spawns a dedicated background writer thread for `log`.
    #[must_use]
    pub fn spawn(log: Arc<Mutex<PartitionLog>>, cfg: GroupCommitConfig) -> Self {
        let (tx, rx) = mpsc::sync_channel::<PendingWrite>(QUEUE_CAPACITY);
        let worker = thread::Builder::new()
            .name("strata-group-commit".to_owned())
            .spawn(move || run_writer_loop(&log, &rx, cfg))
            .ok();
        Self {
            tx: Some(tx),
            worker,
        }
    }

    /// Enqueues a produce batch onto the partition writer without blocking the Tokio reactor.
    pub async fn submit(
        &self,
        producer_id: u64,
        producer_epoch: u32,
        base_sequence: u32,
        records: Vec<ProduceRecord>,
    ) -> Result<ProduceAck> {
        let Some(tx) = self.tx.as_ref() else {
            return Err(StrataError::Internal(
                "partition group-commit writer is shut down".to_owned(),
            ));
        };

        let (reply_tx, reply_rx) = oneshot::channel();
        let req = PendingWrite {
            producer_id,
            producer_epoch,
            base_sequence,
            records,
            reply: reply_tx,
        };

        match tx.try_send(req) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                let exp = OperationalExplanation::new(
                    ExplanationReason::BackpressureApplied,
                    "Partition group-commit queue is saturated",
                )
                .with_action("Retry with exponential backoff or increase partition count");
                return Err(StrataError::BudgetExhausted {
                    budget_name: "partition_group_commit_queue".to_owned(),
                    requested_bytes: 0,
                    explanation: Box::new(exp),
                });
            }
            Err(TrySendError::Disconnected(_)) => {
                return Err(StrataError::Internal(
                    "partition group-commit writer exited unexpectedly".to_owned(),
                ));
            }
        }

        reply_rx.await.map_err(|_| {
            StrataError::Internal("partition group-commit writer dropped response".to_owned())
        })?
    }
}

impl Drop for GroupCommitWriter {
    fn drop(&mut self) {
        // Close channel first so the writer thread exits and releases its file handle cleanly.
        self.tx.take();
        if let Some(handle) = self.worker.take() {
            let _ = handle.join();
        }
    }
}

fn run_writer_loop(
    log_arc: &Arc<Mutex<PartitionLog>>,
    rx: &mpsc::Receiver<PendingWrite>,
    cfg: GroupCommitConfig,
) {
    let mut group = Vec::with_capacity(MAX_GROUP_BATCHES);
    while let Ok(first) = rx.recv() {
        group.clear();
        group.push(first);

        while group.len() < MAX_GROUP_BATCHES {
            match rx.try_recv() {
                Ok(item) => group.push(item),
                Err(_) => break,
            }
        }

        if !cfg.max_wait.is_zero() && group.len() < MAX_GROUP_BATCHES {
            let deadline = Instant::now() + cfg.max_wait;
            while group.len() < MAX_GROUP_BATCHES {
                let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                    break;
                };
                if remaining.is_zero() {
                    break;
                }
                match rx.recv_timeout(remaining) {
                    Ok(item) => group.push(item),
                    Err(RecvTimeoutError::Timeout | RecvTimeoutError::Disconnected) => break,
                }
            }
        }

        commit_group(log_arc, &mut group, cfg.sync);
    }
}

fn commit_group(log_arc: &Arc<Mutex<PartitionLog>>, group: &mut Vec<PendingWrite>, sync: bool) {
    let now_ms = current_epoch_ms();
    let mut log = log_arc
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);

    let mut next_offset = log.next_offset();
    let mut next_raft_idx = log
        .manifest()
        .last_applied_raft_index
        .as_u64()
        .saturating_add(1);

    let mut batches = Vec::with_capacity(group.len());
    let mut base_offsets = Vec::with_capacity(group.len());

    for item in &*group {
        let base_offset = next_offset;
        base_offsets.push(base_offset);

        let event_records: Vec<EventRecord> = item
            .records
            .iter()
            .enumerate()
            .map(|(idx, r)| EventRecord {
                offset_delta: u32::try_from(idx).unwrap_or(u32::MAX),
                timestamp_delta_ms: r.timestamp_ms.saturating_sub(now_ms),
                key: r.key.clone(),
                headers: Vec::new(),
                value: r.value.clone(),
            })
            .collect();

        let count = u64::try_from(event_records.len()).unwrap_or(0);
        next_offset = EventOffset::new(base_offset.as_u64().saturating_add(count));

        batches.push(RecordBatch {
            base_offset,
            raft_log_index: RaftLogIndex::new(next_raft_idx),
            raft_term: 1,
            broker_timestamp_ms: now_ms,
            producer_id: ProducerId::new(item.producer_id),
            producer_epoch: ProducerEpoch::new(item.producer_epoch),
            base_sequence: item.base_sequence,
            compression: CompressionCodec::None,
            records: event_records,
        });
        next_raft_idx = next_raft_idx.saturating_add(1);
    }

    let result = log.append_batch_group(&batches, sync);
    let final_hwm = log.next_offset();
    drop(log);

    match result {
        Ok(_max_offsets) => {
            for (item, base_offset) in group.drain(..).zip(base_offsets) {
                let _ = item.reply.send(Ok(ProduceAck {
                    base_offset,
                    high_watermark: final_hwm,
                }));
            }
        }
        Err(err) => {
            let msg = err.to_string();
            for item in group.drain(..) {
                let _ = item.reply.send(Err(StrataError::Internal(msg.clone())));
            }
        }
    }
}

fn current_epoch_ms() -> i64 {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(dur.as_millis()).unwrap_or(i64::MAX)
}
