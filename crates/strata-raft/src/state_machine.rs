//! Deterministic, replay-safe `OpenRaft` `0.10.1` state machine backed by `strata-storage`.

use std::future::{Future, ready};
use std::io::{self, Cursor};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::{Stream, TryStreamExt};
use openraft::OptionalSend;
use openraft::entry::EntryPayload;
use openraft::storage::{
    EntryResponder, RaftSnapshotBuilder, RaftStateMachine, Snapshot, SnapshotMeta,
};
use openraft::type_config::alias::{
    CommittedLeaderIdOf, LogIdOf, MembershipOf, StoredMembershipOf,
};
use serde::{Deserialize, Serialize};
use strata_core::{ProducerEpoch, ProducerId, RaftLogIndex};
use strata_storage::{
    CompressionCodec, EventRecord, PartitionLog, PartitionLogConfig, RecordBatch,
};

use crate::idempotency::{IdempotencyDecision, IdempotencyTable};
use crate::types::{PartitionCommand, PartitionResponse, StrataTypeConfig};

type StrataSnapshotMeta =
    SnapshotMeta<CommittedLeaderIdOf<StrataTypeConfig>, MembershipOf<StrataTypeConfig>>;
type StrataSnapshot = Snapshot<
    CommittedLeaderIdOf<StrataTypeConfig>,
    MembershipOf<StrataTypeConfig>,
    Cursor<Vec<u8>>,
>;

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct StateMachineMeta {
    last_applied_log: Option<LogIdOf<StrataTypeConfig>>,
    last_membership: StoredMembershipOf<StrataTypeConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SnapshotPayload {
    next_offset: u64,
    idempotency: IdempotencyTable,
}

/// Deterministic state machine materializing committed Raft entries into a [`PartitionLog`].
#[derive(Clone)]
pub struct PartitionStateMachine {
    partition_dir: PathBuf,
    log: Arc<Mutex<PartitionLog>>,
    idempotency: Arc<Mutex<IdempotencyTable>>,
    meta: Arc<Mutex<StateMachineMeta>>,
    current_snapshot: Arc<Mutex<Option<StrataSnapshot>>>,
}

impl PartitionStateMachine {
    /// Opens a [`PartitionStateMachine`] backed by `strata-storage` inside `partition_dir`.
    pub fn open(
        partition_dir: impl AsRef<std::path::Path>,
        cfg: PartitionLogConfig,
    ) -> strata_storage::StorageResult<Self> {
        let dir = partition_dir.as_ref().to_path_buf();
        let log = PartitionLog::open(&dir, cfg)?;
        let idempotency = IdempotencyTable::load_or_default(&dir)?;
        Ok(Self {
            partition_dir: dir,
            log: Arc::new(Mutex::new(log)),
            idempotency: Arc::new(Mutex::new(idempotency)),
            meta: Arc::new(Mutex::new(StateMachineMeta::default())),
            current_snapshot: Arc::new(Mutex::new(None)),
        })
    }

    /// Returns a shared handle to the underlying [`PartitionLog`] for read queries.
    #[must_use]
    pub fn partition_log(&self) -> Arc<Mutex<PartitionLog>> {
        Arc::clone(&self.log)
    }

    fn apply_command(
        &self,
        log_id: LogIdOf<StrataTypeConfig>,
        cmd: PartitionCommand,
    ) -> io::Result<PartitionResponse> {
        match cmd {
            PartitionCommand::Noop => Ok(PartitionResponse::Noop),
            PartitionCommand::AppendBatch {
                broker_timestamp_ms,
                producer_id,
                producer_epoch,
                base_sequence,
                records,
            } => {
                let mut idem = self
                    .idempotency
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                match idem.evaluate(producer_id, producer_epoch, base_sequence) {
                    IdempotencyDecision::Duplicate {
                        base_offset,
                        high_watermark,
                    } => {
                        return Ok(PartitionResponse::DuplicateAck {
                            base_offset,
                            high_watermark,
                        });
                    }
                    IdempotencyDecision::Fenced { current_epoch } => {
                        return Ok(PartitionResponse::ProducerFenced { current_epoch });
                    }
                    IdempotencyDecision::OutOfOrderSequence { expected_sequence } => {
                        return Ok(PartitionResponse::OutOfOrderSequence { expected_sequence });
                    }
                    IdempotencyDecision::Accept => {}
                }

                let mut log = self
                    .log
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let raft_idx = log_id.index();
                if raft_idx <= log.manifest().last_applied_raft_index.as_u64() {
                    let hwm = log.next_offset();
                    return Ok(PartitionResponse::AppendAck {
                        base_offset: hwm,
                        high_watermark: hwm,
                    });
                }

                let rec_count = u32::try_from(records.len()).unwrap_or(0);
                let base_offset = log.next_offset();
                let event_records: Vec<EventRecord> = records
                    .into_iter()
                    .enumerate()
                    .map(|(i, r)| EventRecord {
                        offset_delta: u32::try_from(i).unwrap_or(u32::MAX),
                        timestamp_delta_ms: r.timestamp_delta_ms,
                        key: Bytes::from(r.key),
                        headers: Vec::new(),
                        value: Bytes::from(r.value),
                    })
                    .collect();

                let batch = RecordBatch {
                    base_offset,
                    raft_log_index: RaftLogIndex::new(raft_idx),
                    raft_term: log_id.committed_leader_id().term,
                    broker_timestamp_ms,
                    producer_id: ProducerId::new(producer_id),
                    producer_epoch: ProducerEpoch::new(producer_epoch),
                    base_sequence,
                    compression: CompressionCodec::None,
                    records: event_records,
                };
                log.append_batch(&batch, true).map_err(io::Error::other)?;
                let hwm = log.next_offset();

                idem.record(
                    producer_id,
                    producer_epoch,
                    base_sequence,
                    rec_count,
                    base_offset,
                    hwm,
                );
                idem.save_atomic(&self.partition_dir)?;

                Ok(PartitionResponse::AppendAck {
                    base_offset,
                    high_watermark: hwm,
                })
            }
        }
    }
}

impl RaftSnapshotBuilder<StrataTypeConfig> for PartitionStateMachine {
    type SnapshotData = Cursor<Vec<u8>>;

    fn build_snapshot(&mut self) -> impl Future<Output = Result<StrataSnapshot, io::Error>> {
        let meta_copy = self
            .meta
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let next_offset = self
            .log
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .next_offset()
            .as_u64();
        let idempotency = self
            .idempotency
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();

        let snap_body = SnapshotPayload {
            next_offset,
            idempotency,
        };
        let res = serde_json::to_vec(&snap_body)
            .map_err(io::Error::other)
            .map(|payload| {
                let snapshot = Snapshot {
                    meta: SnapshotMeta {
                        last_log_id: meta_copy.last_applied_log,
                        last_membership: meta_copy.last_membership,
                    },
                    snapshot: Cursor::new(payload),
                };
                *self
                    .current_snapshot
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(snapshot.clone());
                snapshot
            });
        ready(res)
    }
}

impl RaftStateMachine<StrataTypeConfig> for PartitionStateMachine {
    type SnapshotBuilder = Self;
    type SnapshotData = Cursor<Vec<u8>>;

    fn applied_state(
        &mut self,
    ) -> impl Future<
        Output = Result<
            (
                Option<LogIdOf<StrataTypeConfig>>,
                StoredMembershipOf<StrataTypeConfig>,
            ),
            io::Error,
        >,
    > {
        let guard = self
            .meta
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        ready(Ok((
            guard.last_applied_log,
            guard.last_membership.clone(),
        )))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: Stream<Item = Result<EntryResponder<StrataTypeConfig>, io::Error>>
            + Unpin
            + OptionalSend,
    {
        while let Some((entry, responder)) = entries.try_next().await? {
            let log_id = entry.log_id;
            {
                let mut guard = self
                    .meta
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                guard.last_applied_log = Some(log_id);
            }

            let response = match entry.payload {
                EntryPayload::Blank => PartitionResponse::Noop,
                EntryPayload::Normal(cmd) => self.apply_command(log_id, cmd)?,
                EntryPayload::Membership(mem) => {
                    let mut guard = self
                        .meta
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    guard.last_membership =
                        StoredMembershipOf::<StrataTypeConfig>::new(Some(log_id), mem);
                    PartitionResponse::Noop
                }
            };

            if let Some(resp_tx) = responder {
                resp_tx.send(response);
            }
        }
        Ok(())
    }

    fn get_snapshot_builder(&mut self) -> impl Future<Output = Self::SnapshotBuilder> {
        ready(self.clone())
    }

    fn install_snapshot(
        &mut self,
        meta: &StrataSnapshotMeta,
        snapshot: Cursor<Vec<u8>>,
    ) -> impl Future<Output = Result<(), io::Error>> {
        let res = serde_json::from_slice::<SnapshotPayload>(snapshot.get_ref())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
            .and_then(|decoded| {
                {
                    let mut idem = self
                        .idempotency
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    *idem = decoded.idempotency;
                    idem.save_atomic(&self.partition_dir)?;
                }
                {
                    let mut guard = self
                        .meta
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    guard.last_applied_log = meta.last_log_id;
                    guard.last_membership = meta.last_membership.clone();
                }
                *self
                    .current_snapshot
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Snapshot {
                    meta: meta.clone(),
                    snapshot,
                });
                Ok(())
            });
        ready(res)
    }

    fn get_current_snapshot(
        &mut self,
    ) -> impl Future<Output = Result<Option<StrataSnapshot>, io::Error>> {
        ready(Ok(self
            .current_snapshot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()))
    }
}

#[cfg(test)]
mod tests {
    use openraft::storage::RaftLogReader;
    use strata_core::{ClusterId, EventOffset, PartitionId, TopicId};
    use strata_testkit::TestWorkspace;

    use super::*;
    use crate::wal::RaftWalStore;

    #[tokio::test]
    async fn wal_persists_vote_across_reopen() {
        let ws = TestWorkspace::new("raft-wal").unwrap();
        let vote = openraft::Vote::new(3, 1);

        {
            let mut wal = RaftWalStore::open(ws.path()).unwrap();
            openraft::storage::RaftLogStorage::save_vote(&mut wal, &vote)
                .await
                .unwrap();
        }

        let mut reopened = RaftWalStore::open(ws.path()).unwrap();
        assert_eq!(reopened.read_vote().await.unwrap(), Some(vote));
    }

    #[tokio::test]
    async fn state_machine_builds_snapshot() {
        let ws = TestWorkspace::new("raft-sm").unwrap();
        let cfg = PartitionLogConfig {
            cluster_id: ClusterId::new(),
            topic_id: TopicId::new(),
            partition_id: PartitionId::new(0),
            segment_max_bytes: 1024 * 1024,
            index_interval_bytes: 4096,
            max_frame_bytes: 1024 * 1024,
            max_decompressed_bytes: 1024 * 1024,
        };
        let mut sm = PartitionStateMachine::open(ws.path(), cfg).unwrap();
        let snap = sm.build_snapshot().await.unwrap();
        assert_eq!(snap.meta.last_log_id, None);
        assert_eq!(
            sm.partition_log().lock().unwrap().next_offset(),
            EventOffset::ZERO
        );
    }
}
