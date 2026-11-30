//! Core broker engine managing durable partitions, crash recovery, and group-commit I/O.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use strata_config::{DurabilityMode, StrataConfig};
use strata_coordinator::{AssignmentStrategy, CoordinatorError, GroupCoordinator};
use strata_core::{
    BrokerId, ClusterId, EventOffset, ExplanationReason, OperationalExplanation, PartitionId,
    Result, StrataError, TopicId,
};
use strata_protocol::{FetchedRecord, ProduceRecord};
use strata_storage::{PartitionLog, PartitionLogConfig, recover_partition};
use tracing::info;

use crate::catalog::{TopicCatalog, TopicDescriptor};
use crate::group_commit::{GroupCommitConfig, GroupCommitWriter};

/// Acknowledgement returned after durably appending a record batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProduceAck {
    /// First logical offset assigned to the appended batch.
    pub base_offset: EventOffset,
    /// Partition high-watermark (next logical offset).
    pub high_watermark: EventOffset,
}

type PartitionKey = (TopicId, PartitionId);

struct PartitionSlot {
    log: Arc<Mutex<PartitionLog>>,
    writer: Arc<GroupCommitWriter>,
}

/// Thread-safe broker storage engine executing all disk I/O off Tokio reactor threads.
pub struct BrokerEngine {
    cfg: StrataConfig,
    broker_id: BrokerId,
    cluster_id: ClusterId,
    catalog: RwLock<TopicCatalog>,
    partitions: RwLock<HashMap<PartitionKey, PartitionSlot>>,
    coordinator: Arc<Mutex<GroupCoordinator>>,
}

impl BrokerEngine {
    /// Opens the broker data directory, recovers all existing partitions, and initializes the engine.
    pub fn open(cfg: StrataConfig) -> Result<Self> {
        cfg.validate()?;
        let broker_id = BrokerId::new(cfg.broker.broker_id)?;
        let catalog = TopicCatalog::load_or_init(&cfg.broker.data_dir)?;
        let coordinator = GroupCoordinator::open(cfg.broker.data_dir.join("coordinator"))
            .map_err(|e| StrataError::Internal(e.to_string()))?;
        let cluster_id = catalog.cluster_id;
        let gc_cfg = group_commit_cfg(&cfg);

        let mut partitions = HashMap::new();
        for desc in catalog.topics.values() {
            for pid in 0..desc.partitions {
                let partition_id = PartitionId::new(pid);
                let pdir = partition_dir(&cfg.broker.data_dir, desc.topic_id, partition_id);
                let pcfg = build_partition_cfg(&cfg, cluster_id, desc.topic_id, partition_id);
                if pdir.join("manifest.bin").exists() {
                    let report = recover_partition(&pdir, pcfg).map_err(StrataError::from)?;
                    info!(
                        topic = %desc.name,
                        partition = pid,
                        truncated_bytes = report.truncated_tail_bytes,
                        rebuilt_indexes = report.rebuilt_indexes,
                        "recovered partition on startup"
                    );
                }
                let log = Arc::new(Mutex::new(
                    PartitionLog::open(&pdir, pcfg).map_err(StrataError::from)?,
                ));
                let writer = Arc::new(GroupCommitWriter::spawn(Arc::clone(&log), gc_cfg));
                partitions.insert((desc.topic_id, partition_id), PartitionSlot { log, writer });
            }
        }

        Ok(Self {
            cfg,
            broker_id,
            cluster_id,
            catalog: RwLock::new(catalog),
            partitions: RwLock::new(partitions),
            coordinator: Arc::new(Mutex::new(coordinator)),
        })
    }

    /// Returns the broker's cluster UUID.
    #[must_use]
    pub const fn cluster_id(&self) -> ClusterId {
        self.cluster_id
    }

    /// Returns the broker's numeric ID.
    #[must_use]
    pub const fn broker_id(&self) -> BrokerId {
        self.broker_id
    }

    /// Returns the broker configuration.
    #[must_use]
    pub const fn config(&self) -> &StrataConfig {
        &self.cfg
    }

    /// Lists all currently registered topics.
    #[must_use]
    pub fn list_topics(&self) -> Vec<TopicDescriptor> {
        let guard = self
            .catalog
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.topics.values().cloned().collect()
    }

    /// Creates a new topic with an immutable UUID `TopicId` and opens its partition logs.
    pub fn create_topic(&self, name: &str, partition_count: u32) -> Result<TopicDescriptor> {
        TopicCatalog::validate_topic_name(name)?;
        if partition_count == 0 {
            return Err(StrataError::InvalidConfig {
                message: "topic must have at least 1 partition".to_owned(),
                explanation: None,
            });
        }

        let mut catalog = self
            .catalog
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if catalog.topics.contains_key(name) {
            let exp = OperationalExplanation::new(
                ExplanationReason::WriteRejected,
                format!("Topic '{name}' already exists"),
            )
            .with_action("Use a distinct topic name or delete the existing topic first");
            return Err(StrataError::InvalidConfig {
                message: format!("topic '{name}' already exists"),
                explanation: Some(Box::new(exp)),
            });
        }

        let topic_id = TopicId::new();
        let desc = TopicDescriptor {
            topic_id,
            name: name.to_owned(),
            partitions: partition_count,
        };
        let gc_cfg = group_commit_cfg(&self.cfg);

        let mut new_slots = Vec::with_capacity(partition_count as usize);
        for pid in 0..partition_count {
            let partition_id = PartitionId::new(pid);
            let pdir = partition_dir(&self.cfg.broker.data_dir, topic_id, partition_id);
            let pcfg = build_partition_cfg(&self.cfg, self.cluster_id, topic_id, partition_id);
            let log = Arc::new(Mutex::new(
                PartitionLog::open(&pdir, pcfg).map_err(StrataError::from)?,
            ));
            let writer = Arc::new(GroupCommitWriter::spawn(Arc::clone(&log), gc_cfg));
            new_slots.push((partition_id, PartitionSlot { log, writer }));
        }

        catalog.topics.insert(name.to_owned(), desc.clone());
        catalog.save_atomic(&self.cfg.broker.data_dir)?;

        let mut parts = self
            .partitions
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (pid, slot) in new_slots {
            parts.insert((topic_id, pid), slot);
        }

        Ok(desc)
    }

    /// Deletes a topic from the catalog and removes its partition storage directories.
    pub fn delete_topic(&self, name: &str) -> Result<bool> {
        let mut catalog = self
            .catalog
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(desc) = catalog.topics.remove(name) else {
            return Ok(false);
        };
        catalog.save_atomic(&self.cfg.broker.data_dir)?;

        let mut parts = self
            .partitions
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for pid in 0..desc.partitions {
            let partition_id = PartitionId::new(pid);
            // Dropping the slot stops its writer thread and closes all segment handles first.
            let removed = parts.remove(&(desc.topic_id, partition_id));
            drop(removed);
            let pdir = partition_dir(&self.cfg.broker.data_dir, desc.topic_id, partition_id);
            let _ = fs::remove_dir_all(pdir);
        }
        Ok(true)
    }

    /// Appends records to `(topic, partition)` through its per-partition group-commit writer.
    pub async fn produce(
        &self,
        topic: &str,
        partition: u32,
        producer_id: u64,
        producer_epoch: u32,
        base_sequence: u32,
        records: Vec<ProduceRecord>,
    ) -> Result<ProduceAck> {
        if records.is_empty() {
            return Err(StrataError::InvalidConfig {
                message: "produce request must contain at least 1 record".to_owned(),
                explanation: None,
            });
        }

        let writer = self.resolve_writer(topic, partition)?;
        writer
            .submit(producer_id, producer_epoch, base_sequence, records)
            .await
    }

    /// Fetches up to `max_records` starting at `start_offset` on a blocking worker thread.
    pub async fn fetch(
        &self,
        topic: &str,
        partition: u32,
        start_offset: u64,
        max_records: u32,
    ) -> Result<(EventOffset, Vec<FetchedRecord>)> {
        let log_arc = self.resolve_log(topic, partition)?;
        let limit = usize::try_from(max_records).unwrap_or(usize::MAX);

        tokio::task::spawn_blocking(move || {
            let log = log_arc
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let hwm = log.next_offset();
            let batches = log
                .read_from(EventOffset::new(start_offset), limit.max(1))
                .map_err(StrataError::from)?;

            let mut out = Vec::new();
            for batch in batches {
                for rec in batch.records {
                    let abs_offset = batch
                        .base_offset
                        .as_u64()
                        .saturating_add(u64::from(rec.offset_delta));
                    if abs_offset < start_offset {
                        continue;
                    }
                    out.push(FetchedRecord {
                        offset: abs_offset,
                        broker_timestamp_ms: batch.broker_timestamp_ms,
                        key: rec.key,
                        value: rec.value,
                    });
                    if out.len() >= limit {
                        return Ok((hwm, out));
                    }
                }
            }
            Ok((hwm, out))
        })
        .await
        .map_err(|e| StrataError::Internal(format!("storage worker panicked: {e}")))?
    }

    /// Returns `(earliest_offset, latest_offset)` for `(topic, partition)`.
    pub async fn list_offsets(
        &self,
        topic: &str,
        partition: u32,
    ) -> Result<(EventOffset, EventOffset)> {
        let log_arc = self.resolve_log(topic, partition)?;
        tokio::task::spawn_blocking(move || {
            let log = log_arc
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let m = log.manifest();
            Ok((m.retention_floor_offset, m.next_logical_offset))
        })
        .await
        .map_err(|e| StrataError::Internal(format!("storage worker panicked: {e}")))?
    }

    /// Joins a consumer group, triggers a rebalance, and returns `(generation_id, assignments)`.
    pub async fn join_group(
        &self,
        group_id: String,
        member_id: String,
        topics: Vec<String>,
    ) -> Result<(u32, Vec<(String, PartitionId)>)> {
        let topic_partitions: BTreeMap<String, u32> = {
            let guard = self
                .catalog
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard
                .topics
                .iter()
                .map(|(name, desc)| (name.clone(), desc.partitions))
                .collect()
        };
        let coord = Arc::clone(&self.coordinator);
        let subs: BTreeSet<String> = topics.into_iter().collect();
        let now_ms = current_epoch_ms();
        tokio::task::spawn_blocking(move || {
            let mut guard = coord
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard
                .join_group(
                    &group_id,
                    &member_id,
                    subs,
                    AssignmentStrategy::Range,
                    &topic_partitions,
                    now_ms,
                )
                .map_err(map_coord_err)
        })
        .await
        .map_err(|e| StrataError::Internal(format!("coordinator worker panicked: {e}")))?
    }

    /// Commits `next_offset` for `(group_id, topic, partition)` after enforcing generation fencing.
    pub async fn commit_offset(
        &self,
        group_id: String,
        member_id: String,
        generation_id: u32,
        topic: String,
        partition: u32,
        next_offset: u64,
    ) -> Result<()> {
        let coord = Arc::clone(&self.coordinator);
        tokio::task::spawn_blocking(move || {
            let mut guard = coord
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard
                .commit_offset(
                    &group_id,
                    &member_id,
                    generation_id,
                    &topic,
                    PartitionId::new(partition),
                    EventOffset::new(next_offset),
                )
                .map_err(map_coord_err)
        })
        .await
        .map_err(|e| StrataError::Internal(format!("coordinator worker panicked: {e}")))?
    }

    /// Fetches the last committed next offset for `(group_id, topic, partition)`.
    pub async fn fetch_offset(
        &self,
        group_id: String,
        topic: String,
        partition: u32,
    ) -> Result<Option<EventOffset>> {
        let coord = Arc::clone(&self.coordinator);
        tokio::task::spawn_blocking(move || {
            let guard = coord
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            Ok(guard.committed_offset(&group_id, &topic, PartitionId::new(partition)))
        })
        .await
        .map_err(|e| StrataError::Internal(format!("coordinator worker panicked: {e}")))?
    }

    fn resolve_key(&self, topic: &str, partition: u32) -> Result<PartitionKey> {
        let catalog = self
            .catalog
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(desc) = catalog.topics.get(topic) else {
            let exp = OperationalExplanation::new(
                ExplanationReason::PartitionUnavailable,
                format!("Topic '{topic}' does not exist on this broker"),
            )
            .with_action("Create the topic first via CreateTopic or stratactl topic create");
            return Err(StrataError::InvalidConfig {
                message: format!("topic '{topic}' not found"),
                explanation: Some(Box::new(exp)),
            });
        };
        if partition >= desc.partitions {
            let exp = OperationalExplanation::new(
                ExplanationReason::PartitionUnavailable,
                format!(
                    "Partition {partition} out of range for topic '{topic}' (has {} partitions)",
                    desc.partitions
                ),
            );
            return Err(StrataError::InvalidConfig {
                message: format!("partition {partition} not found for topic '{topic}'"),
                explanation: Some(Box::new(exp)),
            });
        }
        Ok((desc.topic_id, PartitionId::new(partition)))
    }

    fn resolve_log(&self, topic: &str, partition: u32) -> Result<Arc<Mutex<PartitionLog>>> {
        let key = self.resolve_key(topic, partition)?;
        let parts = self
            .partitions
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        parts
            .get(&key)
            .map(|slot| Arc::clone(&slot.log))
            .ok_or_else(|| {
                StrataError::Internal(format!("partition handle missing for {topic}[{partition}]"))
            })
    }

    fn resolve_writer(&self, topic: &str, partition: u32) -> Result<Arc<GroupCommitWriter>> {
        let key = self.resolve_key(topic, partition)?;
        let parts = self
            .partitions
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        parts
            .get(&key)
            .map(|slot| Arc::clone(&slot.writer))
            .ok_or_else(|| {
                StrataError::Internal(format!("partition writer missing for {topic}[{partition}]"))
            })
    }
}

const fn group_commit_cfg(cfg: &StrataConfig) -> GroupCommitConfig {
    match cfg.storage.durability_mode {
        DurabilityMode::BoundedGroupCommit => GroupCommitConfig {
            max_wait: Duration::from_micros(cfg.storage.group_commit_max_wait_us),
            sync: true,
        },
        DurabilityMode::StrictSync => GroupCommitConfig {
            max_wait: Duration::ZERO,
            sync: true,
        },
        DurabilityMode::UnsafeDevOnly => GroupCommitConfig {
            max_wait: Duration::ZERO,
            sync: false,
        },
    }
}

fn partition_dir(data_dir: &Path, topic_id: TopicId, partition_id: PartitionId) -> PathBuf {
    data_dir
        .join("partitions")
        .join(format!("{topic_id}_p{}", partition_id.as_u32()))
}

fn build_partition_cfg(
    cfg: &StrataConfig,
    cluster_id: ClusterId,
    topic_id: TopicId,
    partition_id: PartitionId,
) -> PartitionLogConfig {
    let max_frame = usize::try_from(cfg.network.max_frame_bytes).unwrap_or(16 * 1024 * 1024);
    PartitionLogConfig {
        cluster_id,
        topic_id,
        partition_id,
        segment_max_bytes: cfg.storage.segment_max_bytes,
        index_interval_bytes: cfg.storage.index_interval_bytes,
        max_frame_bytes: max_frame,
        max_decompressed_bytes: max_frame,
    }
}

fn map_coord_err(err: CoordinatorError) -> StrataError {
    match err {
        CoordinatorError::StaleGeneration { explanation, .. } => StrataError::InvalidConfig {
            message: explanation.summary.clone(),
            explanation: Some(explanation),
        },
        CoordinatorError::ActiveGroupResetBlocked { explanation, .. } => {
            StrataError::InvalidConfig {
                message: explanation.summary.clone(),
                explanation: Some(explanation),
            }
        }
        CoordinatorError::UnknownMember { .. } | CoordinatorError::UnauthorizedPartition { .. } => {
            StrataError::InvalidConfig {
                message: err.to_string(),
                explanation: None,
            }
        }
        CoordinatorError::Persistence(msg) => StrataError::Internal(msg),
    }
}

fn current_epoch_ms() -> i64 {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(dur.as_millis()).unwrap_or(i64::MAX)
}
