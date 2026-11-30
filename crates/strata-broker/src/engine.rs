//! Core broker engine managing durable partitions, crash recovery, and non-blocking I/O dispatch.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use strata_config::{DurabilityMode, StrataConfig};
use strata_core::{
    BrokerId, ClusterId, EventOffset, ExplanationReason, OperationalExplanation, PartitionId,
    ProducerEpoch, ProducerId, RaftLogIndex, Result, StrataError, TopicId,
};
use strata_protocol::{FetchedRecord, ProduceRecord};
use strata_storage::{
    CompressionCodec, EventRecord, PartitionLog, PartitionLogConfig, RecordBatch,
    recover_partition,
};
use tracing::info;

use crate::catalog::{TopicCatalog, TopicDescriptor};

/// Acknowledgement returned after durably appending a record batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProduceAck {
    /// First logical offset assigned to the appended batch.
    pub base_offset: EventOffset,
    /// Partition high-watermark (next logical offset).
    pub high_watermark: EventOffset,
}

type PartitionKey = (TopicId, PartitionId);

/// Thread-safe broker storage engine executing all disk I/O off Tokio reactor threads.
pub struct BrokerEngine {
    cfg: StrataConfig,
    broker_id: BrokerId,
    cluster_id: ClusterId,
    catalog: RwLock<TopicCatalog>,
    partitions: RwLock<HashMap<PartitionKey, Arc<Mutex<PartitionLog>>>>,
}

impl BrokerEngine {
    /// Opens the broker data directory, recovers all existing partitions, and initializes the engine.
    pub fn open(cfg: StrataConfig) -> Result<Self> {
        cfg.validate()?;
        let broker_id = BrokerId::new(cfg.broker.broker_id)?;
        let catalog = TopicCatalog::load_or_init(&cfg.broker.data_dir)?;
        let cluster_id = catalog.cluster_id;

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
                let log = PartitionLog::open(&pdir, pcfg).map_err(StrataError::from)?;
                partitions.insert((desc.topic_id, partition_id), Arc::new(Mutex::new(log)));
            }
        }

        Ok(Self {
            cfg,
            broker_id,
            cluster_id,
            catalog: RwLock::new(catalog),
            partitions: RwLock::new(partitions),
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

        let mut new_logs = Vec::with_capacity(partition_count as usize);
        for pid in 0..partition_count {
            let partition_id = PartitionId::new(pid);
            let pdir = partition_dir(&self.cfg.broker.data_dir, topic_id, partition_id);
            let pcfg = build_partition_cfg(&self.cfg, self.cluster_id, topic_id, partition_id);
            let log = PartitionLog::open(&pdir, pcfg).map_err(StrataError::from)?;
            new_logs.push((partition_id, Arc::new(Mutex::new(log))));
        }

        catalog.topics.insert(name.to_owned(), desc.clone());
        catalog.save_atomic(&self.cfg.broker.data_dir)?;

        let mut parts = self
            .partitions
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (pid, log) in new_logs {
            parts.insert((topic_id, pid), log);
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
            parts.remove(&(desc.topic_id, partition_id));
            let pdir = partition_dir(&self.cfg.broker.data_dir, desc.topic_id, partition_id);
            let _ = fs::remove_dir_all(pdir);
        }
        Ok(true)
    }

    /// Appends records to `(topic, partition)` on a dedicated blocking worker thread.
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

        let log_arc = self.resolve_partition(topic, partition)?;
        let sync = self.cfg.storage.durability_mode != DurabilityMode::UnsafeDevOnly;
        let now_ms = current_epoch_ms();

        tokio::task::spawn_blocking(move || {
            let mut log = log_arc
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let base_offset = log.next_offset();
            let event_records: Vec<EventRecord> = records
                .into_iter()
                .enumerate()
                .map(|(idx, r)| EventRecord {
                    offset_delta: u32::try_from(idx).unwrap_or(u32::MAX),
                    timestamp_delta_ms: r.timestamp_ms.saturating_sub(now_ms),
                    key: r.key,
                    headers: Vec::new(),
                    value: r.value,
                })
                .collect();

            let next_raft_idx = log
                .manifest()
                .last_applied_raft_index
                .as_u64()
                .saturating_add(1);
            let batch = RecordBatch {
                base_offset,
                raft_log_index: RaftLogIndex::new(next_raft_idx),
                raft_term: 1,
                broker_timestamp_ms: now_ms,
                producer_id: ProducerId::new(producer_id),
                producer_epoch: ProducerEpoch::new(producer_epoch),
                base_sequence,
                compression: CompressionCodec::None,
                records: event_records,
            };

            log.append_batch(&batch, sync).map_err(StrataError::from)?;
            Ok(ProduceAck {
                base_offset,
                high_watermark: log.next_offset(),
            })
        })
        .await
        .map_err(|e| StrataError::Internal(format!("storage worker panicked: {e}")))?
    }

    /// Fetches up to `max_records` starting at `start_offset` on a blocking worker thread.
    pub async fn fetch(
        &self,
        topic: &str,
        partition: u32,
        start_offset: u64,
        max_records: u32,
    ) -> Result<(EventOffset, Vec<FetchedRecord>)> {
        let log_arc = self.resolve_partition(topic, partition)?;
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
        let log_arc = self.resolve_partition(topic, partition)?;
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

    fn resolve_partition(&self, topic: &str, partition: u32) -> Result<Arc<Mutex<PartitionLog>>> {
        let topic_id = {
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
            desc.topic_id
        };

        let parts = self
            .partitions
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        parts
            .get(&(topic_id, PartitionId::new(partition)))
            .map(Arc::clone)
            .ok_or_else(|| {
                StrataError::Internal(format!("partition handle missing for {topic}[{partition}]"))
            })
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

fn current_epoch_ms() -> i64 {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(dur.as_millis()).unwrap_or(i64::MAX)
}
