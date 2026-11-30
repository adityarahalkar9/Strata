//! Asynchronous Rust producer SDK for Strata.
//!
//! Supports key-hashed, round-robin, and fixed partition routing, cluster metadata caching,
//! monotonic sequence tracking, and bounded exponential backoff retries on retryable errors.

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use strata_client::{ClientError, ClientResult, StrataClient};
use strata_core::{EventOffset, PartitionId};
use strata_protocol::{ProduceRecord, ProduceRequest};

/// Strategy for selecting the target partition when producing events.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum PartitionStrategy {
    /// Deterministic FNV-1a 64-bit hash of the message key (falls back to round-robin if key is empty).
    #[default]
    KeyHash,
    /// Distributes batches evenly across partitions in round-robin order.
    RoundRobin,
    /// Always routes to a specific partition index.
    Fixed(u32),
}

/// Configuration for [`StrataProducer`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProducerConfig {
    /// Producer identity (`0` for non-idempotent publishing).
    pub producer_id: u64,
    /// Producer fencing epoch.
    pub producer_epoch: u32,
    /// Partition routing strategy.
    pub partition_strategy: PartitionStrategy,
    /// Maximum retry attempts on retryable broker/network errors.
    pub max_retries: u32,
    /// Base backoff delay between retries.
    pub retry_backoff: Duration,
}

impl Default for ProducerConfig {
    fn default() -> Self {
        Self {
            producer_id: 1,
            producer_epoch: 0,
            partition_strategy: PartitionStrategy::KeyHash,
            max_retries: 3,
            retry_backoff: Duration::from_millis(25),
        }
    }
}

/// Delivery receipt returned after the broker acknowledges a published batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeliveryReceipt {
    /// Partition that accepted the batch.
    pub partition: PartitionId,
    /// First logical event offset assigned to the batch.
    pub base_offset: EventOffset,
    /// Partition high-watermark after the append.
    pub high_watermark: EventOffset,
}

/// Asynchronous Strata producer client.
pub struct StrataProducer {
    client: StrataClient,
    cfg: ProducerConfig,
    topic_partitions: Mutex<HashMap<String, u32>>,
    rr_counter: AtomicU64,
    sequence: AtomicU32,
}

impl StrataProducer {
    /// Creates a new [`StrataProducer`] backed by an existing [`StrataClient`].
    #[must_use]
    pub fn new(client: StrataClient, cfg: ProducerConfig) -> Self {
        Self {
            client,
            cfg,
            topic_partitions: Mutex::new(HashMap::new()),
            rr_counter: AtomicU64::new(0),
            sequence: AtomicU32::new(0),
        }
    }

    /// Publishes a single event `(key, value)` to `topic`.
    pub async fn send(
        &self,
        topic: &str,
        key: impl Into<Bytes>,
        value: impl Into<Bytes>,
    ) -> ClientResult<DeliveryReceipt> {
        let rec = ProduceRecord {
            key: key.into(),
            value: value.into(),
            timestamp_ms: current_epoch_ms(),
        };
        self.send_batch(topic, vec![rec]).await
    }

    /// Publishes a non-empty batch of records to a single selected partition of `topic`.
    pub async fn send_batch(
        &self,
        topic: &str,
        records: Vec<ProduceRecord>,
    ) -> ClientResult<DeliveryReceipt> {
        let partition_count = self.resolve_partition_count(topic).await?;
        let first_key = records.first().map_or(&[][..], |r| r.key.as_ref());
        let partition = self.select_partition(first_key, partition_count);
        let count_u32 = u32::try_from(records.len()).unwrap_or(1);
        let base_sequence = self.sequence.fetch_add(count_u32, Ordering::Relaxed);

        let req = ProduceRequest {
            topic: topic.to_owned(),
            partition,
            producer_id: self.cfg.producer_id,
            producer_epoch: self.cfg.producer_epoch,
            base_sequence,
            records,
        };

        let mut attempt = 0u32;
        loop {
            match self.client.produce_raw(&req).await {
                Ok(resp) => {
                    return Ok(DeliveryReceipt {
                        partition: PartitionId::new(partition),
                        base_offset: EventOffset::new(resp.base_offset),
                        high_watermark: EventOffset::new(resp.high_watermark),
                    });
                }
                Err(err) if err.retryable() && attempt < self.cfg.max_retries => {
                    attempt += 1;
                    let delay = self
                        .cfg
                        .retry_backoff
                        .saturating_mul(1u32 << attempt.min(6));
                    tokio::time::sleep(delay).await;
                }
                Err(err) => return Err(err),
            }
        }
    }

    /// Refreshes the cached topic partition map from cluster metadata.
    pub async fn refresh_metadata(&self) -> ClientResult<()> {
        let meta = self.client.fetch_metadata().await?;
        let mut cache = self
            .topic_partitions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        cache.clear();
        for t in meta.topics {
            cache.insert(t.name, t.partitions);
        }
        Ok(())
    }

    async fn resolve_partition_count(&self, topic: &str) -> ClientResult<u32> {
        if let Some(&count) = self
            .topic_partitions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(topic)
        {
            return Ok(count);
        }

        self.refresh_metadata().await?;
        let count = self
            .topic_partitions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(topic)
            .copied();

        count.ok_or_else(|| ClientError::Broker {
            code: "topic_not_found".to_owned(),
            retryable: false,
            message: format!("topic '{topic}' not found in cluster metadata"),
            explanation: None,
        })
    }

    fn select_partition(&self, key: &[u8], partition_count: u32) -> u32 {
        let count = u64::from(partition_count.max(1));
        match self.cfg.partition_strategy {
            PartitionStrategy::Fixed(p) => p % partition_count.max(1),
            PartitionStrategy::RoundRobin => {
                let next = self.rr_counter.fetch_add(1, Ordering::Relaxed);
                u32::try_from(next % count).unwrap_or(0)
            }
            PartitionStrategy::KeyHash => {
                if key.is_empty() {
                    let next = self.rr_counter.fetch_add(1, Ordering::Relaxed);
                    u32::try_from(next % count).unwrap_or(0)
                } else {
                    u32::try_from(fnv1a_64(key) % count).unwrap_or(0)
                }
            }
        }
    }
}

/// Deterministic 64-bit FNV-1a hash used for cross-platform stable key partitioning.
#[must_use]
pub fn fnv1a_64(bytes: &[u8]) -> u64 {
    const OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0100_0000_01b3;

    let mut hash = OFFSET_BASIS;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(PRIME);
    }
    hash
}

fn current_epoch_ms() -> i64 {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(dur.as_millis()).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fnv1a_hash_is_deterministic() {
        assert_eq!(fnv1a_64(b"device-42"), fnv1a_64(b"device-42"));
        assert_ne!(fnv1a_64(b"device-42"), fnv1a_64(b"device-43"));
    }
}
