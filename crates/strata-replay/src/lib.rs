//! Safe, bounded, rate-limited event replay isolated from live production consumer groups.
//!
//! Replay sessions are strictly isolated by enforcing a `replay-` group prefix, prohibiting
//! in-place self-replay onto the identical `(topic, partition)` without explicit separation,
//! and bounding both offset/timestamp windows and replay throughput.

use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use strata_client::{ClientError, StrataClient};
use strata_protocol::{FetchRequest, ProduceRecord, ProduceRequest};
use thiserror::Error;

/// Mandatory prefix for replay group identifiers to guarantee isolation from live consumer groups.
pub const REPLAY_GROUP_PREFIX: &str = "replay-";

/// Convenience result alias for replay operations.
pub type ReplayResult<T> = std::result::Result<T, ReplayError>;

/// Errors returned by [`ReplayEngine`] validation or execution.
#[derive(Debug, Error)]
pub enum ReplayError {
    /// Replay configuration violated a safety invariant.
    #[error("replay safety violation: {0}")]
    SafetyViolation(String),

    /// Underlying broker client error.
    #[error("client error: {0}")]
    Client(#[from] ClientError),
}

/// Configuration for a bounded, production-isolated event replay job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayConfig {
    /// Isolated replay session/group identifier (must begin with `replay-`).
    pub replay_group_id: String,
    /// Source topic to read historical events from.
    pub source_topic: String,
    /// Source partition index.
    pub source_partition: u32,
    /// Destination topic for replayed events (must differ from source if same partition).
    pub target_topic: String,
    /// Destination partition index.
    pub target_partition: u32,
    /// Inclusive starting logical offset.
    pub start_offset: u64,
    /// Exclusive ending logical offset (`None` replays up to current high watermark).
    pub end_offset_exclusive: Option<u64>,
    /// Optional inclusive minimum broker timestamp filter (UTC epoch ms).
    pub min_timestamp_ms: Option<i64>,
    /// Optional inclusive maximum broker timestamp filter (UTC epoch ms).
    pub max_timestamp_ms: Option<i64>,
    /// Maximum records fetched per broker RPC batch.
    pub batch_size: u32,
    /// Maximum events replayed per second (`0` disables pacing).
    pub max_events_per_sec: u32,
    /// When `true`, scans and counts matching events without writing to the target topic.
    pub dry_run: bool,
}

impl ReplayConfig {
    /// Validates all replay safety invariants prior to execution.
    pub fn validate(&self) -> ReplayResult<()> {
        if !self.replay_group_id.starts_with(REPLAY_GROUP_PREFIX)
            || self.replay_group_id.len() <= REPLAY_GROUP_PREFIX.len()
        {
            return Err(ReplayError::SafetyViolation(format!(
                "replay_group_id '{}' must start with '{REPLAY_GROUP_PREFIX}' to isolate from live consumer groups",
                self.replay_group_id
            )));
        }
        if self.source_topic == self.target_topic && self.source_partition == self.target_partition
        {
            return Err(ReplayError::SafetyViolation(
                "cannot replay a partition directly onto itself (risk of infinite amplification)"
                    .to_owned(),
            ));
        }
        if let Some(end) = self.end_offset_exclusive
            && end < self.start_offset
        {
            return Err(ReplayError::SafetyViolation(format!(
                "end_offset_exclusive ({end}) must be >= start_offset ({})",
                self.start_offset
            )));
        }
        if self.batch_size == 0 {
            return Err(ReplayError::SafetyViolation(
                "batch_size must be at least 1".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Summary metrics emitted when a replay job finishes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayReport {
    /// Replay session identifier.
    pub replay_group_id: String,
    /// Total records scanned from source.
    pub scanned_records: u64,
    /// Records matching offset and timestamp bounds that were replayed (or matched in dry-run).
    pub replayed_records: u64,
    /// Records skipped due to timestamp bounds.
    pub skipped_records: u64,
    /// Whether this run was a non-mutating dry run.
    pub dry_run: bool,
    /// Total elapsed wall-clock duration in milliseconds.
    pub elapsed_ms: u64,
}

/// Safe event replay executor backed by [`StrataClient`].
pub struct ReplayEngine {
    client: StrataClient,
}

impl ReplayEngine {
    /// Creates a new [`ReplayEngine`] bound to an active [`StrataClient`].
    #[must_use]
    pub const fn new(client: StrataClient) -> Self {
        Self { client }
    }

    /// Executes a validated replay job and returns its [`ReplayReport`].
    pub async fn run(&self, cfg: &ReplayConfig) -> ReplayResult<ReplayReport> {
        cfg.validate()?;
        let started = Instant::now();
        let (_earliest, latest) = self
            .client
            .list_offsets(&cfg.source_topic, cfg.source_partition)
            .await?;
        let stop_offset = cfg
            .end_offset_exclusive
            .map_or(latest.as_u64(), |end| end.min(latest.as_u64()));

        let mut cursor = cfg.start_offset;
        let mut scanned = 0_u64;
        let mut replayed = 0_u64;
        let mut skipped = 0_u64;

        while cursor < stop_offset {
            let remaining = stop_offset.saturating_sub(cursor);
            let limit =
                u32::try_from(remaining.min(u64::from(cfg.batch_size))).unwrap_or(cfg.batch_size);
            let resp = self
                .client
                .fetch_raw(&FetchRequest {
                    topic: cfg.source_topic.clone(),
                    partition: cfg.source_partition,
                    start_offset: cursor,
                    max_records: limit,
                })
                .await?;

            if resp.records.is_empty() {
                break;
            }

            let mut to_write = Vec::new();
            for rec in resp.records {
                scanned = scanned.saturating_add(1);
                cursor = rec.offset.saturating_add(1);
                if matches_time_bounds(rec.broker_timestamp_ms, cfg) {
                    to_write.push(ProduceRecord {
                        key: rec.key,
                        value: rec.value,
                        timestamp_ms: rec.broker_timestamp_ms,
                    });
                } else {
                    skipped = skipped.saturating_add(1);
                }
            }

            if !to_write.is_empty() {
                let batch_count = u64::try_from(to_write.len()).unwrap_or(0);
                if !cfg.dry_run {
                    let _ = self
                        .client
                        .produce_raw(&ProduceRequest {
                            topic: cfg.target_topic.clone(),
                            partition: cfg.target_partition,
                            producer_id: 0,
                            producer_epoch: 0,
                            base_sequence: 0,
                            records: to_write,
                        })
                        .await?;
                }
                replayed = replayed.saturating_add(batch_count);
                apply_rate_limit(cfg.max_events_per_sec, batch_count).await;
            }
        }

        let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        Ok(ReplayReport {
            replay_group_id: cfg.replay_group_id.clone(),
            scanned_records: scanned,
            replayed_records: replayed,
            skipped_records: skipped,
            dry_run: cfg.dry_run,
            elapsed_ms,
        })
    }
}

fn matches_time_bounds(ts_ms: i64, cfg: &ReplayConfig) -> bool {
    if let Some(min_ts) = cfg.min_timestamp_ms
        && ts_ms < min_ts
    {
        return false;
    }
    if let Some(max_ts) = cfg.max_timestamp_ms
        && ts_ms > max_ts
    {
        return false;
    }
    true
}

async fn apply_rate_limit(max_per_sec: u32, batch_count: u64) {
    if max_per_sec == 0 || batch_count == 0 {
        return;
    }
    let delay_ms = batch_count.saturating_mul(1000) / u64::from(max_per_sec);
    if delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use strata_broker::{BrokerEngine, BrokerHandler};
    use strata_client::StrataClientConfig;
    use strata_config::parse_and_validate;
    use strata_core::ResourceBudget;
    use strata_network::{ServerConfig, TcpServer};
    use strata_testkit::TestWorkspace;

    use super::*;

    const DEV_TOML: &str = include_str!("../../../configs/dev-single-node.toml");

    #[test]
    fn replay_config_rejects_live_group_id_and_self_replay() {
        let mut cfg = ReplayConfig {
            replay_group_id: "billing-prod".to_owned(),
            source_topic: "orders".to_owned(),
            source_partition: 0,
            target_topic: "orders-replay".to_owned(),
            target_partition: 0,
            start_offset: 0,
            end_offset_exclusive: Some(10),
            min_timestamp_ms: None,
            max_timestamp_ms: None,
            batch_size: 16,
            max_events_per_sec: 0,
            dry_run: false,
        };
        assert!(matches!(
            cfg.validate(),
            Err(ReplayError::SafetyViolation(_))
        ));

        "replay-audit-1".clone_into(&mut cfg.replay_group_id);
        "orders".clone_into(&mut cfg.target_topic);
        assert!(matches!(
            cfg.validate(),
            Err(ReplayError::SafetyViolation(_))
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn end_to_end_isolated_replay_and_dry_run() {
        let ws = TestWorkspace::new("replay-e2e").unwrap();
        let mut bcfg = parse_and_validate(DEV_TOML, |_| None).unwrap();
        bcfg.broker.data_dir = ws.path().to_path_buf();

        let broker_engine = Arc::new(BrokerEngine::open(bcfg).unwrap());
        let server = TcpServer::bind_and_serve(
            "127.0.0.1:0".parse().unwrap(),
            ServerConfig {
                max_frame_bytes: 4 * 1024 * 1024,
                max_connections: 32,
                max_in_flight_per_conn: 64,
                budget_acquire_timeout: Duration::from_millis(100),
                network_budget: ResourceBudget::new("replay_net", 4 * 1024 * 1024).unwrap(),
            },
            Arc::new(BrokerHandler::new(Arc::clone(&broker_engine))),
        )
        .await
        .unwrap();

        let client = StrataClient::connect(server.local_addr(), StrataClientConfig::default())
            .await
            .unwrap();
        client.create_topic("orders", 1, 1).await.unwrap();
        client.create_topic("orders-replay", 1, 1).await.unwrap();

        for i in 0..5_u32 {
            client
                .produce_raw(&ProduceRequest {
                    topic: "orders".to_owned(),
                    partition: 0,
                    producer_id: 0,
                    producer_epoch: 0,
                    base_sequence: 0,
                    records: vec![ProduceRecord {
                        key: Bytes::from(format!("k-{i}")),
                        value: Bytes::from(format!("v-{i}")),
                        timestamp_ms: 1_700_000_000_000,
                    }],
                })
                .await
                .unwrap();
        }

        let engine = ReplayEngine::new(client.clone());
        let dry_cfg = ReplayConfig {
            replay_group_id: "replay-check".to_owned(),
            source_topic: "orders".to_owned(),
            source_partition: 0,
            target_topic: "orders-replay".to_owned(),
            target_partition: 0,
            start_offset: 1,
            end_offset_exclusive: Some(4),
            min_timestamp_ms: None,
            max_timestamp_ms: None,
            batch_size: 2,
            max_events_per_sec: 0,
            dry_run: true,
        };
        let dry_rep = engine.run(&dry_cfg).await.unwrap();
        assert_eq!(dry_rep.replayed_records, 3);
        let (_, target_latest) = client.list_offsets("orders-replay", 0).await.unwrap();
        assert_eq!(target_latest.as_u64(), 0);

        let mut live_cfg = dry_cfg;
        live_cfg.dry_run = false;
        let live_rep = engine.run(&live_cfg).await.unwrap();
        assert_eq!(live_rep.replayed_records, 3);

        let fetched = client
            .fetch_raw(&FetchRequest {
                topic: "orders-replay".to_owned(),
                partition: 0,
                start_offset: 0,
                max_records: 10,
            })
            .await
            .unwrap();
        assert_eq!(fetched.records.len(), 3);
        assert_eq!(fetched.records[0].value, Bytes::from_static(b"v-1"));
        assert_eq!(fetched.records[2].value, Bytes::from_static(b"v-3"));

        server.abort();
    }
}
