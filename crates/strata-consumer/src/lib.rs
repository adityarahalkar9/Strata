//! Asynchronous Rust consumer SDK for Strata.
//!
//! Supports explicit partition assignment, offset seeking, pause/resume, long-polling,
//! and real-time consumer lag calculation.

use std::time::{Duration, Instant};

use strata_client::{ClientResult, StrataClient};
use strata_core::{EventOffset, PartitionId};
use strata_protocol::{FetchRequest, FetchedRecord};

/// Asynchronous partition-assigned consumer with offset tracking and long-polling.
pub struct StrataConsumer {
    client: StrataClient,
    topic: String,
    partition: PartitionId,
    next_offset: EventOffset,
    paused: bool,
    poll_interval: Duration,
}

impl StrataConsumer {
    /// Creates a consumer assigned to `(topic, partition)` starting at `EventOffset::ZERO`.
    #[must_use]
    pub fn assign(client: StrataClient, topic: impl Into<String>, partition: PartitionId) -> Self {
        Self {
            client,
            topic: topic.into(),
            partition,
            next_offset: EventOffset::ZERO,
            paused: false,
            poll_interval: Duration::from_millis(20),
        }
    }

    /// Returns the next logical offset this consumer will fetch.
    #[must_use]
    pub const fn position(&self) -> EventOffset {
        self.next_offset
    }

    /// Seeks the consumer to an explicit logical offset.
    pub fn seek(&mut self, offset: EventOffset) {
        self.next_offset = offset;
    }

    /// Seeks the consumer to the earliest retained offset on the assigned partition.
    pub async fn seek_to_beginning(&mut self) -> ClientResult<EventOffset> {
        let (earliest, _) = self
            .client
            .list_offsets(&self.topic, self.partition.as_u32())
            .await?;
        self.next_offset = earliest;
        Ok(earliest)
    }

    /// Seeks the consumer to the latest (high-watermark) offset on the assigned partition.
    pub async fn seek_to_end(&mut self) -> ClientResult<EventOffset> {
        let (_, latest) = self
            .client
            .list_offsets(&self.topic, self.partition.as_u32())
            .await?;
        self.next_offset = latest;
        Ok(latest)
    }

    /// Pauses fetching (`poll` will return empty without issuing network RPCs).
    pub fn pause(&mut self) {
        self.paused = true;
    }

    /// Resumes fetching after [`Self::pause`].
    pub fn resume(&mut self) {
        self.paused = false;
    }

    /// Returns `true` if the consumer is currently paused.
    #[must_use]
    pub const fn is_paused(&self) -> bool {
        self.paused
    }

    /// Computes current consumer lag (`high_watermark.saturating_sub(next_offset)`).
    pub async fn lag(&self) -> ClientResult<u64> {
        let (_, latest) = self
            .client
            .list_offsets(&self.topic, self.partition.as_u32())
            .await?;
        Ok(latest.as_u64().saturating_sub(self.next_offset.as_u64()))
    }

    /// Polls up to `max_records` events, long-polling up to `wait_timeout` if currently caught up.
    pub async fn poll(
        &mut self,
        max_records: u32,
        wait_timeout: Duration,
    ) -> ClientResult<Vec<FetchedRecord>> {
        if self.paused || max_records == 0 {
            return Ok(Vec::new());
        }

        let deadline = Instant::now() + wait_timeout;
        loop {
            let resp = self
                .client
                .fetch_raw(&FetchRequest {
                    topic: self.topic.clone(),
                    partition: self.partition.as_u32(),
                    start_offset: self.next_offset.as_u64(),
                    max_records,
                })
                .await?;

            if let Some(last) = resp.records.last() {
                self.next_offset = EventOffset::new(last.offset.saturating_add(1));
                return Ok(resp.records);
            }

            if Instant::now() >= deadline {
                return Ok(Vec::new());
            }
            tokio::time::sleep(self.poll_interval).await;
        }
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
    use strata_producer::{PartitionStrategy, ProducerConfig, StrataProducer};
    use strata_testkit::TestWorkspace;

    use super::*;

    const DEV_TOML: &str = include_str!("../../../configs/dev-single-node.toml");

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn producer_and_consumer_sdks_work_end_to_end() {
        let ws = TestWorkspace::new("sdk-e2e").unwrap();
        let mut cfg = parse_and_validate(DEV_TOML, |_| None).unwrap();
        cfg.broker.data_dir = ws.path().to_path_buf();

        let engine = Arc::new(BrokerEngine::open(cfg).unwrap());
        let server = TcpServer::bind_and_serve(
            "127.0.0.1:0".parse().unwrap(),
            ServerConfig {
                max_frame_bytes: 4 * 1024 * 1024,
                max_connections: 32,
                max_in_flight_per_conn: 64,
                budget_acquire_timeout: Duration::from_millis(100),
                network_budget: ResourceBudget::new("sdk_net", 4 * 1024 * 1024).unwrap(),
            },
            Arc::new(BrokerHandler::new(Arc::clone(&engine))),
        )
        .await
        .unwrap();

        let client = StrataClient::connect(server.local_addr(), StrataClientConfig::default())
            .await
            .unwrap();
        client.create_topic("orders", 3, 1).await.unwrap();

        let producer = StrataProducer::new(
            client.clone(),
            ProducerConfig {
                partition_strategy: PartitionStrategy::Fixed(1),
                ..ProducerConfig::default()
            },
        );
        let r1 = producer.send("orders", "ord-1", "paid").await.unwrap();
        let r2 = producer.send("orders", "ord-2", "shipped").await.unwrap();
        assert_eq!(r1.base_offset, EventOffset::new(0));
        assert_eq!(r2.base_offset, EventOffset::new(1));

        let mut consumer = StrataConsumer::assign(client.clone(), "orders", PartitionId::new(1));
        assert_eq!(consumer.lag().await.unwrap(), 2);

        // Paused consumer returns empty without advancing position.
        consumer.pause();
        assert_eq!(
            consumer
                .poll(10, Duration::from_millis(10))
                .await
                .unwrap()
                .len(),
            0
        );
        consumer.resume();

        let batch = consumer.poll(10, Duration::from_millis(50)).await.unwrap();
        assert_eq!(batch.len(), 2);
        assert_eq!(batch[0].value, Bytes::from_static(b"paid"));
        assert_eq!(batch[1].value, Bytes::from_static(b"shipped"));
        assert_eq!(consumer.lag().await.unwrap(), 0);

        // Seek back to beginning and replay.
        consumer.seek_to_beginning().await.unwrap();
        let replayed = consumer.poll(1, Duration::from_millis(50)).await.unwrap();
        assert_eq!(replayed.len(), 1);
        assert_eq!(replayed[0].offset, 0);

        server.abort();
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn coordinated_consumer_group_rebalances_fences_and_commits_over_tcp() {
        let ws = TestWorkspace::new("sdk-group-e2e").unwrap();
        let mut cfg = parse_and_validate(DEV_TOML, |_| None).unwrap();
        cfg.broker.data_dir = ws.path().to_path_buf();

        let engine = Arc::new(BrokerEngine::open(cfg).unwrap());
        let server = TcpServer::bind_and_serve(
            "127.0.0.1:0".parse().unwrap(),
            ServerConfig {
                max_frame_bytes: 4 * 1024 * 1024,
                max_connections: 32,
                max_in_flight_per_conn: 64,
                budget_acquire_timeout: Duration::from_millis(100),
                network_budget: ResourceBudget::new("group_net", 4 * 1024 * 1024).unwrap(),
            },
            Arc::new(BrokerHandler::new(Arc::clone(&engine))),
        )
        .await
        .unwrap();

        let c1 = StrataClient::connect(server.local_addr(), StrataClientConfig::default())
            .await
            .unwrap();
        let c2 = StrataClient::connect(server.local_addr(), StrataClientConfig::default())
            .await
            .unwrap();
        c1.create_topic("events", 4, 1).await.unwrap();

        let j1 = c1
            .join_group("analytics", "member-a", vec!["events".to_owned()])
            .await
            .unwrap();
        assert_eq!(j1.generation_id, 1);
        assert_eq!(j1.assignments.len(), 4);

        let j2 = c2
            .join_group("analytics", "member-b", vec!["events".to_owned()])
            .await
            .unwrap();
        assert_eq!(j2.generation_id, 2);
        assert_eq!(j2.assignments.len(), 2);

        // Stale generation 1 commit from member-a must be fenced with an OperationalExplanation.
        let fenced = c1
            .commit_offset("analytics", "member-a", 1, "events", 0, EventOffset::new(5))
            .await
            .unwrap_err();
        assert!(matches!(
            fenced,
            strata_client::ClientError::Broker {
                explanation: Some(_),
                ..
            }
        ));

        // Current generation 2 commit succeeds and round-trips via fetch_offset.
        let owned_part = j2.assignments[0].partition;
        c2.commit_offset(
            "analytics",
            "member-b",
            2,
            "events",
            owned_part,
            EventOffset::new(42),
        )
        .await
        .unwrap();
        let fetched = c2
            .fetch_offset("analytics", "events", owned_part)
            .await
            .unwrap();
        assert_eq!(fetched, Some(EventOffset::new(42)));

        server.abort();
    }
}
