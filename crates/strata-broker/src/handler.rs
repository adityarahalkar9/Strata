//! Wire protocol RPC router bridging `strata-network` to `BrokerEngine`.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use prost::Message;
use strata_core::StrataError;
use strata_network::FrameHandler;
use strata_protocol::{
    ClusterMetadataResponse, CommitOffsetRequest, CommitOffsetResponse, CreateTopicRequest,
    CreateTopicResponse, DeleteTopicRequest, DeleteTopicResponse, ErrorEnvelope,
    FetchOffsetRequest, FetchOffsetResponse, FetchRequest, FetchResponse, Frame, HandshakeRequest,
    HandshakeResponse, HeartbeatRequest, HeartbeatResponse, JoinGroupRequest, JoinGroupResponse,
    ListOffsetsRequest, ListOffsetsResponse, Opcode, PROTOCOL_VERSION_V1, PartitionAssignment,
    ProduceRequest, ProduceResponse, TopicMetadata,
};

use crate::engine::BrokerEngine;

/// Implements [`FrameHandler`] for a running [`BrokerEngine`].
pub struct BrokerHandler {
    engine: Arc<BrokerEngine>,
}

impl BrokerHandler {
    /// Wraps a [`BrokerEngine`] in a wire protocol handler.
    #[must_use]
    pub const fn new(engine: Arc<BrokerEngine>) -> Self {
        Self { engine }
    }

    async fn dispatch(&self, request: Frame) -> Frame {
        let corr = request.header.correlation_id;
        let op = request.header.opcode;
        let body = request.payload.as_ref();

        match op {
            Opcode::Handshake => self.handle_handshake(corr, body),
            Opcode::Heartbeat => handle_heartbeat(corr, body),
            Opcode::FetchClusterMetadata => self.handle_metadata(corr),
            Opcode::CreateTopic => self.handle_create_topic(corr, body),
            Opcode::DeleteTopic => self.handle_delete_topic(corr, body),
            Opcode::Produce => self.handle_produce(corr, body).await,
            Opcode::Fetch => self.handle_fetch(corr, body).await,
            Opcode::ListOffsets => self.handle_list_offsets(corr, body).await,
            Opcode::JoinGroup => self.handle_join_group(corr, body).await,
            Opcode::CommitOffset => self.handle_commit_offset(corr, body).await,
            Opcode::FetchOffset => self.handle_fetch_offset(corr, body).await,
            Opcode::Goodbye
            | Opcode::ExplainState
            | Opcode::RaftAppendEntries
            | Opcode::RaftVote
            | Opcode::RaftInstallSnapshot => err_frame(
                op,
                corr,
                "unsupported_opcode",
                false,
                "opcode not yet implemented in single-node broker",
                None,
            ),
        }
    }

    fn handle_handshake(&self, corr: u64, body: &[u8]) -> Frame {
        let Ok(req) = HandshakeRequest::decode(body) else {
            return decode_err(Opcode::Handshake, corr);
        };
        let v1 = u32::from(PROTOCOL_VERSION_V1);
        if req.min_protocol_version > v1 || req.max_protocol_version < v1 {
            return err_frame(
                Opcode::Handshake,
                corr,
                "unsupported_version",
                false,
                "client protocol version range does not include v1",
                None,
            );
        }
        let cfg = self.engine.config();
        let resp = HandshakeResponse {
            negotiated_protocol_version: v1,
            granted_capabilities: req.requested_capabilities,
            max_frame_bytes: cfg.network.max_frame_bytes,
            max_in_flight_requests: cfg.network.max_in_flight_requests,
            heartbeat_interval_ms: 5000,
            cluster_id: self.engine.cluster_id().to_string(),
            broker_id: self.engine.broker_id().as_u64(),
        };
        Frame::response(Opcode::Handshake, corr, Bytes::from(resp.encode_to_vec()))
    }

    fn handle_metadata(&self, corr: u64) -> Frame {
        let topics = self
            .engine
            .list_topics()
            .into_iter()
            .map(|t| TopicMetadata {
                topic_id: t.topic_id.to_string(),
                name: t.name,
                partitions: t.partitions,
            })
            .collect();
        let resp = ClusterMetadataResponse {
            cluster_id: self.engine.cluster_id().to_string(),
            broker_id: self.engine.broker_id().as_u64(),
            topics,
        };
        Frame::response(
            Opcode::FetchClusterMetadata,
            corr,
            Bytes::from(resp.encode_to_vec()),
        )
    }

    fn handle_create_topic(&self, corr: u64, body: &[u8]) -> Frame {
        let Ok(req) = CreateTopicRequest::decode(body) else {
            return decode_err(Opcode::CreateTopic, corr);
        };
        match self.engine.create_topic(&req.topic, req.partitions) {
            Ok(desc) => {
                let resp = CreateTopicResponse {
                    topic_id: desc.topic_id.to_string(),
                    topic: desc.name,
                    partitions: desc.partitions,
                };
                Frame::response(Opcode::CreateTopic, corr, Bytes::from(resp.encode_to_vec()))
            }
            Err(err) => strata_err_frame(Opcode::CreateTopic, corr, &err),
        }
    }

    fn handle_delete_topic(&self, corr: u64, body: &[u8]) -> Frame {
        let Ok(req) = DeleteTopicRequest::decode(body) else {
            return decode_err(Opcode::DeleteTopic, corr);
        };
        match self.engine.delete_topic(&req.topic) {
            Ok(deleted) => {
                let resp = DeleteTopicResponse { deleted };
                Frame::response(Opcode::DeleteTopic, corr, Bytes::from(resp.encode_to_vec()))
            }
            Err(err) => strata_err_frame(Opcode::DeleteTopic, corr, &err),
        }
    }

    async fn handle_produce(&self, corr: u64, body: &[u8]) -> Frame {
        let Ok(req) = ProduceRequest::decode(body) else {
            return decode_err(Opcode::Produce, corr);
        };
        match self
            .engine
            .produce(
                &req.topic,
                req.partition,
                req.producer_id,
                req.producer_epoch,
                req.base_sequence,
                req.records,
            )
            .await
        {
            Ok(ack) => {
                let resp = ProduceResponse {
                    base_offset: ack.base_offset.as_u64(),
                    high_watermark: ack.high_watermark.as_u64(),
                };
                Frame::response(Opcode::Produce, corr, Bytes::from(resp.encode_to_vec()))
            }
            Err(err) => strata_err_frame(Opcode::Produce, corr, &err),
        }
    }

    async fn handle_fetch(&self, corr: u64, body: &[u8]) -> Frame {
        let Ok(req) = FetchRequest::decode(body) else {
            return decode_err(Opcode::Fetch, corr);
        };
        match self
            .engine
            .fetch(&req.topic, req.partition, req.start_offset, req.max_records)
            .await
        {
            Ok((hwm, records)) => {
                let resp = FetchResponse {
                    high_watermark: hwm.as_u64(),
                    records,
                };
                Frame::response(Opcode::Fetch, corr, Bytes::from(resp.encode_to_vec()))
            }
            Err(err) => strata_err_frame(Opcode::Fetch, corr, &err),
        }
    }

    async fn handle_list_offsets(&self, corr: u64, body: &[u8]) -> Frame {
        let Ok(req) = ListOffsetsRequest::decode(body) else {
            return decode_err(Opcode::ListOffsets, corr);
        };
        match self.engine.list_offsets(&req.topic, req.partition).await {
            Ok((earliest, latest)) => {
                let resp = ListOffsetsResponse {
                    earliest_offset: earliest.as_u64(),
                    latest_offset: latest.as_u64(),
                };
                Frame::response(Opcode::ListOffsets, corr, Bytes::from(resp.encode_to_vec()))
            }
            Err(err) => strata_err_frame(Opcode::ListOffsets, corr, &err),
        }
    }

    async fn handle_join_group(&self, corr: u64, body: &[u8]) -> Frame {
        let Ok(req) = JoinGroupRequest::decode(body) else {
            return decode_err(Opcode::JoinGroup, corr);
        };
        match self
            .engine
            .join_group(req.group_id, req.member_id, req.topics)
            .await
        {
            Ok((generation_id, assigned)) => {
                let assignments = assigned
                    .into_iter()
                    .map(|(topic, pid)| PartitionAssignment {
                        topic,
                        partition: pid.as_u32(),
                    })
                    .collect();
                let resp = JoinGroupResponse {
                    generation_id,
                    assignments,
                };
                Frame::response(Opcode::JoinGroup, corr, Bytes::from(resp.encode_to_vec()))
            }
            Err(err) => strata_err_frame(Opcode::JoinGroup, corr, &err),
        }
    }

    async fn handle_commit_offset(&self, corr: u64, body: &[u8]) -> Frame {
        let Ok(req) = CommitOffsetRequest::decode(body) else {
            return decode_err(Opcode::CommitOffset, corr);
        };
        match self
            .engine
            .commit_offset(
                req.group_id,
                req.member_id,
                req.generation_id,
                req.topic,
                req.partition,
                req.next_offset,
            )
            .await
        {
            Ok(()) => {
                let resp = CommitOffsetResponse { committed: true };
                Frame::response(
                    Opcode::CommitOffset,
                    corr,
                    Bytes::from(resp.encode_to_vec()),
                )
            }
            Err(err) => strata_err_frame(Opcode::CommitOffset, corr, &err),
        }
    }

    async fn handle_fetch_offset(&self, corr: u64, body: &[u8]) -> Frame {
        let Ok(req) = FetchOffsetRequest::decode(body) else {
            return decode_err(Opcode::FetchOffset, corr);
        };
        match self
            .engine
            .fetch_offset(req.group_id, req.topic, req.partition)
            .await
        {
            Ok(Some(offset)) => {
                let resp = FetchOffsetResponse {
                    has_offset: true,
                    next_offset: offset.as_u64(),
                };
                Frame::response(Opcode::FetchOffset, corr, Bytes::from(resp.encode_to_vec()))
            }
            Ok(None) => {
                let resp = FetchOffsetResponse {
                    has_offset: false,
                    next_offset: 0,
                };
                Frame::response(Opcode::FetchOffset, corr, Bytes::from(resp.encode_to_vec()))
            }
            Err(err) => strata_err_frame(Opcode::FetchOffset, corr, &err),
        }
    }
}

impl FrameHandler for BrokerHandler {
    fn handle(&self, request: Frame) -> Pin<Box<dyn Future<Output = Frame> + Send + '_>> {
        Box::pin(self.dispatch(request))
    }
}

fn handle_heartbeat(corr: u64, body: &[u8]) -> Frame {
    if HeartbeatRequest::decode(body).is_err() {
        return decode_err(Opcode::Heartbeat, corr);
    }
    let now_ms = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
    )
    .unwrap_or(i64::MAX);
    let resp = HeartbeatResponse {
        broker_timestamp_ms: now_ms,
    };
    Frame::response(Opcode::Heartbeat, corr, Bytes::from(resp.encode_to_vec()))
}

fn decode_err(opcode: Opcode, corr: u64) -> Frame {
    err_frame(
        opcode,
        corr,
        "invalid_request",
        false,
        "failed to decode protobuf request payload",
        None,
    )
}

fn strata_err_frame(opcode: Opcode, corr: u64, err: &StrataError) -> Frame {
    let code = match err {
        StrataError::BudgetExhausted { .. } => "backpressure",
        StrataError::NotLeader { .. } => "not_leader",
        StrataError::StorageDegraded { .. } => "storage_degraded",
        StrataError::Unauthorized { .. } => "unauthorized",
        StrataError::InvalidConfig { .. } | StrataError::InvalidIdentifier { .. } => {
            "invalid_request"
        }
        StrataError::Internal(_) => "internal_error",
    };
    err_frame(
        opcode,
        corr,
        code,
        err.retryable(),
        &err.to_string(),
        err.explanation(),
    )
}

fn err_frame(
    opcode: Opcode,
    corr: u64,
    code: &str,
    retryable: bool,
    message: &str,
    explanation: Option<&strata_core::OperationalExplanation>,
) -> Frame {
    let env = ErrorEnvelope::new(code, retryable, message, explanation);
    Frame::error_response(opcode, corr, Bytes::from(env.encode_to_vec()))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use strata_config::parse_and_validate;
    use strata_core::ResourceBudget;
    use strata_network::{ClientConfig, MultiplexedClient, ServerConfig, TcpServer};
    use strata_protocol::ProduceRecord;
    use strata_testkit::TestWorkspace;

    use super::*;

    const DEV_TOML: &str = include_str!("../../../configs/dev-single-node.toml");

    async fn start_broker(data_dir: &std::path::Path) -> (TcpServer, Arc<BrokerEngine>) {
        let mut cfg = parse_and_validate(DEV_TOML, |_| None).unwrap();
        cfg.broker.data_dir = data_dir.to_path_buf();
        let engine = Arc::new(BrokerEngine::open(cfg).unwrap());
        let budget = ResourceBudget::new("broker_net", 4 * 1024 * 1024).unwrap();
        let server = TcpServer::bind_and_serve(
            "127.0.0.1:0".parse().unwrap(),
            ServerConfig {
                max_frame_bytes: 4 * 1024 * 1024,
                max_connections: 32,
                max_in_flight_per_conn: 64,
                budget_acquire_timeout: Duration::from_millis(100),
                network_budget: budget,
            },
            Arc::new(BrokerHandler::new(Arc::clone(&engine))),
        )
        .await
        .unwrap();
        (server, engine)
    }

    async fn rpc<Req: Message, Resp: Message + Default>(
        client: &MultiplexedClient,
        op: Opcode,
        req: &Req,
    ) -> Resp {
        let frame = client
            .send_request(op, Bytes::from(req.encode_to_vec()), Duration::from_secs(2))
            .await
            .unwrap();
        Resp::decode(frame.payload.as_ref()).unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn end_to_end_broker_produce_fetch_restart_and_topic_recreation() {
        let ws = TestWorkspace::new("broker-e2e").unwrap();

        // Boot 1: Create topic and produce 2 records.
        let (server, _engine) = start_broker(ws.path()).await;
        let client = MultiplexedClient::connect(server.local_addr(), ClientConfig::default())
            .await
            .unwrap();

        let created_v1: CreateTopicResponse = rpc(
            &client,
            Opcode::CreateTopic,
            &CreateTopicRequest {
                topic: "telemetry".to_owned(),
                partitions: 2,
                replication_factor: 1,
            },
        )
        .await;
        assert_eq!(created_v1.partitions, 2);

        let ack: ProduceResponse = rpc(
            &client,
            Opcode::Produce,
            &ProduceRequest {
                topic: "telemetry".to_owned(),
                partition: 0,
                producer_id: 1,
                producer_epoch: 0,
                base_sequence: 0,
                records: vec![
                    ProduceRecord {
                        key: Bytes::from_static(b"s1"),
                        value: Bytes::from_static(b"temp=22.4"),
                        timestamp_ms: 1_700_000_000_000,
                    },
                    ProduceRecord {
                        key: Bytes::from_static(b"s2"),
                        value: Bytes::from_static(b"temp=23.1"),
                        timestamp_ms: 1_700_000_001_000,
                    },
                ],
            },
        )
        .await;
        assert_eq!((ack.base_offset, ack.high_watermark), (0, 2));
        drop(client);
        server.abort();

        // Boot 2: Restart broker on same data_dir and verify durability + topic recreation.
        let (server2, _engine2) = start_broker(ws.path()).await;
        let client2 = MultiplexedClient::connect(server2.local_addr(), ClientConfig::default())
            .await
            .unwrap();

        let fetched: FetchResponse = rpc(
            &client2,
            Opcode::Fetch,
            &FetchRequest {
                topic: "telemetry".to_owned(),
                partition: 0,
                start_offset: 0,
                max_records: 10,
            },
        )
        .await;
        assert_eq!(fetched.high_watermark, 2);
        assert_eq!(fetched.records.len(), 2);
        assert_eq!(fetched.records[0].value, Bytes::from_static(b"temp=22.4"));

        let del: DeleteTopicResponse = rpc(
            &client2,
            Opcode::DeleteTopic,
            &DeleteTopicRequest {
                topic: "telemetry".to_owned(),
            },
        )
        .await;
        assert!(del.deleted);

        let created_v2: CreateTopicResponse = rpc(
            &client2,
            Opcode::CreateTopic,
            &CreateTopicRequest {
                topic: "telemetry".to_owned(),
                partitions: 2,
                replication_factor: 1,
            },
        )
        .await;
        assert_ne!(created_v2.topic_id, created_v1.topic_id);

        let offsets: ListOffsetsResponse = rpc(
            &client2,
            Opcode::ListOffsets,
            &ListOffsetsRequest {
                topic: "telemetry".to_owned(),
                partition: 0,
            },
        )
        .await;
        assert_eq!(offsets.latest_offset, 0);
        server2.abort();
    }
}
