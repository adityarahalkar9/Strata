//! Shared high-level asynchronous client for Strata brokers.

use std::net::SocketAddr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use prost::Message;
use strata_core::{EventOffset, OperationalExplanation};
use strata_network::{ClientConfig, MultiplexedClient, NetworkError};
use strata_protocol::{
    ClusterMetadataResponse, CommitOffsetRequest, CommitOffsetResponse, CreateTopicRequest,
    CreateTopicResponse, DeleteTopicRequest, DeleteTopicResponse, ErrorEnvelope,
    FetchOffsetRequest, FetchOffsetResponse, FetchRequest, FetchResponse, HandshakeRequest,
    HandshakeResponse, HeartbeatRequest, HeartbeatResponse, JoinGroupRequest, JoinGroupResponse,
    ListOffsetsRequest, ListOffsetsResponse, Opcode, PROTOCOL_VERSION_V1, ProduceRequest,
    ProduceResponse,
};
use thiserror::Error;

/// Convenience result alias for client SDK operations.
pub type ClientResult<T> = std::result::Result<T, ClientError>;

/// Errors returned by [`StrataClient`] and higher-level producer/consumer SDKs.
#[derive(Debug, Error)]
pub enum ClientError {
    /// Underlying TCP transport or timeout error.
    #[error("network error: {0}")]
    Network(#[from] NetworkError),

    /// Protobuf response decoding failed.
    #[error("failed to decode broker response: {0}")]
    Decode(#[from] prost::DecodeError),

    /// Broker returned a structured error frame.
    #[error("broker error [{code}]: {message}")]
    Broker {
        /// Machine-readable broker error code.
        code: String,
        /// Whether the caller may retry safely with backoff.
        retryable: bool,
        /// Human-readable error description.
        message: String,
        /// Optional structured operational explanation.
        explanation: Option<Box<OperationalExplanation>>,
    },
}

impl ClientError {
    /// Returns `true` when retrying the operation with exponential backoff is safe.
    #[must_use]
    pub const fn retryable(&self) -> bool {
        match self {
            Self::Broker { retryable, .. } => *retryable,
            Self::Network(NetworkError::Timeout { .. }) => true,
            Self::Network(_) | Self::Decode(_) => false,
        }
    }
}

/// Configuration for [`StrataClient`].
#[derive(Debug, Clone)]
pub struct StrataClientConfig {
    /// Software name reported during handshake negotiation.
    pub client_name: String,
    /// Software version reported during handshake negotiation.
    pub client_version: String,
    /// Per-RPC timeout duration.
    pub request_timeout: Duration,
    /// Underlying multiplexed connection settings.
    pub transport: ClientConfig,
}

impl Default for StrataClientConfig {
    fn default() -> Self {
        Self {
            client_name: "strata-rust-client".to_owned(),
            client_version: env!("CARGO_PKG_VERSION").to_owned(),
            request_timeout: Duration::from_secs(5),
            transport: ClientConfig::default(),
        }
    }
}

/// High-level asynchronous Strata broker client with handshake negotiation and typed RPCs.
#[derive(Clone)]
pub struct StrataClient {
    transport: MultiplexedClient,
    request_timeout: Duration,
    handshake: HandshakeResponse,
}

impl StrataClient {
    /// Connects to a Strata broker and completes wire protocol v1 handshake negotiation.
    pub async fn connect(addr: SocketAddr, cfg: StrataClientConfig) -> ClientResult<Self> {
        let transport = MultiplexedClient::connect(addr, cfg.transport).await?;
        let v1 = u32::from(PROTOCOL_VERSION_V1);
        let req = HandshakeRequest {
            client_software_name: cfg.client_name,
            client_software_version: cfg.client_version,
            min_protocol_version: v1,
            max_protocol_version: v1,
            requested_capabilities: 0x01,
        };
        let handshake: HandshakeResponse =
            send_rpc(&transport, Opcode::Handshake, &req, cfg.request_timeout).await?;

        Ok(Self {
            transport,
            request_timeout: cfg.request_timeout,
            handshake,
        })
    }

    /// Returns the negotiated [`HandshakeResponse`] metadata from connection setup.
    #[must_use]
    pub const fn handshake(&self) -> &HandshakeResponse {
        &self.handshake
    }

    /// Sends a liveness heartbeat and returns the broker's UTC epoch timestamp in ms.
    pub async fn heartbeat(&self) -> ClientResult<i64> {
        let now_ms = i64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis(),
        )
        .unwrap_or(i64::MAX);
        let resp: HeartbeatResponse = self
            .rpc(
                Opcode::Heartbeat,
                &HeartbeatRequest {
                    client_timestamp_ms: now_ms,
                },
            )
            .await?;
        Ok(resp.broker_timestamp_ms)
    }

    /// Fetches cluster topology and registered topic metadata.
    pub async fn fetch_metadata(&self) -> ClientResult<ClusterMetadataResponse> {
        let frame = self
            .transport
            .send_request(
                Opcode::FetchClusterMetadata,
                Bytes::new(),
                self.request_timeout,
            )
            .await?;
        decode_response(&frame)
    }

    /// Creates a new topic on the cluster.
    pub async fn create_topic(
        &self,
        topic: impl Into<String>,
        partitions: u32,
        replication_factor: u32,
    ) -> ClientResult<CreateTopicResponse> {
        self.rpc(
            Opcode::CreateTopic,
            &CreateTopicRequest {
                topic: topic.into(),
                partitions,
                replication_factor,
            },
        )
        .await
    }

    /// Deletes an existing topic by name, returning `true` if it existed.
    pub async fn delete_topic(&self, topic: impl Into<String>) -> ClientResult<bool> {
        let resp: DeleteTopicResponse = self
            .rpc(
                Opcode::DeleteTopic,
                &DeleteTopicRequest {
                    topic: topic.into(),
                },
            )
            .await?;
        Ok(resp.deleted)
    }

    /// Queries `(earliest_offset, latest_offset)` for a topic partition.
    pub async fn list_offsets(
        &self,
        topic: impl Into<String>,
        partition: u32,
    ) -> ClientResult<(EventOffset, EventOffset)> {
        let resp: ListOffsetsResponse = self
            .rpc(
                Opcode::ListOffsets,
                &ListOffsetsRequest {
                    topic: topic.into(),
                    partition,
                },
            )
            .await?;
        Ok((
            EventOffset::new(resp.earliest_offset),
            EventOffset::new(resp.latest_offset),
        ))
    }

    /// Joins a coordinated consumer group and receives its generation ID and partition assignments.
    pub async fn join_group(
        &self,
        group_id: impl Into<String>,
        member_id: impl Into<String>,
        topics: Vec<String>,
    ) -> ClientResult<JoinGroupResponse> {
        self.rpc(
            Opcode::JoinGroup,
            &JoinGroupRequest {
                group_id: group_id.into(),
                member_id: member_id.into(),
                topics,
            },
        )
        .await
    }

    /// Commits `next_offset` for a consumer group partition (generation-fenced by the broker).
    pub async fn commit_offset(
        &self,
        group_id: impl Into<String>,
        member_id: impl Into<String>,
        generation_id: u32,
        topic: impl Into<String>,
        partition: u32,
        next_offset: EventOffset,
    ) -> ClientResult<()> {
        let _resp: CommitOffsetResponse = self
            .rpc(
                Opcode::CommitOffset,
                &CommitOffsetRequest {
                    group_id: group_id.into(),
                    member_id: member_id.into(),
                    generation_id,
                    topic: topic.into(),
                    partition,
                    next_offset: next_offset.as_u64(),
                },
            )
            .await?;
        Ok(())
    }

    /// Fetches the last committed next offset for `(group_id, topic, partition)`.
    pub async fn fetch_offset(
        &self,
        group_id: impl Into<String>,
        topic: impl Into<String>,
        partition: u32,
    ) -> ClientResult<Option<EventOffset>> {
        let resp: FetchOffsetResponse = self
            .rpc(
                Opcode::FetchOffset,
                &FetchOffsetRequest {
                    group_id: group_id.into(),
                    topic: topic.into(),
                    partition,
                },
            )
            .await?;
        Ok(resp.has_offset.then(|| EventOffset::new(resp.next_offset)))
    }

    /// Sends a low-level [`ProduceRequest`].
    pub async fn produce_raw(&self, req: &ProduceRequest) -> ClientResult<ProduceResponse> {
        self.rpc(Opcode::Produce, req).await
    }

    /// Sends a low-level [`FetchRequest`].
    pub async fn fetch_raw(&self, req: &FetchRequest) -> ClientResult<FetchResponse> {
        self.rpc(Opcode::Fetch, req).await
    }

    async fn rpc<Req: Message, Resp: Message + Default>(
        &self,
        opcode: Opcode,
        req: &Req,
    ) -> ClientResult<Resp> {
        send_rpc(&self.transport, opcode, req, self.request_timeout).await
    }
}

async fn send_rpc<Req: Message, Resp: Message + Default>(
    transport: &MultiplexedClient,
    opcode: Opcode,
    req: &Req,
    timeout: Duration,
) -> ClientResult<Resp> {
    let frame = transport
        .send_request(opcode, Bytes::from(req.encode_to_vec()), timeout)
        .await?;
    decode_response(&frame)
}

fn decode_response<Resp: Message + Default>(frame: &strata_protocol::Frame) -> ClientResult<Resp> {
    if frame.header.flags.is_error() {
        let env = ErrorEnvelope::decode(frame.payload.as_ref())?;
        let explanation = if env.explanation_json.is_empty() {
            None
        } else {
            serde_json::from_str(&env.explanation_json)
                .ok()
                .map(Box::new)
        };
        return Err(ClientError::Broker {
            code: env.error_code,
            retryable: env.retryable,
            message: env.message,
            explanation,
        });
    }
    Ok(Resp::decode(frame.payload.as_ref())?)
}
