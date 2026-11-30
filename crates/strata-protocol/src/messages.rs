//! Protocol Buffers message definitions matching `proto/strata/v1/protocol.proto`.

use bytes::Bytes;
use prost::Message;
use strata_core::OperationalExplanation;

/// Initial connection handshake request sent by clients.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct HandshakeRequest {
    /// Client library or application name.
    #[prost(string, tag = "1")]
    pub client_software_name: String,
    /// Client software semantic version.
    #[prost(string, tag = "2")]
    pub client_software_version: String,
    /// Minimum supported wire protocol version.
    #[prost(uint32, tag = "3")]
    pub min_protocol_version: u32,
    /// Maximum supported wire protocol version.
    #[prost(uint32, tag = "4")]
    pub max_protocol_version: u32,
    /// Requested capability bitmask.
    #[prost(uint64, tag = "5")]
    pub requested_capabilities: u64,
}

/// Broker response to [`HandshakeRequest`].
#[derive(Clone, PartialEq, Eq, Message)]
pub struct HandshakeResponse {
    /// Negotiated wire protocol version.
    #[prost(uint32, tag = "1")]
    pub negotiated_protocol_version: u32,
    /// Granted capability bitmask.
    #[prost(uint64, tag = "2")]
    pub granted_capabilities: u64,
    /// Broker-enforced maximum frame size in bytes.
    #[prost(uint32, tag = "3")]
    pub max_frame_bytes: u32,
    /// Broker-enforced maximum concurrent in-flight requests per connection.
    #[prost(uint32, tag = "4")]
    pub max_in_flight_requests: u32,
    /// Recommended heartbeat interval in milliseconds.
    #[prost(uint32, tag = "5")]
    pub heartbeat_interval_ms: u32,
    /// Owning cluster UUID string.
    #[prost(string, tag = "6")]
    pub cluster_id: String,
    /// Connected broker numeric identifier.
    #[prost(uint64, tag = "7")]
    pub broker_id: u64,
}

/// Connection liveness heartbeat request.
#[derive(Clone, Copy, PartialEq, Eq, Message)]
pub struct HeartbeatRequest {
    /// Client UTC epoch timestamp in milliseconds.
    #[prost(int64, tag = "1")]
    pub client_timestamp_ms: i64,
}

/// Connection liveness heartbeat response.
#[derive(Clone, Copy, PartialEq, Eq, Message)]
pub struct HeartbeatResponse {
    /// Broker UTC epoch timestamp in milliseconds.
    #[prost(int64, tag = "1")]
    pub broker_timestamp_ms: i64,
}

/// Structured wire error payload carrying optional [`OperationalExplanation`] JSON.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct ErrorEnvelope {
    /// Machine-readable error code (e.g., `backpressure`, `not_leader`).
    #[prost(string, tag = "1")]
    pub error_code: String,
    /// Whether the client may retry safely with backoff.
    #[prost(bool, tag = "2")]
    pub retryable: bool,
    /// Concise error message.
    #[prost(string, tag = "3")]
    pub message: String,
    /// Optional leader broker ID hint (`0` if unknown).
    #[prost(uint64, tag = "4")]
    pub leader_broker_id: u64,
    /// Optional serialized JSON of [`OperationalExplanation`].
    #[prost(string, tag = "5")]
    pub explanation_json: String,
}

impl ErrorEnvelope {
    /// Builds an `ErrorEnvelope` optionally embedding a serialized [`OperationalExplanation`].
    #[must_use]
    pub fn new(
        error_code: impl Into<String>,
        retryable: bool,
        message: impl Into<String>,
        explanation: Option<&OperationalExplanation>,
    ) -> Self {
        let explanation_json = explanation
            .and_then(|e| serde_json::to_string(e).ok())
            .unwrap_or_default();
        Self {
            error_code: error_code.into(),
            retryable,
            message: message.into(),
            leader_broker_id: 0,
            explanation_json,
        }
    }
}

/// Single event record in a [`ProduceRequest`].
#[derive(Clone, PartialEq, Eq, Message)]
pub struct ProduceRecord {
    /// Optional binary key.
    #[prost(bytes = "bytes", tag = "1")]
    pub key: Bytes,
    /// Binary payload value.
    #[prost(bytes = "bytes", tag = "2")]
    pub value: Bytes,
    /// Client-provided event timestamp in UTC epoch ms.
    #[prost(int64, tag = "3")]
    pub timestamp_ms: i64,
}

/// Request to append a batch of records to a partition.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct ProduceRequest {
    /// Target topic name.
    #[prost(string, tag = "1")]
    pub topic: String,
    /// Target partition index.
    #[prost(uint32, tag = "2")]
    pub partition: u32,
    /// Producer identity (`0` if non-idempotent).
    #[prost(uint64, tag = "3")]
    pub producer_id: u64,
    /// Producer fencing epoch.
    #[prost(uint32, tag = "4")]
    pub producer_epoch: u32,
    /// Starting sequence number.
    #[prost(uint32, tag = "5")]
    pub base_sequence: u32,
    /// Records to append atomically.
    #[prost(message, repeated, tag = "6")]
    pub records: Vec<ProduceRecord>,
}

/// Acknowledgement for [`ProduceRequest`].
#[derive(Clone, Copy, PartialEq, Eq, Message)]
pub struct ProduceResponse {
    /// Assigned starting logical offset.
    #[prost(uint64, tag = "1")]
    pub base_offset: u64,
    /// Partition high-watermark offset.
    #[prost(uint64, tag = "2")]
    pub high_watermark: u64,
}

/// Request to fetch records starting from `start_offset`.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct FetchRequest {
    /// Topic name.
    #[prost(string, tag = "1")]
    pub topic: String,
    /// Partition index.
    #[prost(uint32, tag = "2")]
    pub partition: u32,
    /// First logical offset to fetch.
    #[prost(uint64, tag = "3")]
    pub start_offset: u64,
    /// Maximum number of records to return.
    #[prost(uint32, tag = "4")]
    pub max_records: u32,
}

/// Single event record returned inside a [`FetchResponse`].
#[derive(Clone, PartialEq, Eq, Message)]
pub struct FetchedRecord {
    /// Logical offset of this record.
    #[prost(uint64, tag = "1")]
    pub offset: u64,
    /// Broker-assigned UTC epoch timestamp in milliseconds.
    #[prost(int64, tag = "2")]
    pub broker_timestamp_ms: i64,
    /// Optional binary key.
    #[prost(bytes = "bytes", tag = "3")]
    pub key: Bytes,
    /// Binary payload value.
    #[prost(bytes = "bytes", tag = "4")]
    pub value: Bytes,
}

/// Response to [`FetchRequest`].
#[derive(Clone, PartialEq, Eq, Message)]
pub struct FetchResponse {
    /// Partition high-watermark offset.
    #[prost(uint64, tag = "1")]
    pub high_watermark: u64,
    /// Fetched records in strict ascending offset order.
    #[prost(message, repeated, tag = "2")]
    pub records: Vec<FetchedRecord>,
}

/// Request to create a new topic with a fixed number of partitions.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct CreateTopicRequest {
    /// Topic name (`1..=128` ASCII `[a-zA-Z0-9._-]`).
    #[prost(string, tag = "1")]
    pub topic: String,
    /// Number of partitions (`>= 1`).
    #[prost(uint32, tag = "2")]
    pub partitions: u32,
    /// Desired replication factor (`1` in single-node mode).
    #[prost(uint32, tag = "3")]
    pub replication_factor: u32,
}

/// Response to [`CreateTopicRequest`].
#[derive(Clone, PartialEq, Eq, Message)]
pub struct CreateTopicResponse {
    /// Immutable UUID assigned to this topic instance.
    #[prost(string, tag = "1")]
    pub topic_id: String,
    /// Topic name.
    #[prost(string, tag = "2")]
    pub topic: String,
    /// Partition count.
    #[prost(uint32, tag = "3")]
    pub partitions: u32,
}

/// Request to delete an existing topic by name.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct DeleteTopicRequest {
    /// Topic name to delete.
    #[prost(string, tag = "1")]
    pub topic: String,
}

/// Response to [`DeleteTopicRequest`].
#[derive(Clone, Copy, PartialEq, Eq, Message)]
pub struct DeleteTopicResponse {
    /// `true` if the topic existed and was removed.
    #[prost(bool, tag = "1")]
    pub deleted: bool,
}

/// Request to query earliest and latest logical offsets for a partition.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct ListOffsetsRequest {
    /// Topic name.
    #[prost(string, tag = "1")]
    pub topic: String,
    /// Partition index.
    #[prost(uint32, tag = "2")]
    pub partition: u32,
}

/// Response to [`ListOffsetsRequest`].
#[derive(Clone, Copy, PartialEq, Eq, Message)]
pub struct ListOffsetsResponse {
    /// Lowest retained logical offset.
    #[prost(uint64, tag = "1")]
    pub earliest_offset: u64,
    /// Next offset to be assigned (high watermark).
    #[prost(uint64, tag = "2")]
    pub latest_offset: u64,
}

/// Metadata summary for a single topic.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct TopicMetadata {
    /// Immutable topic UUID.
    #[prost(string, tag = "1")]
    pub topic_id: String,
    /// Topic name.
    #[prost(string, tag = "2")]
    pub name: String,
    /// Number of partitions.
    #[prost(uint32, tag = "3")]
    pub partitions: u32,
}

/// Cluster topology and topic listing response.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct ClusterMetadataResponse {
    /// Cluster UUID string.
    #[prost(string, tag = "1")]
    pub cluster_id: String,
    /// Responding broker ID.
    #[prost(uint64, tag = "2")]
    pub broker_id: u64,
    /// Registered topics on this cluster.
    #[prost(message, repeated, tag = "3")]
    pub topics: Vec<TopicMetadata>,
}

/// Multiplexed inter-broker Raft RPC envelope carrying a target `group_id` and serialized payload.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct RaftRpcEnvelope {
    /// Target Multi-Raft consensus group ID.
    #[prost(uint64, tag = "1")]
    pub group_id: u64,
    /// Serialized `OpenRaft` RPC payload bytes.
    #[prost(bytes = "bytes", tag = "2")]
    pub payload: Bytes,
}

/// Single `(topic, partition)` assignment returned inside [`JoinGroupResponse`].
#[derive(Clone, PartialEq, Eq, Message)]
pub struct PartitionAssignment {
    /// Assigned topic name.
    #[prost(string, tag = "1")]
    pub topic: String,
    /// Assigned partition index.
    #[prost(uint32, tag = "2")]
    pub partition: u32,
}

/// Request to join a coordinated consumer group and receive partition assignments.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct JoinGroupRequest {
    /// Consumer group identifier.
    #[prost(string, tag = "1")]
    pub group_id: String,
    /// Unique consumer member identifier.
    #[prost(string, tag = "2")]
    pub member_id: String,
    /// Subscribed topic names.
    #[prost(string, repeated, tag = "3")]
    pub topics: Vec<String>,
}

/// Response to [`JoinGroupRequest`] with the new generation and assigned partitions.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct JoinGroupResponse {
    /// Authoritative consumer group generation ID.
    #[prost(uint32, tag = "1")]
    pub generation_id: u32,
    /// Partitions assigned to the requesting member.
    #[prost(message, repeated, tag = "2")]
    pub assignments: Vec<PartitionAssignment>,
}

/// Request to durably commit `next_offset` for a consumer group partition.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct CommitOffsetRequest {
    /// Consumer group identifier.
    #[prost(string, tag = "1")]
    pub group_id: String,
    /// Consumer member identifier.
    #[prost(string, tag = "2")]
    pub member_id: String,
    /// Member's current generation ID (fenced by the broker).
    #[prost(uint32, tag = "3")]
    pub generation_id: u32,
    /// Topic name.
    #[prost(string, tag = "4")]
    pub topic: String,
    /// Partition index.
    #[prost(uint32, tag = "5")]
    pub partition: u32,
    /// Next logical offset to consume.
    #[prost(uint64, tag = "6")]
    pub next_offset: u64,
}

/// Response to [`CommitOffsetRequest`].
#[derive(Clone, Copy, PartialEq, Eq, Message)]
pub struct CommitOffsetResponse {
    /// `true` when the offset commit succeeded.
    #[prost(bool, tag = "1")]
    pub committed: bool,
}

/// Request to fetch the committed next offset for a consumer group partition.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct FetchOffsetRequest {
    /// Consumer group identifier.
    #[prost(string, tag = "1")]
    pub group_id: String,
    /// Topic name.
    #[prost(string, tag = "2")]
    pub topic: String,
    /// Partition index.
    #[prost(uint32, tag = "3")]
    pub partition: u32,
}

/// Response to [`FetchOffsetRequest`].
#[derive(Clone, Copy, PartialEq, Eq, Message)]
pub struct FetchOffsetResponse {
    /// `true` if a committed offset exists for this group and partition.
    #[prost(bool, tag = "1")]
    pub has_offset: bool,
    /// Committed next offset to consume (valid when `has_offset` is `true`).
    #[prost(uint64, tag = "2")]
    pub next_offset: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handshake_protobuf_roundtrips() {
        let req = HandshakeRequest {
            client_software_name: "stratactl".to_owned(),
            client_software_version: "0.1.0".to_owned(),
            min_protocol_version: 1,
            max_protocol_version: 1,
            requested_capabilities: 0b11,
        };
        let bytes = req.encode_to_vec();
        let decoded = HandshakeRequest::decode(bytes.as_slice()).unwrap();
        assert_eq!(decoded, req);
    }
}
