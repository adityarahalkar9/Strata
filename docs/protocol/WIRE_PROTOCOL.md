# Strata Binary Wire Protocol Specification (v1)

**Transport:** TCP over Tokio (`strata-network`) with TLS 1.2/1.3 (`rustls`) or mTLS  
**Payload Encoding:** Protocol Buffers (`prost`)  
**Endianness:** Big-Endian (Network Byte Order) for framing header fields

---

## 1. Separate Network Interfaces

A Strata broker exposes four distinct network listeners:
1. **Client Listener** (default `:9092`): Producer & consumer data plane RPCs (`TLS` required in production).
2. **Admin Listener** (default `:9093`): Control-plane & diagnostic RPCs for `stratactl` and `Strata Console` (`TLS` + admin AuthN/AuthZ + audit logging).
3. **Replication Listener** (default `:9094`): Inter-broker OpenRaft `AppendEntries`, `Vote`, and streaming `InstallSnapshot` RPCs (`mTLS` + `ClusterId` verification).
4. **Health/Metrics Listener** (default `:9095`): HTTP `/healthz` (liveness), `/readyz` (readiness + quorum status), and `/metrics` (Prometheus exposition).

---

## 2. Binary Frame Structure

Every message on Client, Admin, and Replication TCP streams uses a fixed **20-byte frame header** followed by a Protobuf payload:

| Byte Offset | Size | Field | Description |
| :--- | :--- | :--- | :--- |
| `0..4` | 4 | `frame_len` | `u32` (BE) byte length of bytes `4..(4 + frame_len)` (header remainder + payload). Validated against `max_frame_bytes` BEFORE allocation. |
| `4..6` | 2 | `protocol_version` | `u16` (BE) protocol major version (`1`). |
| `6..8` | 2 | `message_type` | `u16` (BE) RPC opcode (see Section 4). |
| `8..16` | 8 | `correlation_id` | `u64` (BE) client-assigned request identifier echoed verbatim in response for full-duplex multiplexing. |
| `16..18` | 2 | `flags` | `u16` (BE): bit `0` = `IS_RESPONSE`, bit `1` = `IS_ERROR`, bit `2` = `COMPRESSED_PAYLOAD`, bits `3..15` reserved. |
| `18..20` | 2 | `header_ext_len` | `u16` (BE) reserved extension length (`0` in v1; allows forward-compatible tracing headers). |
| `20..` | `N` | `payload` | Protobuf-encoded message body. |

---

## 3. Connection Handshake & Capability Negotiation

Upon TCP + TLS establishment, the client MUST send `HandshakeRequest` (`message_type = 0x0001`) before any other RPC:
- `client_software_name`, `client_software_version`
- `min_protocol_version`, `max_protocol_version`
- `requested_capabilities` (bitmask: `LZ4`, `ZSTD`, `IDEMPOTENT_PRODUCE`, `EXPLAINABLE_ERRORS`, `STREAMING_REPLAY`)
- `auth_mechanism` + credentials (if not mTLS-authenticated)

The broker replies with `HandshakeResponse`:
- `negotiated_protocol_version` (or `UnsupportedVersion` error + clean close)
- `granted_capabilities`
- `max_frame_bytes`, `max_in_flight_requests`, `heartbeat_interval_ms`
- `cluster_id`, `broker_id`, `authenticated_principal`

---

## 4. Core RPC Opcode Families

| Range | Family | Key Messages |
| :--- | :--- | :--- |
| `0x0001–0x000F` | Session | `Handshake`, `Heartbeat`, `Goodbye` |
| `0x0010–0x002F` | Metadata | `FetchClusterMetadata`, `DescribeTopics`, `LocatePartitionLeader` |
| `0x0030–0x004F` | Data Plane | `Produce`, `Fetch`, `ListOffsets`, `InitProducerId` |
| `0x0050–0x006F` | Consumer Groups | `JoinGroup`, `SyncGroup`, `GroupHeartbeat`, `LeaveGroup`, `CommitOffsets`, `FetchOffsets` |
| `0x0070–0x009F` | Admin & Diagnostics | `CreateTopic`, `DeleteTopic`, `ExpandPartitions`, `ReassignPartitions`, `ResetGroupOffsets`, `ExplainState`, `InspectStorage`, `RaftStatus`, `ExportDiagnosticBundle` |
| `0x00A0–0x00BF` | Safe Replay | `CreateReplaySession`, `ReplayStatus`, `CancelReplaySession`, `FetchReplayBatch` |
| `0x0100–0x011F` | Inter-Broker Raft | `RaftVote`, `RaftAppendEntries`, `RaftSnapshotChunk` |

---

## 5. Structured Error & Operational Explanation Envelope

All error responses carry:
- `error_code`: Typed enum (`NotLeader`, `TopicNotFound`, `PartitionUnavailable`, `ProducerFenced`, `StaleConsumerGeneration`, `QuotaExceeded`, `Backpressure`, `StorageDegraded`, `Unauthorized`, `InvalidRequest`, `OffsetOutOfRange`, `Timeout`).
- `retryable`: `bool`
- `leader_hint`: Optional `(broker_id, host, port)` on `NotLeader`.
- `explanation`: Optional structured `OperationalExplanation` (`reason_code`, `summary`, `contributing_factors`, `resource_metrics`, `suggested_actions`).

---

## 6. Backpressure & Memory Safety Limits

- **Zero Unbounded Channels:** Every connection read loop acquires byte permits from both a **per-connection byte semaphore** and a **global network memory semaphore** before reading a frame payload from the socket.
- **In-Flight Cap:** Requests exceeding `max_in_flight_requests` per connection are rejected immediately with `Backpressure` + `OperationalExplanation` or paused via TCP backpressure (stop reading from socket until permits free).
- **Duplicate `correlation_id`:** Rejected with `InvalidRequest` to prevent ambiguous response routing.
- **Slow Clients:** Outbound write buffers are bounded; if a client fails to drain responses within `write_timeout_ms`, the connection is terminated cleanly to protect broker memory.
