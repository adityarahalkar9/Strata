# Strata Distributed Consensus, Multi-Raft & Failure Model Specification

**Consensus Library:** OpenRaft `0.10.1` (`strata-raft`)

---

## 1. Multi-Raft Architecture

A Strata broker hosts multiple independent Raft consensus groups in one process:
- **`GroupId(0)`:** Replicated Metadata Controller (cluster membership, topics, partition assignments, ACLs, quotas, consumer group metadata).
- **`GroupId(1..N)`:** Independent Partition Raft Groups (one group per replicated partition).

### Shared Resource Design
To avoid thread/socket explosion:
- **Shared Async Runtime:** All Raft groups share the broker's Tokio multi-threaded runtime.
- **Shared Multiplexed Network Pool:** Inter-broker `strata-network` maintains a bounded pool of persistent mTLS TCP connections per peer broker; Raft RPCs carry `(group_id, term)` headers and are demultiplexed to the target group.
- **Bounded Snapshot Concurrency:** A broker-wide semaphore limits concurrent outbound/inbound snapshot transfers (`max_concurrent_snapshots`, default `2`) and enforces chunked streaming (`snapshot_chunk_bytes`, default `1 MiB`) so full partition snapshots are never buffered entirely in RAM.

---

## 2. Deterministic State Machine Contract

Every Raft log entry proposed to a Partition Raft Group MUST be completely self-contained and deterministic:
- **Timestamps:** The leader assigns `broker_timestamp_ms` *before* proposing the command to Raft; followers never call `SystemTime::now()` during state machine application.
- **Offsets:** Logical offsets (`EventOffset(u64)`) are computed purely as a deterministic function of `(previous_next_offset, batch.record_count)`.
- **No External I/O:** State machine `apply()` never queries PostgreSQL, the network, or RNGs.
- **Idempotent / Replay-Safe Application:** Each materialized `.seg` batch stores `raft_log_index`. On restart, if OpenRaft replays entries already materialized in `manifest.last_applied_raft_index`, the state machine skips duplicate materialization cleanly.

---

## 3. Five Failure Boundaries & Durability Invariants

```mermaid
flowchart LR
    B1["1. Raft WAL Persist\n(fsync on Quorum)"] --> B2["2. Raft Commit\n(Quorum Ack)"]
    B2 --> B3["3. Materialize to .seg\n(Storage Worker)"]
    B3 --> B4["4. Manifest Checkpoint\n(Atomic Replace + Sync)"]
    B4 --> B5["5. Client Ack\n(ProduceResponse)"]
```

- **Crash between 1 and 2:** Entry is uncommitted; may be overwritten by a new leader or committed on recovery. Client times out -> `Uncertain` outcome -> safe to retry with idempotent producer `(producer_id, epoch, seq)`.
- **Crash between 2 and 3:** Entry is committed in Raft WAL on quorum. On restart, OpenRaft replays committed entries from `last_applied_raft_index + 1` into the materialized event log. Zero acknowledged data loss.
- **Crash between 3 and 4:** Batch exists in `.seg` with `raft_log_index`, but `manifest.bin` hasn't advanced. Recovery scans `.seg` tail past `manifest.last_applied_raft_index` and reconciles idempotently before replaying.
- **Crash between 4 and 5:** Data is fully durable and materialized, but client did not receive `ProduceResponse`. Client retries with identical `(producer_id, epoch, seq)` -> broker detects duplicate in persisted idempotency table and returns the original `base_offset`.

---

## 4. Snapshot Contents & Verification

A partition snapshot stream contains:
1. **Header:** `cluster_id`, `topic_id`, `partition_id`, `last_included_raft_index`, `last_included_raft_term`, `next_logical_offset`, `retention_floor_offset`, `format_version`.
2. **Idempotency State:** Active producer `(producer_id -> epoch, last_seq, last_offset, updated_at)` table.
3. **Retained Segments:** Streamed chunks of active `.seg` files within retention boundaries.
4. **Trailer:** Full-stream SHA-256 / CRC32C digest.

**Installation Protocol:** Stream into `<partition_dir>/.snapshot_incoming_<id>/`, verify cluster ID and digest completely *before* swapping into active partition directory and updating `manifest.bin` atomically. An interrupted snapshot installation leaves live partition state untouched and is cleaned up on startup.

---

## 5. Supported Failure Model & Explicit Disclaimers

### Supported Failure Modes
- Crash-stop and crash-recovery of `<= f` brokers in a `2f+1` cluster (e.g., 1 broker in a 3-node cluster).
- Asymmetric and symmetric network partitions (majority continues; minority rejects quorum writes).
- Message drops, delays, reordering, and duplicate delivery on TCP/network boundaries.
- Process `SIGKILL` / abrupt termination at any of the 5 persistence boundaries.
- Torn tail writes, missing/corrupted index files, disk-full (`ENOSPC`), and temporary PostgreSQL outages.

### Explicit Non-Claims
- **Process Crash != Physical Power-Loss Proof:** Killing a broker process tests OS-buffered and `fsync` boundaries, NOT storage controller volatile write-cache lies or firmware bugs on consumer SSDs. True power-loss safety requires hardware with power-loss protection (PLP) and disabled volatile write caches.
- **Byzantine Failures:** Strata assumes fail-stop/crash-recovery nodes, not Byzantine/malicious consensus participants (mitigated at the network boundary via mTLS).
