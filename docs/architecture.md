# Strata System Architecture

**Target Toolchain:** Rust `1.100.1` (Edition `2024`)  
**License:** Apache-2.0

---

## 1. Architectural Identity & Design Philosophy

Strata is an independently engineered, distributed event streaming and durable storage engine written in Rust. While informed by the engineering tradeoffs of Apache Kafka, Redpanda, Apache Pulsar, NATS JetStream, Apache BookKeeper, TigerBeetle, ScyllaDB, FoundationDB, and RocksDB, Strata defines its own binary wire protocol, segmented storage format, multi-Raft replication layer, and operational model.

Strata's design prioritizes **correctness, data integrity, durability, predictable resource utilization, and operational explainability** over unverified peak throughput claims.

### Core Differentiators

1. **Resource-Aware Streaming:** Explicit, enforceable budgets for broker memory, producer ingress buffers, consumer fetch buffers, replication queues, concurrent in-flight requests, disk capacity, and storage worker queues. Exhaustion yields structured, observable backpressure rather than OOM kills.
2. **Explainable Distributed Operations:** Every non-trivial operational decision (rejected write, fenced producer, unavailable partition, lagging replica, blocked retention, degraded storage, consumer rebalance) produces a typed, structured `OperationalExplanation` queryable via admin API, `stratactl`, and Strata Console.
3. **Storage Transparency & Offline Inspection:** Byte-level documented on-disk formats with an offline, read-only-by-default inspection and verification tool (`stratactl storage inspect|verify`) that operates on stopped brokers or filesystem snapshots without requiring a live cluster.
4. **Native GPU-Accelerated Management Console (`strata-desktop`):** Built in pure Rust (`egui` / `eframe` / `egui_plot` / `wgpu`) with all I/O isolated on Tokio background workers.
5. **Reproducible Operational Diagnostics:** Sanitized diagnostic bundles (excluding secrets and event payloads by default) inspectable offline.
6. **Safe Event Replay:** Dedicated replay identities, explicit offset/timestamp bounds, rate limits, and hard separation from live production consumer groups.

---

## 2. Three-Plane System Architecture

Strata cleanly separates responsibilities into three architectural planes.

```mermaid
flowchart TB
    subgraph Clients["Clients & Operators"]
        P["Producer SDK\n(strata-producer)"]
        C["Consumer SDK\n(strata-consumer)"]
        CLI["stratactl CLI\n(strata-cli)"]
        UI["Strata Console\n(strata-desktop / egui+wgpu)"]
    end

    subgraph ControlPlane["Control Plane (Metadata Raft Group 0)"]
        MC["Replicated Metadata Controller\n(strata-controller)"]
        CG["Consumer Group Coordinator\n(strata-coordinator)"]
        SEC["AuthN / AuthZ / Quotas\n(strata-security)"]
    end

    subgraph DataPlane["Data Plane (Multi-Raft Partition Groups 1..N)"]
        NET["Async TCP + TLS/mTLS + Protobuf\n(strata-network / strata-protocol)"]
        SCHED["Admission Control & Resource Budgets\n(strata-broker)"]
        MRAFT["Multi-Raft Host\n(strata-raft / OpenRaft 0.10.1)"]
        STOR["Original Segmented Storage Engine\n(strata-storage)"]
        WAL["Raft Journal Store"]
        ELOG["Materialized Event Log"]
    end

    subgraph ObservabilityPlane["Observability & Projection Plane"]
        MET["Metrics & Structured Logs\n(strata-metrics)"]
        DIAG["Explanations & Diagnostic Bundles\n(strata-diagnostics)"]
        PGP["Async PostgreSQL Projector\n(strata-metadata / SQLx)"]
        PG[("PostgreSQL\nNon-Authoritative Projections")]
    end

    P & C --> NET
    CLI & UI --> NET
    NET --> SCHED
    SCHED --> MC & CG & SEC
    SCHED --> MRAFT
    MRAFT --> WAL
    MRAFT --> ELOG
    WAL & ELOG --- STOR
    MC & MRAFT & STOR --> MET & DIAG
    MC & CG --> PGP --> PG
```

### 2.1 Control Plane
- **Authoritative Metadata Controller (`strata-controller`):** Runs as a dedicated Raft consensus group (`GroupId(0)`). Owns cluster membership, broker registration/liveness epochs, immutable UUID-backed `TopicId` and `PartitionId` registries, partition replica assignments, topic configurations, ACLs/roles, tenant quotas, and recoverable topic lifecycle state machines (`Creating -> Active -> Deleting -> Purged`).
- **Consumer Group Coordinator (`strata-coordinator`):** Manages consumer group membership, generations, heartbeats, session expirations, partition assignments (range/round-robin), and committed offsets backed by replicated Raft state.

### 2.2 Data Plane
- **Networking (`strata-network`, `strata-protocol`):** Dedicated TCP listeners for client traffic, admin APIs, inter-broker replication, and health/metrics. Uses length-prefixed binary framing with Protocol Buffers (`prost`), TLS/mTLS (`rustls`), multiplexing, and byte-based semaphores for admission control.
- **Multi-Raft Engine (`strata-raft`):** Hosts `GroupId(0)` (controller) and `N` partition Raft groups (`GroupId(1..N)`) inside a single broker process using shared Tokio executors, multiplexed inter-broker TCP pools, bounded per-group mailboxes, and global snapshot concurrency limits.
- **Original Durable Storage Engine (`strata-storage`):** Two strictly separated persistence subsystems per broker:
  1. **Raft Journal Store:** Durable segmented WAL for Raft votes, terms, and log entries.
  2. **Materialized Partition Event Log:** Append-only segmented event files (`.seg`), sparse offset indexes (`.oidx`), timestamp indexes (`.tidx`), and atomic segment manifests (`manifest.bin`), executed on dedicated bounded storage worker threads (never blocking Tokio reactor threads).

### 2.3 Observability & Projection Plane
- **Metrics & Tracing (`strata-metrics`):** Bounded-cardinality Prometheus metrics, structured `tracing` logs with request correlation IDs, liveness vs. readiness vs. quorum health endpoints.
- **Diagnostics & Explanations (`strata-diagnostics`):** Structured causal records explaining operational states and sanitized offline-inspectable diagnostic bundle export.
- **PostgreSQL Operational Projections (`strata-metadata`):** Asynchronous, checkpointed, idempotent SQLx projector maintaining queryable relational views of broker inventory, topics, partition assignments, consumer groups, audit events, and benchmark results. **PostgreSQL is strictly non-authoritative and is never on the event persistence hot path.**

---

## 3. Broker Internal Data Flow

```mermaid
sequenceDiagram
    participant Producer
    participant Net as strata-network (TCP/TLS)
    participant Budget as Admission Control & Quotas
    participant Raft as Partition Raft Leader (OpenRaft)
    participant Wal as Raft Journal (fsync)
    participant Followers as Raft Followers (Quorum)
    participant SM as Deterministic State Machine
    participant Log as Event Log Storage Worker

    Producer->>Net: ProduceRequest (TopicId, PartitionId, ProducerId, Epoch, Seq, Batch)
    Net->>Budget: Acquire frame + tenant + partition byte permits
    alt Budget exhausted or quota exceeded
        Budget-->>Producer: Backpressure / QuotaExceeded + OperationalExplanation
    else Permits acquired
        Budget->>Raft: Propose DeterministicAppendCommand (includes broker timestamp)
        Raft->>Wal: Append Raft log entry + durability policy sync
        par Replicate to Quorum
            Raft->>Followers: AppendEntries RPC (multiplexed mTLS)
            Followers-->>Raft: Durable AppendEntriesResponse
        end
        Raft->>SM: Apply committed entry (replay-safe)
        SM->>Log: Materialize batch, assign logical offsets, update idempotency state
        Log-->>SM: Materialized checkpoint persisted
        SM-->>Producer: ProduceResponse (base_offset, high_watermark, ack_mode)
    end
```

---

## 4. Consistency, Leadership & Ownership Boundaries

| Boundary | Authoritative Owner | Guarantee | Explicit Non-Guarantee |
| :--- | :--- | :--- | :--- |
| **Cluster Metadata** | Metadata Controller Raft Group (`GroupId(0)`) | Linearizable writes via Raft leader; monotonic metadata epoch. | Followers/caches may serve bounded-stale metadata until client refreshes on `NotLeader` / `EpochMismatch`. |
| **Single Partition Log** | Partition Raft Group (`GroupId(p)`) | Strict total order within partition; quorum-durable writes survive loss of `f` nodes in a `2f+1` group. | **No global ordering across independent partitions.** |
| **Producer Idempotency** | Partition Raft State Machine | Duplicate suppression & epoch fencing survive restarts, leader changes, and snapshots within configured sequence window. | **Not end-to-end exactly-once across external sinks** unless a verified transactional protocol is implemented. |
| **Consumer Offsets** | Replicated Coordinator State | Committed offset = next offset to consume; stale generations rejected. At-least-once delivery. | Duplicate delivery can occur after consumer crash before commit or during rebalance overlap. |
| **Cross-Group Operations** | Controller-driven Saga / State Machine | Recoverable, idempotent multi-step transitions (e.g., topic creation, partition reassignment, deletion). | **No cross-Raft-group atomic transactions.** |
| **PostgreSQL Projections** | Async Projector (`strata-metadata`) | Eventual consistency with checkpointed catch-up and full rebuild from snapshots. | **Never a source of truth;** temporary outages degrade historical queries only, never streaming availability. |

---

## 5. Failure Domains & Resource Ownership

- **Failure Domains:** Brokers declare an explicit `failure_domain` (e.g., `rack-a`, `az-1`, `edge-host-1`). The controller's replica placement algorithm avoids placing multiple replicas of the same partition in the same failure domain whenever distinct domains are available.
- **Resource Ownership:**
  - Every TCP connection owns a bounded read buffer, write buffer, and in-flight request semaphore.
  - Every Raft group owns a bounded proposal queue and replication pipeline; it does **not** own a dedicated OS thread or dedicated TCP socket.
  - Storage I/O is owned by a bounded pool of dedicated storage worker threads communicating via bounded channels with explicit byte accounting.
- **Logical vs. Physical Offsets:** Logical event offsets (`EventOffset(u64)`) are strictly monotonic per partition and decoupled from Raft log indexes (`RaftLogIndex(u64)`). Internal Raft membership changes, configuration entries, or empty leader heartbeats advance Raft indexes without creating gaps in logical event offsets.

---

## 6. Workspace Crate Topology

Crates are organized to enforce acyclic dependencies and fast incremental compilation:

- **Foundation:** `strata-core` (typed IDs, errors, explanations, resource budgets), `strata-config` (versioned TOML + env overrides).
- **Wire & Network:** `strata-protocol` (Protobuf + framing codec), `strata-network` (Tokio TCP, TLS/mTLS, multiplexing, backpressure).
- **Storage & Consensus:** `strata-storage` (WAL, segments, indexes, manifests, recovery, fault-injection FS), `strata-raft` (OpenRaft 0.10.1 adapters, multi-Raft host, streaming snapshots).
- **Cluster & Runtime:** `strata-security` (TLS, AuthN, RBAC, quotas, audit), `strata-controller`, `strata-coordinator`, `strata-broker`.
- **Clients:** `strata-client` (shared transport/metadata/admin client), `strata-producer`, `strata-consumer`, `strata-replay`.
- **Observability & Metadata:** `strata-metrics`, `strata-diagnostics`, `strata-metadata` (PostgreSQL SQLx migrations & projector), `strata-admin`.
- **Applications & Tooling:** `strata-cli` (`stratactl`), `strata-desktop` (Strata Console — `egui`/`eframe`/`egui_plot`/`wgpu`), `strata-bench`, `strata-testkit`.

---

## 7. Verified Dependency Baseline (November 2026)

Core dependency versions:

| Dependency | Target Version | Role | Verification Source |
| :--- | :--- | :--- | :--- |
| Rust Toolchain | `1.100.1` (Edition `2024`) | Pinned via `rust-toolchain.toml` | [Rust 1.100.1 Release](https://blog.rust-lang.org/releases/latest/) |
| `openraft` | `0.10.1` | Raft consensus engine | [crates.io/crates/openraft](https://crates.io/crates/openraft) |
| `egui` / `eframe` | `0.37.0` | Native GPU-accelerated UI (`wgpu` default, `glow` fallback) | [crates.io/crates/eframe](https://crates.io/crates/eframe) |
| `egui_plot` | `0.37.0` | Interactive native time-series plots (matched to `egui 0.37.0`) | [crates.io/crates/egui_plot/versions](https://crates.io/crates/egui_plot/versions) |
| `tokio` | `1.54.1` | Async runtime & TCP networking | [crates.io/crates/tokio](https://crates.io/crates/tokio) |
| `rustls` | `0.23.46` | TLS 1.2/1.3 & mTLS | [docs.rs/crate/rustls/latest](https://docs.rs/crate/rustls/latest) |
| `prost` | `0.14.x` | Protocol Buffers serialization | [docs.rs/sqlx-prost](https://docs.rs/sqlx-prost/latest/sqlx_prost/all.html) |
| `sqlx` | `0.8.x` / `0.9.x` (verify on lockfile generation) | Async PostgreSQL migrations & typed queries | [crates.io/crates/sqlx](https://crates.io/crates/sqlx) |
| `wgpu` | Matched to `eframe 0.37.0` re-export | Hardware-accelerated rendering backend | [docs.rs/wgpu-types](https://docs.rs/wgpu-types/) |

