# Strata

Strata is a distributed event streaming and durable segmented storage engine written in Rust (`Edition 2024`, MSRV `1.100.1`, `#![forbid(unsafe_code)]`).

## Highlights

- **Segmented Storage Engine (`strata-storage`)**: 64-byte CRC32C-protected segment headers, length-prefixed verified record batches, sparse offset (`.oidx`) and timestamp (`.tidx`) indexes, atomic manifests, crash recovery without silent committed-data truncation, and strict read-only offline inspection.
- **Multi-Raft Consensus (`strata-raft`)**: `OpenRaft 0.10` partition replication with durable CRC32C WAL, replay-safe state machine, snapshots, and idempotent producer deduplication & epoch fencing.
- **Bounded-Resource Wire Protocol (`strata-protocol`, `strata-network`)**: 20-byte framed Protobuf v1 transport with pre-allocation size guards, full-duplex multiplexing, and byte-based resource budgets.
- **Operational Explainability & Diagnostics (`strata-core`, `strata-diagnostics`)**: Structured `OperationalExplanation` payloads surfaced across protocol errors, CLI output, sanitized offline diagnostic bundles, and the desktop console.
- **Native GPU Console (`strata-desktop` / `strata-console`)**: Native `egui` + `eframe` + `wgpu` desktop management console with non-blocking Tokio networking, live RTT telemetry plots, topology view, topic/event explorer, offline storage verifier, and diagnostic bundle viewer.
- **Safe Event Replay & Benchmarking (`strata-replay`, `strata-bench`)**: Production-isolated `replay-` group replay engine with dry-run & rate limits, plus reproducible latency/throughput benchmarking with JSON and CSV export.

## Workspace Layout

| Crate | Purpose |
| --- | --- |
| `strata-core` | Domain IDs, errors, byte-based `ResourceBudget`, `OperationalExplanation` |
| `strata-config` | Strict TOML/env config validation with fail-closed production guardrails |
| `strata-storage` | Segmented append-only log, sparse indexes, recovery, retention |
| `strata-protocol` | Versioned binary framing & Protobuf v1 wire messages |
| `strata-network` | Streaming TCP framing, multiplexed client, bounded-admission server |
| `strata-raft` | `OpenRaft` WAL, partition state machine, idempotency table, multi-Raft host |
| `strata-coordinator` | Consumer group membership, `Range`/`RoundRobin` rebalancing, generation fencing |
| `strata-security` | RBAC authorization, tenant isolation, rate quotas, audit events |
| `strata-diagnostics` | Sanitized offline diagnostic bundles (secrets & payloads excluded) |
| `strata-broker` | Runnable broker daemon with atomic topic catalog and RPC handler |
| `strata-client` | Shared async broker client with handshake negotiation |
| `strata-producer` | Partition routing (key hash / round-robin / fixed) and bounded retries |
| `strata-consumer` | High-level consumer SDK with pause/resume, lag tracking, and replay seek |
| `strata-replay` | Rate-limited, production-isolated event replay engine |
| `strata-bench` | Reproducible latency percentile (`p50`/`p95`/`p99`/`p99.9`) & throughput CLI |
| `strata-cli` | `stratactl` administration & offline storage verification CLI |
| `strata-desktop` | `strata-console` native GPU-accelerated `egui`/`wgpu` desktop console |
| `strata-testkit` | Deterministic temporary test workspaces |

## Quick Start

```bash
# Run formatting, strict clippy, tests, and docs
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --locked

# Start a single-node local broker
cargo run -p strata-broker -- configs/dev-single-node.toml

# Launch the native GPU Strata Console (in another terminal)
cargo run -p strata-desktop --bin strata-console

# Administer or inspect storage offline with stratactl
cargo run -p strata-cli -- config validate configs/dev-single-node.toml
cargo run -p strata-cli -- topic create orders --partitions 4
cargo run -p strata-cli -- produce orders --key order-1 --value '{"total":42}'
cargo run -p strata-cli -- consume orders --partition 0 --offset 0

# Run a reproducible benchmark
cargo run --release -p strata-bench -- --events 5000 --payload-bytes 1024 --batch-size 32
```

## Documentation & Specifications

- [System Architecture](docs/architecture.md)
- [Storage Engine Format Specification](docs/storage/FORMAT_SPEC.md)
- [Wire Protocol Specification](docs/protocol/WIRE_PROTOCOL.md)
- [Consensus & Replication Specification](docs/consensus/CONSENSUS_SPEC.md)
- [Architecture Decision Records](docs/adr/)
- [Deployment Manifests](deploy/) (Docker, Docker Compose, systemd, Kubernetes)

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
