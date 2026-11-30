# Changelog

All notable changes to Strata are documented in this file. This project follows [Semantic Versioning](https://semver.org/).

## [0.1.0] - 2026-11-30

### Added
- **Core & Configuration (`strata-core`, `strata-config`)**: Typed domain IDs, byte-based `ResourceBudget`, structured `OperationalExplanation`, and TOML/environment configuration validation with fail-closed production checks.
- **Segmented Storage (`strata-storage`)**: 64-byte CRC32C segment headers, length-prefixed verified record batches, sparse offset (`.oidx`) and timestamp (`.tidx`) indexes, atomic manifests, crash recovery, retention, and strict read-only offline inspection.
- **Wire Protocol & Networking (`strata-protocol`, `strata-network`)**: 20-byte framed Protobuf v1 transport with pre-allocation size guards, full-duplex multiplexed client, and bounded-admission TCP server.
- **Consensus & Idempotency (`strata-raft`)**: `OpenRaft 0.10` durable CRC32C WAL, replay-safe partition state machine, snapshots, `MultiRaftHost`, and persisted `IdempotencyTable` for duplicate suppression and epoch fencing.
- **Broker, Coordinator & SDKs (`strata-broker`, `strata-coordinator`, `strata-client`, `strata-producer`, `strata-consumer`)**: Runnable broker daemon with atomic topic catalog, consumer group rebalancing (`Range` / `RoundRobin`) with generation fencing, and async producer/consumer SDKs.
- **Security, Diagnostics & Projections (`strata-security`, `strata-diagnostics`, `migrations/`)**: RBAC authorization, tenant isolation, per-tenant byte quotas, audit events, sanitized offline `DiagnosticBundle` export, and PostgreSQL projection schema.
- **Operations, Replay & Benchmarking (`strata-cli`, `strata-desktop`, `strata-replay`, `strata-bench`, `deploy/`)**: `stratactl` CLI, native GPU-accelerated `strata-console` desktop app (`egui`/`eframe`/`wgpu`), isolated event replay engine, reproducible latency/throughput benchmark runner, and Docker/systemd/Kubernetes deployment manifests.
