# ADR-0003: Original Segmented Storage Engine and Raft WAL Separation

- **Status:** Accepted
- **Date:** 2026-11-28

## Context
Delegating primary event storage to RocksDB, SQLite, or PostgreSQL introduces opaque compaction behavior, write amplification, and poor control over sequential streaming I/O, offline inspection, and torn-write recovery semantics.

## Decision
1. Implement Strata's own segmented append-only storage engine (`strata-storage`) with byte-level documented formats (`docs/storage/FORMAT_SPEC.md`).
2. Maintain strictly separate durable **Raft Journal segments (`.rwal`)** and **Materialized Partition Event segments (`.seg`)** with reconstructible sparse offset (`.oidx`) and timestamp (`.tidx`) indexes and atomic `manifest.bin` files.
3. Decouple logical event offsets (`EventOffset`) from internal Raft log indexes (`RaftLogIndex`).
4. Distinguish recoverable unacknowledged torn tails from corruption of previously committed records (fail safely into `StorageDegraded` with structured explanations).
5. Execute all blocking storage I/O on dedicated bounded storage worker threads, never on Tokio reactor threads.

## Consequences
- Complete transparency for offline inspection (`stratactl storage inspect|verify`) without needing a running cluster.
- Predictable sequential disk I/O and safe cross-platform retention (deferred unlink via `Arc<SegmentReader>` for Windows 11 compatibility).
- Higher initial engineering effort in Phases 2–3, mitigated by Proptest invariants, LibFuzzer parsers, and fault-injection filesystem abstractions.
