# ADR-0004: PostgreSQL as a Non-Authoritative Operational Projection

- **Status:** Accepted
- **Date:** 2026-11-28

## Context
Operators need rich relational queries over cluster history, broker inventory, topic/partition topology, consumer group lag history, administrative audit trails, and benchmark runs. However, coupling the streaming hot path to an external RDBMS compromises availability and creates split-brain state risks.

## Decision
1. Keep all authoritative streaming and cluster configuration state strictly inside OpenRaft (`GroupId(0)` and `GroupId(1..N)`) and Strata's durable storage engine.
2. Use PostgreSQL via `sqlx` (`strata-metadata`) exclusively as an asynchronous, idempotent, checkpointed **operational projection**.
3. Never place PostgreSQL on the event publish/fetch hot path.
4. Design projection recovery to be compatible with Raft log purging and snapshots: if PostgreSQL falls behind purged Raft logs, the projector rebuilds current state from a controller/partition snapshot rather than forcing unbounded Raft log retention.

## Consequences
- Temporary PostgreSQL outages never halt event publishing, consumption, or Raft consensus.
- Clean separation between reconstructible state (topics, assignments, groups) and append-only historical audit/benchmark records (which require separate retention policies).
