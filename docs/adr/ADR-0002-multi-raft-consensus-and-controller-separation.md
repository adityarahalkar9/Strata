# ADR-0002: Multi-Raft Consensus and Replicated Metadata Controller Separation

- **Status:** Accepted
- **Date:** 2026-11-28

## Context
Event streaming engines require both linearizable cluster metadata (topics, assignments, ACLs, consumer groups) and scalable per-partition replication. Relying on an external ZooKeeper/etcd cluster increases operational burden for edge and small-team deployments, while a single global Raft group bottlenecks data-plane throughput.

## Decision
1. Embed an authoritative **Replicated Metadata Controller** as `GroupId(0)` using `openraft 0.10.1`.
2. Run each replicated topic partition as an independent Raft consensus group (`GroupId(1..N)`).
3. Host all Raft groups in a shared **Multi-Raft runtime** sharing Tokio worker threads, multiplexed mTLS TCP connections, and bounded snapshot concurrency semaphores.
4. Coordinate cross-group operations (topic creation, partition expansion, reassignment, deletion) using explicit, recoverable controller state-machine transitions rather than assuming cross-group atomicity.

## Consequences
- Zero external consensus dependencies (no ZooKeeper/etcd required).
- Strong per-partition ordering and quorum durability without global data-plane contention.
- Clear documentation that cross-partition global ordering and cross-group atomic transactions are explicitly not provided.
