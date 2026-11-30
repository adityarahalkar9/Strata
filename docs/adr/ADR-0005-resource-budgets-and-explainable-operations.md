# ADR-0005: Explicit Resource Budgets and Explainable Distributed Operations

- **Status:** Accepted
- **Date:** 2026-11-28

## Context
Traditional distributed streaming brokers often fail under overload via unbounded memory growth (OOM kills) and return opaque error codes (`NOT_LEADER_OR_FOLLOWER`, `REQUEST_TIMED_OUT`) that force operators to correlate scattered raw logs across nodes.

## Decision
1. Enforce explicit, configurable resource budgets across broker memory, network ingress/egress buffers, replication queues, concurrent requests, storage worker queues, and disk usage using bounded channels and byte-based semaphores (`strata-core`, `strata-network`, `strata-broker`).
2. Introduce a first-class `OperationalExplanation` data model returned on errors, backpressure events, producer fencing, consumer rebalances, lagging replicas, blocked retention, quorum loss, and storage degradation.
3. Surface these structured explanations uniformly across the wire protocol, Admin API, `stratactl cluster diagnose`, sanitized diagnostic bundles, and `Strata Console`.

## Consequences
- Overload degrades predictably and observably rather than crashing brokers.
- Faster incident diagnosis for small engineering teams and edge deployments without relying on external commercial APM suites.
