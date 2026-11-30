-- Strata Non-Authoritative Operational Projection Schema (PostgreSQL)
-- Authoritative streaming state lives exclusively in OpenRaft and strata-storage.

CREATE TABLE IF NOT EXISTS projection_checkpoints (
    projector_name TEXT PRIMARY KEY,
    last_raft_index BIGINT NOT NULL DEFAULT 0,
    last_raft_term BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS broker_inventory (
    broker_id BIGINT PRIMARY KEY,
    cluster_id UUID NOT NULL,
    failure_domain TEXT NOT NULL,
    client_addr TEXT NOT NULL,
    status TEXT NOT NULL,
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS topic_projections (
    topic_id UUID PRIMARY KEY,
    topic_name TEXT NOT NULL UNIQUE,
    partition_count INTEGER NOT NULL,
    replication_factor INTEGER NOT NULL,
    lifecycle_state TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS partition_assignments (
    topic_id UUID NOT NULL REFERENCES topic_projections(topic_id) ON DELETE CASCADE,
    partition_id INTEGER NOT NULL,
    leader_broker_id BIGINT,
    replica_broker_ids BIGINT[] NOT NULL,
    high_watermark BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (topic_id, partition_id)
);

CREATE TABLE IF NOT EXISTS consumer_group_projections (
    group_id TEXT NOT NULL,
    topic_name TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    generation_id INTEGER NOT NULL,
    committed_offset BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (group_id, topic_name, partition_id)
);

CREATE TABLE IF NOT EXISTS audit_events (
    id BIGSERIAL PRIMARY KEY,
    occurred_at TIMESTAMPTZ NOT NULL,
    principal_id TEXT NOT NULL,
    tenant TEXT NOT NULL,
    action TEXT NOT NULL,
    resource TEXT NOT NULL,
    allowed BOOLEAN NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_audit_events_occurred_at ON audit_events (occurred_at DESC);
CREATE INDEX IF NOT EXISTS idx_audit_events_tenant ON audit_events (tenant, occurred_at DESC);
