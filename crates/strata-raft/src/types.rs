//! Deterministic `OpenRaft` `0.10.1` type configuration and partition commands.

use std::fmt;

use serde::{Deserialize, Serialize};
use strata_core::EventOffset;

/// Single deterministic event record replicated through Raft.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicatedRecord {
    /// Optional binary key.
    pub key: Vec<u8>,
    /// Binary payload value.
    pub value: Vec<u8>,
    /// Timestamp delta relative to batch `broker_timestamp_ms`.
    pub timestamp_delta_ms: i64,
}

/// Deterministic command replicated by a Partition Raft group.
///
/// Contains all leader-assigned fields (such as `broker_timestamp_ms`) so every replica
/// applies the exact same bytes without calling local clocks or RNGs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PartitionCommand {
    /// Appends a batch of records deterministically to the materialized partition event log.
    AppendBatch {
        /// Leader-assigned UTC epoch timestamp in milliseconds.
        broker_timestamp_ms: i64,
        /// Producer identity (`0` if non-idempotent).
        producer_id: u64,
        /// Producer fencing epoch.
        producer_epoch: u32,
        /// Starting sequence number.
        base_sequence: u32,
        /// Records to materialize atomically.
        records: Vec<ReplicatedRecord>,
    },
    /// No-op barrier command.
    Noop,
}

impl fmt::Display for PartitionCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AppendBatch {
                producer_id,
                base_sequence,
                records,
                ..
            } => write!(
                f,
                "AppendBatch(producer={producer_id}, seq={base_sequence}, count={})",
                records.len()
            ),
            Self::Noop => f.write_str("Noop"),
        }
    }
}

/// Response returned after a [`PartitionCommand`] is committed and applied.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PartitionResponse {
    /// Batch durably materialized into the partition log.
    AppendAck {
        /// First logical event offset assigned to the batch.
        base_offset: EventOffset,
        /// Partition high-watermark after materialization.
        high_watermark: EventOffset,
    },
    /// Duplicate idempotent retry detected; no duplicate records were appended.
    DuplicateAck {
        /// Original assigned starting offset.
        base_offset: EventOffset,
        /// Original high-watermark offset.
        high_watermark: EventOffset,
    },
    /// Producer was fenced because its epoch is older than the active epoch.
    ProducerFenced {
        /// Current authoritative epoch for the producer.
        current_epoch: u32,
    },
    /// Sequence number jumped ahead of the next expected sequence.
    OutOfOrderSequence {
        /// Expected next sequence number.
        expected_sequence: u32,
    },
    /// No-op acknowledgement.
    Noop,
}

openraft::declare_raft_types!(
    /// Concrete `OpenRaft` `0.10.1` type configuration for Strata partition consensus groups.
    pub StrataTypeConfig:
        D = PartitionCommand,
        R = PartitionResponse,
        Node = openraft::BasicNode,
);

/// Type alias for a Strata `OpenRaft` node handle bound to [`crate::PartitionStateMachine`].
pub type StrataRaft = openraft::Raft<StrataTypeConfig, crate::state_machine::PartitionStateMachine>;
