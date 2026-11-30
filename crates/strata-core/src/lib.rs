//! Core domain primitives shared across all Strata crates.
//!
//! This crate defines:
//! - Strongly typed identifiers (`ClusterId`, `BrokerId`, `TopicId`, `PartitionId`,
//!   `GroupId`, `EventOffset`, `RaftLogIndex`, `ProducerId`, `ProducerEpoch`, `TenantId`)
//! - Redacted secret wrapper (`SecretString`)
//! - Structured operational explanations (`OperationalExplanation`)
//! - Unified domain error types (`StrataError`, `Result`)
//! - Bounded byte-based resource budgets (`ResourceBudget`, `BudgetPermit`)
//! - Structured tracing initialization (`telemetry`)

pub mod budget;
pub mod error;
pub mod explanation;
pub mod ids;
pub mod telemetry;

pub use budget::{BudgetPermit, ResourceBudget};
pub use error::{Result, StrataError};
pub use explanation::{ExplanationReason, OperationalExplanation};
pub use ids::{
    BrokerId, ClusterId, EventOffset, GroupId, PartitionId, ProducerEpoch, ProducerId,
    RaftLogIndex, SecretString, TenantId, TopicId,
};
