//! Durable event streaming broker for Strata.
//!
//! Coordinates topic lifecycle (`catalog`), per-partition group-commit disk writers
//! (`group_commit`), partition storage engines with crash recovery (`engine`), and wire
//! protocol RPC routing (`handler`).

pub mod catalog;
pub mod engine;
pub mod group_commit;
pub mod handler;

pub use catalog::{TopicCatalog, TopicDescriptor};
pub use engine::{BrokerEngine, ProduceAck};
pub use group_commit::{GroupCommitConfig, GroupCommitWriter};
pub use handler::BrokerHandler;
