//! Durable single-node event streaming broker for Strata.
//!
//! Coordinates topic lifecycle (`catalog`), partition storage engines with crash recovery
//! (`engine`), and wire protocol RPC routing (`handler`).

pub mod catalog;
pub mod engine;
pub mod handler;

pub use catalog::{TopicCatalog, TopicDescriptor};
pub use engine::{BrokerEngine, ProduceAck};
pub use handler::BrokerHandler;
