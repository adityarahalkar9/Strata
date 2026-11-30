//! `OpenRaft` consensus foundations, durable WAL, and multi-Raft hosting for Strata.
//!
//! Provides:
//! - Deterministic Raft command/response types (`types`)
//! - Persisted producer idempotency and epoch fencing (`idempotency`)
//! - Durable on-disk Raft WAL & vote persistence (`wal`)
//! - Replay-safe partition state machine backed by `strata-storage` (`state_machine`)
//! - In-process fault-injectable `RaftNetworkV2` router (`network`)
//! - Multiplexed TCP `RaftNetworkV2` client and `FrameHandler` server (`tcp_network`)
//! - Multi-Raft group host managing `GroupId(0..N)` on a shared Tokio runtime (`multi_raft`)

pub mod idempotency;
pub mod multi_raft;
pub mod network;
pub mod state_machine;
pub mod tcp_network;
pub mod types;
pub mod wal;

pub use idempotency::{IdempotencyDecision, IdempotencyTable, ProducerState};
pub use multi_raft::MultiRaftHost;
pub use network::{ClusterRouter, RouterNetwork, RouterNetworkFactory};
pub use state_machine::PartitionStateMachine;
pub use tcp_network::{TcpRaftHandler, TcpRaftNetwork, TcpRaftNetworkFactory};
pub use types::{
    PartitionCommand, PartitionResponse, ReplicatedRecord, StrataRaft, StrataTypeConfig,
};
pub use wal::RaftWalStore;
