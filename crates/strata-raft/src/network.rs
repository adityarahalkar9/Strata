//! `OpenRaft` `0.10.1` `RaftNetworkV2` implementation with fault-injectable cluster routing.

use std::collections::{HashMap, HashSet};
use std::future::{Future, ready};
use std::io::{self, Cursor};
use std::sync::{Arc, RwLock};

use openraft::error::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory, v2::RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, VoteRequest, VoteResponse,
};
use openraft::storage::Snapshot;
use openraft::type_config::alias::{CommittedLeaderIdOf, MembershipOf, VoteOf};
use openraft::{BasicNode, OptionalSend};

use crate::types::{StrataRaft, StrataTypeConfig};

type StrataSnapshot = Snapshot<
    CommittedLeaderIdOf<StrataTypeConfig>,
    MembershipOf<StrataTypeConfig>,
    Cursor<Vec<u8>>,
>;

/// In-process multi-node Raft RPC router with deterministic network-partition fault injection.
#[derive(Default, Clone)]
pub struct ClusterRouter {
    nodes: Arc<RwLock<HashMap<u64, StrataRaft>>>,
    isolated: Arc<RwLock<HashSet<u64>>>,
}

impl ClusterRouter {
    /// Creates an empty [`ClusterRouter`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a Raft node handle with the router.
    pub fn register(&self, node_id: u64, raft: StrataRaft) {
        let mut guard = self
            .nodes
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.insert(node_id, raft);
    }

    /// Isolates `node_id` from all peers (simulating a symmetric network partition).
    pub fn isolate(&self, node_id: u64) {
        let mut guard = self
            .isolated
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.insert(node_id);
    }

    /// Restores network connectivity for `node_id`.
    pub fn heal(&self, node_id: u64) {
        let mut guard = self
            .isolated
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.remove(&node_id);
    }

    fn resolve_target(&self, from: u64, target: u64) -> Option<StrataRaft> {
        let iso = self
            .isolated
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if iso.contains(&from) || iso.contains(&target) {
            return None;
        }
        let nodes = self
            .nodes
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        nodes.get(&target).cloned()
    }
}

/// Factory creating [`RouterNetwork`] clients scoped to a specific source `node_id`.
#[derive(Clone)]
pub struct RouterNetworkFactory {
    from_node: u64,
    router: ClusterRouter,
}

impl RouterNetworkFactory {
    /// Creates a network factory for `from_node`.
    #[must_use]
    pub const fn new(from_node: u64, router: ClusterRouter) -> Self {
        Self { from_node, router }
    }
}

impl RaftNetworkFactory<StrataTypeConfig> for RouterNetworkFactory {
    type Network = RouterNetwork;

    fn new_client(
        &mut self,
        target: u64,
        _node: &BasicNode,
    ) -> impl Future<Output = Self::Network> {
        ready(RouterNetwork {
            from_node: self.from_node,
            target_node: target,
            router: self.router.clone(),
        })
    }
}

/// Per-peer `RaftNetworkV2` client forwarding Raft RPCs through [`ClusterRouter`].
pub struct RouterNetwork {
    from_node: u64,
    target_node: u64,
    router: ClusterRouter,
}

fn unreachable_err() -> Unreachable<StrataTypeConfig> {
    Unreachable::new(&io::Error::new(
        io::ErrorKind::NotConnected,
        "peer isolated or unreachable",
    ))
}

impl RaftNetworkV2<StrataTypeConfig> for RouterNetwork {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<StrataTypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendResult<StrataTypeConfig>, RPCError<StrataTypeConfig>> {
        let Some(target) = self.router.resolve_target(self.from_node, self.target_node) else {
            return Err(RPCError::Unreachable(unreachable_err()));
        };
        target
            .append_entries(rpc)
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<StrataTypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<StrataTypeConfig>, RPCError<StrataTypeConfig>> {
        let Some(target) = self.router.resolve_target(self.from_node, self.target_node) else {
            return Err(RPCError::Unreachable(unreachable_err()));
        };
        target
            .vote(rpc)
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<StrataTypeConfig>,
        snapshot: StrataSnapshot,
        _cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<StrataTypeConfig>, StreamingError<StrataTypeConfig>> {
        let Some(target) = self.router.resolve_target(self.from_node, self.target_node) else {
            return Err(StreamingError::Unreachable(unreachable_err()));
        };
        target
            .install_full_snapshot(vote, snapshot)
            .await
            .map_err(|e| StreamingError::Unreachable(Unreachable::new(&e)))
    }
}
