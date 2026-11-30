//! Multi-Raft host managing multiple independent `OpenRaft` consensus groups per broker.

use crate::tcp_network::TcpRaftNetworkFactory;
use strata_network::ClientConfig;

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, RwLock};

use openraft::Config as RaftConfig;
use strata_core::{GroupId, Result, StrataError};
use strata_storage::PartitionLogConfig;

use crate::network::{ClusterRouter, RouterNetworkFactory};
use crate::state_machine::PartitionStateMachine;
use crate::types::StrataRaft;
use crate::wal::RaftWalStore;

/// Hosted consensus group combining the `OpenRaft` handle and its underlying state machine.
#[derive(Clone)]
pub struct HostedGroup {
    /// `OpenRaft` consensus handle for proposing writes and inspecting metrics.
    pub raft: StrataRaft,
    /// Deterministic state machine backed by `strata-storage`.
    pub state_machine: PartitionStateMachine,
}

/// Manages multiple independent Raft consensus groups (`GroupId(0..N)`) on a shared Tokio runtime.
pub struct MultiRaftHost {
    node_id: u64,
    groups: RwLock<HashMap<GroupId, HostedGroup>>,
}

impl MultiRaftHost {
    /// Creates an empty [`MultiRaftHost`] for `node_id`.
    #[must_use]
    pub fn new(node_id: u64) -> Self {
        Self {
            node_id,
            groups: RwLock::new(HashMap::new()),
        }
    }

    /// Spawns and registers a new Raft consensus group backed by durable WAL and `PartitionLog`.
    pub async fn create_group(
        &self,
        group_id: GroupId,
        raft_dir: &Path,
        partition_dir: &Path,
        partition_cfg: PartitionLogConfig,
        router: ClusterRouter,
    ) -> Result<HostedGroup> {
        let raft_cfg = Arc::new(
            RaftConfig {
                heartbeat_interval: 50,
                election_timeout_min: 150,
                election_timeout_max: 300,
                ..RaftConfig::default()
            }
            .validate()
            .map_err(|e| StrataError::Internal(format!("invalid raft config: {e}")))?,
        );

        let wal = RaftWalStore::open(raft_dir)
            .map_err(|e| StrataError::Internal(format!("failed to open raft WAL: {e}")))?;
        let sm =
            PartitionStateMachine::open(partition_dir, partition_cfg).map_err(StrataError::from)?;
        let net_factory = RouterNetworkFactory::new(self.node_id, router.clone());

        let raft = openraft::Raft::new(self.node_id, raft_cfg, net_factory, wal, sm.clone())
            .await
            .map_err(|e| StrataError::Internal(format!("failed to start OpenRaft group: {e}")))?;

        router.register(self.node_id, raft.clone());
        let hosted = HostedGroup {
            raft,
            state_machine: sm,
        };
        let mut guard = self
            .groups
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.insert(group_id, hosted.clone());
        Ok(hosted)
    }

    /// Spawns and registers a new Raft consensus group replicating over real multiplexed TCP sockets.
    pub async fn create_tcp_group(
        &self,
        group_id: GroupId,
        raft_dir: &Path,
        partition_dir: &Path,
        partition_cfg: PartitionLogConfig,
        client_cfg: ClientConfig,
    ) -> Result<HostedGroup> {
        let raft_cfg = Arc::new(
            RaftConfig {
                heartbeat_interval: 50,
                election_timeout_min: 150,
                election_timeout_max: 300,
                ..RaftConfig::default()
            }
            .validate()
            .map_err(|e| StrataError::Internal(format!("invalid raft config: {e}")))?,
        );

        let wal = RaftWalStore::open(raft_dir)
            .map_err(|e| StrataError::Internal(format!("failed to open raft WAL: {e}")))?;
        let sm =
            PartitionStateMachine::open(partition_dir, partition_cfg).map_err(StrataError::from)?;
        let net_factory = TcpRaftNetworkFactory::new(group_id, client_cfg);

        let raft = openraft::Raft::new(self.node_id, raft_cfg, net_factory, wal, sm.clone())
            .await
            .map_err(|e| StrataError::Internal(format!("failed to start OpenRaft group: {e}")))?;

        let hosted = HostedGroup {
            raft,
            state_machine: sm,
        };
        let mut guard = self
            .groups
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.insert(group_id, hosted.clone());
        Ok(hosted)
    }

    /// Retrieves a hosted consensus group by [`GroupId`].
    #[must_use]
    pub fn get_group(&self, group_id: GroupId) -> Option<HostedGroup> {
        let guard = self
            .groups
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.get(&group_id).cloned()
    }

    /// Shuts down all hosted Raft groups cleanly.
    pub async fn shutdown_all(&self) {
        let groups: Vec<HostedGroup> = {
            let mut guard = self
                .groups
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.drain().map(|(_, g)| g).collect()
        };
        for group in groups {
            let _ = group.raft.shutdown().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::time::Duration;

    use openraft::BasicNode;
    use strata_core::{ClusterId, EventOffset, PartitionId, TopicId};
    use strata_testkit::TestWorkspace;

    use super::*;
    use crate::types::{PartitionCommand, PartitionResponse, ReplicatedRecord};

    async fn wait_for_leader(groups: &[HostedGroup], exclude: Option<usize>) -> usize {
        for _ in 0..100 {
            for (idx, g) in groups.iter().enumerate() {
                if exclude == Some(idx) {
                    continue;
                }
                if g.raft.current_leader().await == Some(idx as u64 + 1) {
                    return idx;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("cluster failed to elect a leader within timeout");
    }

    fn make_cmd(seq: u32, payload: &[u8]) -> PartitionCommand {
        PartitionCommand::AppendBatch {
            broker_timestamp_ms: 1_700_000_000_000 + i64::from(seq) * 1000,
            producer_id: 1,
            producer_epoch: 0,
            base_sequence: seq,
            records: vec![ReplicatedRecord {
                key: format!("k{seq}").into_bytes(),
                value: payload.to_vec(),
                timestamp_delta_ms: 0,
            }],
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn three_node_cluster_replicates_survives_leader_isolation_and_catches_up() {
        let ws = TestWorkspace::new("raft-3node").unwrap();
        let router = ClusterRouter::new();
        let pcfg = PartitionLogConfig {
            cluster_id: ClusterId::new(),
            topic_id: TopicId::new(),
            partition_id: PartitionId::new(0),
            segment_max_bytes: 1024 * 1024,
            index_interval_bytes: 4096,
            max_frame_bytes: 1024 * 1024,
            max_decompressed_bytes: 1024 * 1024,
        };

        let hosts = [
            MultiRaftHost::new(1),
            MultiRaftHost::new(2),
            MultiRaftHost::new(3),
        ];
        let mut groups = Vec::new();
        for (i, host) in hosts.iter().enumerate() {
            let id = i + 1;
            let g = host
                .create_group(
                    GroupId::new(1),
                    &ws.path().join(format!("n{id}-wal")),
                    &ws.path().join(format!("n{id}-seg")),
                    pcfg,
                    router.clone(),
                )
                .await
                .unwrap();
            groups.push(g);
        }

        let members: BTreeMap<u64, BasicNode> = (1..=3)
            .map(|id| (id, BasicNode::new(format!("127.0.0.1:909{id}"))))
            .collect();
        groups[0].raft.initialize(members).await.unwrap();

        let leader_idx = wait_for_leader(&groups, None).await;
        let resp1 = groups[leader_idx]
            .raft
            .client_write(make_cmd(0, b"replicated-event-1"))
            .await
            .unwrap();
        assert_eq!(
            resp1.data,
            PartitionResponse::AppendAck {
                base_offset: EventOffset::new(0),
                high_watermark: EventOffset::new(1),
            }
        );

        // Isolate current leader; remaining 2/3 majority must elect a new leader and commit.
        let old_leader_id = leader_idx as u64 + 1;
        router.isolate(old_leader_id);
        let new_leader_idx = wait_for_leader(&groups, Some(leader_idx)).await;
        assert_ne!(new_leader_idx, leader_idx);

        let resp2 = groups[new_leader_idx]
            .raft
            .client_write(make_cmd(1, b"failover-event-2"))
            .await
            .unwrap();
        assert_eq!(
            resp2.data,
            PartitionResponse::AppendAck {
                base_offset: EventOffset::new(1),
                high_watermark: EventOffset::new(2),
            }
        );

        // Heal old leader and verify it catches up to offset 2 in its strata-storage PartitionLog.
        router.heal(old_leader_id);
        for _ in 0..80 {
            let next = groups[leader_idx]
                .state_machine
                .partition_log()
                .lock()
                .unwrap()
                .next_offset();
            if next == EventOffset::new(2) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(
            groups[leader_idx]
                .state_machine
                .partition_log()
                .lock()
                .unwrap()
                .next_offset(),
            EventOffset::new(2)
        );

        for host in &hosts {
            host.shutdown_all().await;
        }
    }
}
