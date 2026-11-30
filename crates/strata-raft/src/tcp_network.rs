//! Multiplexed TCP `RaftNetworkV2` client and `FrameHandler` server for multi-node `OpenRaft`.

use std::future::{Future, ready};
use std::io::{self, Cursor};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use openraft::error::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory, v2::RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, StreamAppendResult, VoteRequest,
    VoteResponse,
};
use openraft::storage::{Snapshot, SnapshotMeta};
use openraft::type_config::alias::{CommittedLeaderIdOf, MembershipOf, VoteOf};
use openraft::{BasicNode, OptionalSend};
use prost::Message;
use serde::{Deserialize, Serialize};
use strata_core::GroupId;
use strata_network::{ClientConfig, FrameHandler, MultiplexedClient};
use strata_protocol::{ErrorEnvelope, Frame, Opcode, RaftRpcEnvelope};

use crate::multi_raft::MultiRaftHost;
use crate::types::StrataTypeConfig;

type StrataSnapshot = Snapshot<
    CommittedLeaderIdOf<StrataTypeConfig>,
    MembershipOf<StrataTypeConfig>,
    Cursor<Vec<u8>>,
>;

type StrataSnapshotMeta =
    SnapshotMeta<CommittedLeaderIdOf<StrataTypeConfig>, MembershipOf<StrataTypeConfig>>;

#[derive(Debug, Serialize, Deserialize)]
struct InstallSnapshotPayload {
    vote: VoteOf<StrataTypeConfig>,
    meta: StrataSnapshotMeta,
    data: Vec<u8>,
}

/// TCP replication listener handler routing incoming Raft RPC frames to [`MultiRaftHost`].
pub struct TcpRaftHandler {
    host: Arc<MultiRaftHost>,
}

impl TcpRaftHandler {
    /// Creates a [`TcpRaftHandler`] serving all Raft groups hosted by `host`.
    #[must_use]
    pub const fn new(host: Arc<MultiRaftHost>) -> Self {
        Self { host }
    }

    async fn dispatch(&self, req: Frame) -> Frame {
        let op = req.header.opcode;
        let corr = req.header.correlation_id;

        let Ok(env) = RaftRpcEnvelope::decode(req.payload.as_ref()) else {
            return raft_err(op, corr, "invalid RaftRpcEnvelope protobuf");
        };
        let Some(group) = self.host.get_group(GroupId::new(env.group_id)) else {
            return raft_err(op, corr, &format!("raft group {} not hosted", env.group_id));
        };

        match op {
            Opcode::RaftAppendEntries => {
                let Ok(rpc) =
                    serde_json::from_slice::<AppendEntriesRequest<StrataTypeConfig>>(&env.payload)
                else {
                    return raft_err(op, corr, "failed to decode AppendEntriesRequest");
                };
                match group.raft.append_entries(rpc).await {
                    Ok(result) => {
                        let wire_resp: StreamAppendResult<StrataTypeConfig> =
                            result.map_err(Into::into);
                        json_ok(op, corr, &wire_resp)
                    }
                    Err(e) => raft_err(op, corr, &e.to_string()),
                }
            }
            Opcode::RaftVote => {
                let Ok(rpc) = serde_json::from_slice::<VoteRequest<StrataTypeConfig>>(&env.payload)
                else {
                    return raft_err(op, corr, "failed to decode VoteRequest");
                };
                match group.raft.vote(rpc).await {
                    Ok(resp) => json_ok(op, corr, &resp),
                    Err(e) => raft_err(op, corr, &e.to_string()),
                }
            }
            Opcode::RaftInstallSnapshot => {
                let Ok(snap_req) = serde_json::from_slice::<InstallSnapshotPayload>(&env.payload)
                else {
                    return raft_err(op, corr, "failed to decode InstallSnapshotPayload");
                };
                let snapshot = Snapshot {
                    meta: snap_req.meta,
                    snapshot: Cursor::new(snap_req.data),
                };
                match group
                    .raft
                    .install_full_snapshot(snap_req.vote, snapshot)
                    .await
                {
                    Ok(resp) => json_ok(op, corr, &resp),
                    Err(e) => raft_err(op, corr, &e.to_string()),
                }
            }
            _ => raft_err(op, corr, "unsupported opcode on Raft replication listener"),
        }
    }
}

impl FrameHandler for TcpRaftHandler {
    fn handle(&self, request: Frame) -> Pin<Box<dyn Future<Output = Frame> + Send + '_>> {
        Box::pin(self.dispatch(request))
    }
}

/// `OpenRaft` `RaftNetworkFactory` dialing peers over multiplexed `strata-network` TCP sockets.
#[derive(Clone)]
pub struct TcpRaftNetworkFactory {
    group_id: GroupId,
    client_cfg: ClientConfig,
}

impl TcpRaftNetworkFactory {
    /// Creates a TCP network factory for `group_id`.
    #[must_use]
    pub const fn new(group_id: GroupId, client_cfg: ClientConfig) -> Self {
        Self {
            group_id,
            client_cfg,
        }
    }
}

impl RaftNetworkFactory<StrataTypeConfig> for TcpRaftNetworkFactory {
    type Network = TcpRaftNetwork;

    fn new_client(
        &mut self,
        _target: u64,
        node: &BasicNode,
    ) -> impl Future<Output = Self::Network> {
        ready(TcpRaftNetwork {
            group_id: self.group_id,
            peer_addr: node.addr.clone(),
            client_cfg: self.client_cfg,
            conn: None,
        })
    }
}

/// Per-peer multiplexed TCP `RaftNetworkV2` client with automatic lazy reconnect.
pub struct TcpRaftNetwork {
    group_id: GroupId,
    peer_addr: String,
    client_cfg: ClientConfig,
    conn: Option<MultiplexedClient>,
}

impl TcpRaftNetwork {
    async fn send_raft_rpc<Req, Resp>(
        &mut self,
        opcode: Opcode,
        req: &Req,
        timeout: Duration,
    ) -> std::result::Result<Resp, Unreachable<StrataTypeConfig>>
    where
        Req: Serialize,
        Resp: for<'de> Deserialize<'de>,
    {
        let payload = serde_json::to_vec(req).map_err(|e| {
            Unreachable::new(&io::Error::new(
                io::ErrorKind::InvalidData,
                format!("serialize raft rpc: {e}"),
            ))
        })?;
        let env = RaftRpcEnvelope {
            group_id: self.group_id.as_u64(),
            payload: Bytes::from(payload),
        };
        let wire_bytes = Bytes::from(env.encode_to_vec());

        if self.conn.is_none() {
            let addr: SocketAddr = self.peer_addr.parse().map_err(|e| {
                Unreachable::new(&io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("invalid peer addr '{}': {e}", self.peer_addr),
                ))
            })?;
            let client = MultiplexedClient::connect(addr, self.client_cfg)
                .await
                .map_err(|e| Unreachable::new(&io::Error::other(e.to_string())))?;
            self.conn = Some(client);
        }

        let Some(client) = self.conn.as_ref() else {
            return Err(Unreachable::new(&io::Error::new(
                io::ErrorKind::NotConnected,
                "missing peer TCP client",
            )));
        };

        let frame = match client.send_request(opcode, wire_bytes, timeout).await {
            Ok(f) => f,
            Err(e) => {
                // Drop broken connection so the next RPC triggers a fresh TCP connect.
                self.conn = None;
                return Err(Unreachable::new(&io::Error::other(e.to_string())));
            }
        };

        if frame.header.flags.is_error() {
            let msg = ErrorEnvelope::decode(frame.payload.as_ref())
                .map_or_else(|_| "remote raft error".to_owned(), |e| e.message);
            return Err(Unreachable::new(&io::Error::other(msg)));
        }

        serde_json::from_slice(&frame.payload).map_err(|e| {
            Unreachable::new(&io::Error::new(
                io::ErrorKind::InvalidData,
                format!("decode raft response: {e}"),
            ))
        })
    }
}

impl RaftNetworkV2<StrataTypeConfig> for TcpRaftNetwork {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<StrataTypeConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<StrataTypeConfig>, RPCError<StrataTypeConfig>> {
        let wire_resp: StreamAppendResult<StrataTypeConfig> = self
            .send_raft_rpc(Opcode::RaftAppendEntries, &rpc, option.hard_ttl())
            .await
            .map_err(RPCError::Unreachable)?;
        Ok(wire_resp.map_err(Into::into))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<StrataTypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<StrataTypeConfig>, RPCError<StrataTypeConfig>> {
        self.send_raft_rpc(Opcode::RaftVote, &rpc, option.hard_ttl())
            .await
            .map_err(RPCError::Unreachable)
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<StrataTypeConfig>,
        snapshot: StrataSnapshot,
        _cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<StrataTypeConfig>, StreamingError<StrataTypeConfig>> {
        let req = InstallSnapshotPayload {
            vote,
            meta: snapshot.meta,
            data: snapshot.snapshot.into_inner(),
        };
        self.send_raft_rpc(Opcode::RaftInstallSnapshot, &req, option.hard_ttl())
            .await
            .map_err(StreamingError::Unreachable)
    }
}

fn json_ok<T: Serialize>(op: Opcode, corr: u64, resp: &T) -> Frame {
    match serde_json::to_vec(resp) {
        Ok(bytes) => Frame::response(op, corr, Bytes::from(bytes)),
        Err(e) => raft_err(op, corr, &format!("failed to encode raft response: {e}")),
    }
}

fn raft_err(op: Opcode, corr: u64, message: &str) -> Frame {
    let env = ErrorEnvelope::new("raft_error", true, message, None);
    Frame::error_response(op, corr, Bytes::from(env.encode_to_vec()))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use strata_core::{ClusterId, EventOffset, PartitionId, ResourceBudget, TopicId};
    use strata_network::{ServerConfig, TcpServer};
    use strata_storage::PartitionLogConfig;
    use strata_testkit::TestWorkspace;
    use tokio::time::sleep;

    use super::*;
    use crate::types::{PartitionCommand, ReplicatedRecord};

    fn test_log_cfg(cluster_id: ClusterId, topic_id: TopicId) -> PartitionLogConfig {
        PartitionLogConfig {
            cluster_id,
            topic_id,
            partition_id: PartitionId::new(0),
            segment_max_bytes: 1024 * 1024,
            index_interval_bytes: 256,
            max_frame_bytes: 1024 * 1024,
            max_decompressed_bytes: 1024 * 1024,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn three_node_tcp_cluster_replicates_and_survives_leader_crash() {
        let ws = TestWorkspace::new("raft-tcp-3node").unwrap();
        let cluster_id = ClusterId::new();
        let topic_id = TopicId::new();
        let group_id = GroupId::new(1);

        let mut hosts = Vec::new();
        let mut servers: Vec<Option<TcpServer>> = Vec::new();
        let mut members = BTreeMap::new();

        for node_id in 1..=3_u64 {
            let host = Arc::new(MultiRaftHost::new(node_id));
            let server = TcpServer::bind_and_serve(
                "127.0.0.1:0".parse().unwrap(),
                ServerConfig {
                    max_frame_bytes: 4 * 1024 * 1024,
                    max_connections: 32,
                    max_in_flight_per_conn: 64,
                    budget_acquire_timeout: Duration::from_millis(200),
                    network_budget: ResourceBudget::new("raft_tcp_test", 4 * 1024 * 1024).unwrap(),
                },
                Arc::new(TcpRaftHandler::new(Arc::clone(&host))),
            )
            .await
            .unwrap();
            let addr = server.local_addr().to_string();
            let _ = host
                .create_tcp_group(
                    group_id,
                    &ws.path().join(format!("n{node_id}_wal")),
                    &ws.path().join(format!("n{node_id}_seg")),
                    test_log_cfg(cluster_id, topic_id),
                    ClientConfig::default(),
                )
                .await
                .unwrap();

            members.insert(node_id, BasicNode { addr });
            hosts.push(host);
            servers.push(Some(server));
        }

        let g1 = hosts[0].get_group(group_id).unwrap();
        g1.raft.initialize(members).await.unwrap();

        let leader_idx = wait_for_leader(&hosts, group_id, None).await;
        let leader = hosts[leader_idx].get_group(group_id).unwrap();

        for seq in 0..3_u32 {
            let cmd = PartitionCommand::AppendBatch {
                broker_timestamp_ms: 1_700_000_000_000 + i64::from(seq),
                producer_id: 10,
                producer_epoch: 1,
                base_sequence: seq,
                records: vec![ReplicatedRecord {
                    key: format!("k-{seq}").into_bytes(),
                    value: format!("tcp-msg-{seq}").into_bytes(),
                    timestamp_delta_ms: 0,
                }],
            };
            leader.raft.client_write(cmd).await.unwrap();
        }

        for host in &hosts {
            let g = host.get_group(group_id).unwrap();
            wait_for_offset(&g.state_machine, EventOffset::new(3)).await;
        }

        // Simulate leader crash: abort its TCP server and shut down its Raft group.
        if let Some(srv) = servers[leader_idx].take() {
            srv.abort();
        }
        hosts[leader_idx].shutdown_all().await;

        let new_leader_idx = wait_for_leader(&hosts, group_id, Some(leader_idx)).await;
        assert_ne!(new_leader_idx, leader_idx);

        let new_leader = hosts[new_leader_idx].get_group(group_id).unwrap();
        new_leader
            .raft
            .client_write(PartitionCommand::AppendBatch {
                broker_timestamp_ms: 1_700_000_000_100,
                producer_id: 10,
                producer_epoch: 1,
                base_sequence: 3,
                records: vec![ReplicatedRecord {
                    key: b"k-3".to_vec(),
                    value: b"after-tcp-failover".to_vec(),
                    timestamp_delta_ms: 0,
                }],
            })
            .await
            .unwrap();

        wait_for_offset(&new_leader.state_machine, EventOffset::new(4)).await;

        for (idx, srv_opt) in servers.into_iter().enumerate() {
            if let Some(srv) = srv_opt {
                srv.abort();
                hosts[idx].shutdown_all().await;
            }
        }
    }

    async fn wait_for_leader(
        hosts: &[Arc<MultiRaftHost>],
        group_id: GroupId,
        skip_idx: Option<usize>,
    ) -> usize {
        for _ in 0..80 {
            for (idx, host) in hosts.iter().enumerate() {
                if skip_idx == Some(idx) {
                    continue;
                }
                if let Some(g) = host.get_group(group_id)
                    && g.raft.current_leader().await == Some(idx as u64 + 1)
                {
                    return idx;
                }
            }
            sleep(Duration::from_millis(50)).await;
        }
        panic!("cluster did not elect a leader over TCP within timeout");
    }

    async fn wait_for_offset(
        sm: &crate::state_machine::PartitionStateMachine,
        target: EventOffset,
    ) {
        for _ in 0..80 {
            let next = sm
                .partition_log()
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .next_offset();
            if next >= target {
                return;
            }
            sleep(Duration::from_millis(25)).await;
        }
        panic!("state machine did not reach offset {target}");
    }
}
