//! OpenRaft 网络最小实现：诚实失败（ADR-022 补记 / ADR-026 §5）。
//!
//! 单 voter 下 openraft 对 vote 与复制流均排除 self，本实现不会被调用
//! （v0.9.25 `spawn_parallel_vote_requests` 与 `rebuild_replication_streams`
//! 源码核实）。一旦出现远端成员（误配置或未来多节点），RPC 返回网络错误让
//! 复制失败——不假成功、不 panic，与既有 fail-closed 语义同构。
//! 多节点传输随网络轮次以真实实现替换。

use openraft::error::{InstallSnapshotError, NetworkError, RPCError, RaftError};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};

use super::TypeConfig;

pub(crate) struct NetworkFactory;
pub(crate) struct Network;

fn no_transport(rpc: &str) -> NetworkError {
    NetworkError::new(&std::io::Error::other(format!(
        "single-node deployment has no network transport: {rpc}"
    )))
}

impl RaftNetworkFactory<TypeConfig> for NetworkFactory {
    type Network = Network;

    /// 契约上不建立连接；按需创建零状态客户端。
    async fn new_client(&mut self, _target: u64, _node: &openraft::BasicNode) -> Self::Network {
        Network
    }
}

impl RaftNetwork<TypeConfig> for Network {
    async fn append_entries(
        &mut self,
        _rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RPCError<u64, openraft::BasicNode, RaftError<u64>>>
    {
        Err(RPCError::Network(no_transport("append_entries")))
    }

    async fn vote(
        &mut self,
        _rpc: VoteRequest<u64>,
        _option: RPCOption,
    ) -> Result<VoteResponse<u64>, RPCError<u64, openraft::BasicNode, RaftError<u64>>> {
        Err(RPCError::Network(no_transport("vote")))
    }

    async fn install_snapshot(
        &mut self,
        _rpc: InstallSnapshotRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<u64>,
        RPCError<u64, openraft::BasicNode, RaftError<u64, InstallSnapshotError>>,
    > {
        Err(RPCError::Network(no_transport("install_snapshot")))
    }
}
