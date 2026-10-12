//! OpenRaft 网络适配：vote、append_entries 与 install_snapshot 一律返回网络错误。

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
