//! OpenRaft 单 voter 运行集成。
//!
//! RaftLogStore（经节点级 SharedStorage 构造）、StateMachine、读写路径与诚实失败的
//! 网络适配已接入运行路径；文件快照的构建、接收与安装仍未实现，当前由
//! fresh-start + SnapshotPolicy::Never 保证不可达。

mod log_store;
mod net;
mod rocksdb;
mod snapshot;
mod state_machine;

use std::collections::BTreeSet;
use std::sync::Arc;

use log_store::RaftLogStore;
pub(crate) use log_store::SharedStorage;
use net::NetworkFactory;
use state_machine::StateMachine;
pub(crate) use state_machine::ViewReader;

/// 单组 Raft 与同源发布视图的读取句柄；clone 共享同一底层实例。
#[derive(Clone)]
pub(crate) struct RaftGroup {
    raft: openraft::Raft<TypeConfig>,
    view_reader: ViewReader,
}

impl RaftGroup {
    pub(crate) fn raft(&self) -> &openraft::Raft<TypeConfig> {
        &self.raft
    }

    pub(crate) fn reader(&self) -> &ViewReader {
        &self.view_reader
    }
}

use crate::command::{RaftCommand, RaftOutcome};

openraft::declare_raft_types!(
    pub(crate) TypeConfig:
        D = RaftCommand,
        R = RaftOutcome,
        NodeId = u64,
        Node = openraft::BasicNode,
        Entry = openraft::Entry<TypeConfig>,
        SnapshotData = tokio::fs::File,
        AsyncRuntime = openraft::TokioRuntime,
);

#[derive(Debug, thiserror::Error)]
pub enum RaftStartError {
    #[error(transparent)]
    Config(#[from] openraft::ConfigError),
    #[error(transparent)]
    New(#[from] openraft::error::Fatal<u64>),
    #[error(transparent)]
    Initialize(
        #[from]
        openraft::error::RaftError<
            u64,
            openraft::error::InitializeError<u64, openraft::BasicNode>,
        >,
    ),
    #[error(transparent)]
    LeaderWait(#[from] openraft::metrics::WaitError),
    #[error(transparent)]
    Linearizable(
        #[from]
        openraft::error::RaftError<
            u64,
            openraft::error::CheckIsLeaderError<u64, openraft::BasicNode>,
        >,
    ),
}

/// 构造单组 RaftGroup；尚未初始化单 voter 或等待就绪。
pub(crate) async fn create_raft(
    store_id: u64,
    region_id: u64,
    storage: &SharedStorage,
) -> Result<RaftGroup, RaftStartError> {
    let log_store: RaftLogStore = storage.log_store(region_id);
    let state_machine = StateMachine::new();
    let view_reader = state_machine.reader();
    // 关闭阈值触发，防止写满默认 5000 条后调用未实现的快照构造器。
    let config = openraft::Config {
        snapshot_policy: openraft::SnapshotPolicy::Never,
        ..openraft::Config::default()
    }
    .validate()?;
    let raft = openraft::Raft::new(
        store_id,
        Arc::new(config),
        NetworkFactory,
        log_store,
        state_machine,
    )
    .await?;
    Ok(RaftGroup { raft, view_reader })
}

/// 初始化单 voter，并等待 Leader 与线性读就绪。
pub(crate) async fn start_single_voter(
    group: &RaftGroup,
    member: u64,
) -> Result<(), RaftStartError> {
    let raft = group.raft();
    raft.initialize(BTreeSet::from([member])).await?;
    raft.wait(None)
        .current_leader(member, "single-voter leader")
        .await?;
    raft.ensure_linearizable().await?;
    Ok(())
}

#[cfg(test)]
#[path = "../tests/unit/raft.rs"]
mod tests;
