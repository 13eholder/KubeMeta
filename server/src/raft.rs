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

pub(crate) use log_store::RaftLogStore;
pub(crate) use net::NetworkFactory;
pub(crate) use rocksdb::SharedStorage;
pub(crate) use state_machine::{StateMachine, ViewReader};

pub(crate) type Raft = openraft::Raft<TypeConfig>;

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
