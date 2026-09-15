//! OpenRaft 集成骨架。
//!
//! 本模块中的类型和 trait 实现仅用于编译期接口。它们尚未接入服务运行路径，在存储和网络
//! 行为完成规格并实现之前不得调用。
#![allow(dead_code, unused_imports)]

mod net;
mod rocksdb;
mod snapshot;
mod state_machine;
mod wal;

pub(crate) type Raft = openraft::Raft<TypeConfig>;

pub(crate) use net::{Network, NetworkFactory};
pub(crate) use rocksdb::RocksDb;
pub(crate) use snapshot::SnapshotBuilder;
pub(crate) use state_machine::StateMachine;
pub(crate) use wal::Wal;

openraft::declare_raft_types!(
    pub(crate) TypeConfig:
        D = crate::command::TxnCommand,
        R = Option<crate::command::TxnOutcome>,
        NodeId = u64,
        Node = openraft::BasicNode,
        Entry = openraft::Entry<TypeConfig>,
        SnapshotData = tokio::fs::File,
        AsyncRuntime = openraft::TokioRuntime,
);
