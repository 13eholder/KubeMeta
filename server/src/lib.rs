mod command;
mod config;
mod mvcc;
mod node;
mod peer;
mod raft;
mod router;
mod server;
mod service;

pub use config::{CONFIG_FILE, Config, ConfigLoadError};
use openraft::BasicNode;
use openraft::error::{CheckIsLeaderError, Fatal, InitializeError, RaftError};
use openraft::metrics::WaitError;
pub use server::Server;
/// 启动装配失败：监听预留、节点装配与 Raft 就绪的共同出口。每个变体透明
/// 持有一种实际可达的底层错误，`source()` 返回该错误。
#[derive(Debug, thiserror::Error)]
pub enum BindError {
    /// 目录创建、套接字创建/bind/listen 等同源 I/O 失败，不按发生阶段再分支。
    #[error("startup I/O failed")]
    Io(#[from] std::io::Error),
    /// 直接打开 RocksDB 失败；保留原始引擎错误。
    #[error("open rocksdb storage failed")]
    RocksDb(#[from] rust_rocksdb::Error),
    /// Raft 配置校验失败。
    #[error("validate raft configuration failed")]
    OpenRaftConfig(#[from] openraft::ConfigError),
    /// `Raft::new` 失败；存储故障内嵌于 `Fatal::StorageError`，只保留诊断快照。
    #[error("create raft node failed")]
    RaftNew(#[from] Fatal<u64>),
    /// 单成员 initialize 失败。
    #[error("initialize raft failed")]
    RaftInitialize(#[from] RaftError<u64, InitializeError<u64, BasicNode>>),
    /// 等待本机成为 Leader 失败或超时。
    #[error("wait for leader failed")]
    LeaderWait(#[from] WaitError),
    /// 线性读屏障失败或超时。
    #[error("ensure linearizable failed")]
    EnsureLinearizable(#[from] RaftError<u64, CheckIsLeaderError<u64, BasicNode>>),
}
