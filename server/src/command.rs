// 保留的预留协议边界：Compact/Lease/Maintenance/Watch 等 Command
// 及其转换在对应 RPC 实现落地前没有生产消费者，dead_code 属预期。
#![allow(dead_code)]

use serde::{Deserialize, Serialize};

mod kv;
mod lease;
mod maintenance;
mod result;
mod watch;

pub(crate) use kv::{
    CompactCommand, DeleteCommand, KeyRange, PutCommand, RangeCommand, RangeOption, TxnCommand,
    TxnFailure, TxnOption, TxnSuccess, ValidatedRange, split_key,
};
pub(crate) use lease::{LeaseCommand, LeaseGrantCommand};
pub(crate) use maintenance::MaintenanceCommand;
pub(crate) use result::{KeyValue, RangeOutcome, RangeResult, TxnOutcome, TxnResult};
pub(crate) use watch::{WatchCommand, WatchCreateCommand};

/// 路由元数据：Region 由请求头显式指定，service 只做转换不校验，
/// 0 与缺失同样经 Router 精确匹配未命中成为 `Unavailable`；
/// cluster/member 随根头透传。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CommandMeta {
    pub cluster_id: u64,
    pub member_id: u64,
    pub region_id: u64,
}

/// Raft 日志载荷：仅写命令；Range 不进日志，类型上不可表示。
/// serde derive 是磁盘编码需要。
#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum RaftCommand {
    Txn(TxnCommand),
}

/// apply 结果；`None` 为控制日志结果变体，业务日志不得用它代替应有结果。
#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum RaftOutcome {
    Txn(TxnOutcome),
    None,
}
