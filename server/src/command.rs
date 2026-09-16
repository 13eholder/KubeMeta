// ADR-009 保留的预留协议边界：Compact/Lease/Maintenance/Watch 等 Command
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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct CommandMeta {
    pub cluster_id: u64,
    pub member_id: u64,
    pub region_id: u64,
}

/// Raft 日志载荷（ADR-019：D=PeerCommand）。serde derive 是磁盘编码需要（ADR-024），
/// Range 变体在提案前被 Peer 分派消费，不进入日志。
#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum PeerCommand {
    Txn(TxnCommand),
    Range(RangeCommand),
}

/// apply 结果（ADR-019：R=PeerOutcome）；`None` 为控制日志结果变体。
#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum PeerOutcome {
    Txn(TxnOutcome),
    Range(RangeOutcome),
    /// Blank/Membership 控制日志的 apply 结果：无业务载荷（ADR-019 §2）。
    /// 业务日志不得用它代替应有结果。
    None,
}
