// ADR-009 保留的预留协议边界：Compact/Lease/Maintenance/Watch 等 Command
// 及其转换在对应 RPC 实现落地前没有生产消费者，dead_code 属预期。
#![allow(dead_code)]

mod kv;
mod lease;
mod maintenance;
mod result;
mod watch;

pub(crate) use kv::{
    CompactCommand, Compare, DeleteCommand, KeyRange, PutCommand, RangeCommand, RangeOption,
    TxnCommand, TxnFailure, TxnResponseKind, TxnSuccess, ValidatedRange, split_key,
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

#[derive(Debug)]
pub(crate) enum PeerCommand {
    Txn(TxnCommand),
    Range(RangeCommand),
}

#[derive(Debug)]
pub(crate) enum PeerOutcome {
    Txn(TxnOutcome),
    Range(RangeOutcome),
}
