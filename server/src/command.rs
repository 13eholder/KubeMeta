//! 领域命令与结果类型：KV/Lease/Maintenance/Watch 命令、KeyRange、CommandMeta 与 RegionEpoch。
#![allow(dead_code)]

use serde::{Deserialize, Serialize};

mod kv;
mod lease;
mod maintenance;
mod result;
mod watch;

pub(crate) use kv::{
    DeleteCommand, KeyRange, PutCommand, RangeCommand, RangeOption, TxnCommand, TxnFailure,
    TxnOption, TxnSuccess, ValidatedRange, split_key,
};
pub(crate) use result::{KeyValue, RangeOutcome, RangeResult, TxnOutcome, TxnResult};

/// Region 描述的协议版本；静态装配的真实初始值，共享后不可变。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RegionEpoch {
    pub version: u64,
    pub conf_ver: u64,
}

impl RegionEpoch {
    /// 静态装配的真实初始 epoch。
    pub fn initial() -> Self {
        Self {
            version: 1,
            conf_ver: 1,
        }
    }
}

/// 路由元数据：Region 与请求 epoch 由根请求显式指定。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CommandMeta {
    pub(crate) region_id: u64,
    pub(crate) epoch: RegionEpoch,
}

/// Raft 日志载荷：仅写命令；Range 不进日志，类型上不可表示。
/// serde derive 是磁盘编码需要。
#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum RaftCommand {
    Txn { revision: i64, command: TxnCommand },
    Advance { revision: i64 },
}

/// apply 结果；`None` 为控制日志结果变体，业务日志不得用它代替应有结果。
#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum RaftOutcome {
    Txn(TxnOutcome),
    RevisionReject { watermark: i64 },
    Advance { watermark: i64 },
    None,
}
