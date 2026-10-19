#![allow(dead_code)]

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
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RegionEpoch {
    pub version: u64,
    pub conf_ver: u64,
}

impl Default for RegionEpoch {
    fn default() -> Self {
        Self {
            version: 1,
            conf_ver: 1,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CommandMeta {
    pub(crate) region_id: u64,
    pub(crate) epoch: RegionEpoch,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum RaftCommand {
    Txn { revision: i64, command: TxnCommand },
    Advance { revision: i64 },
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum RaftOutcome {
    Txn(TxnOutcome),
    RevisionReject { watermark: i64 },
    Advance { watermark: i64 },
    None,
}
