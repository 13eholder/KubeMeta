mod error;
mod kv;
pub(crate) mod meta;
mod result;

pub(crate) use error::{ExecutionError, OutcomeUnknownCause};
pub(crate) use kv::{
    RangeCommand, RangeOption, TxnCommand, TxnFailure, TxnOption, TxnSuccess, ValidatedRange,
    split_key,
};
#[cfg(test)]
pub(crate) use meta::RegionRoute;
pub(crate) use meta::{
    Interval, KeyInterval, KeyRange, Peer, Region, RegionContext, RegionEpoch, RegionHeartbeat,
    Store, StoreHeartbeat, StoreState,
};
pub(crate) use result::{KeyValue, RangeOutcome, RangeResult, TxnOutcome, TxnResult};
use serde::{Deserialize, Serialize};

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
