mod discovery;
mod error;
mod kv;
pub(crate) mod meta;
mod result;
mod revision;

pub(crate) use discovery::{PeerAddressFailure, PeerAddressRequest, peer_address};
pub(crate) use error::{ExecutionError, OutcomeUnknownCause};
pub(crate) use kv::{
    DeleteCommand, PutCommand, RangeCommand, RangeOption, TxnCommand, TxnFailure, TxnOption,
    TxnSuccess, ValidatedRange, split_key,
};
pub(crate) use meta::{
    Interval, KeyInterval, KeyRange, Peer, Region, RegionContext, RegionEpoch, RegionRoute, Store,
    StoreState,
};
pub(crate) use result::{KeyValue, RangeOutcome, RangeResult, TxnOutcome, TxnResult};
pub(crate) use revision::{
    RevisionFailure, RevisionRequest, TsoRange, allocate_revision, peek_revision,
};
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
