#![allow(dead_code)]

mod codec;
mod control;
mod error;
mod heartbeat;
mod kv;
mod lease;
mod maintenance;
mod result;
mod revision;
mod watch;

pub(crate) use codec::{
    cas_error, cas_response, command_meta, execution_error, range_error, range_response,
};
pub(crate) use codec::{cluster_id_mismatch, invalid_argument, response_header, result_meta};
pub(crate) use codec::{
    decode_alloc_id, decode_bootstrap, decode_get_all_stores, decode_get_members,
    decode_get_region, decode_get_region_by_id, decode_put_store, decode_region_heartbeat,
    decode_store_heartbeat, decode_tso_allocation, decode_tso_peek, encode_alloc_id,
    encode_bootstrap, encode_get_all_stores, encode_get_members, encode_get_region,
    encode_get_region_by_id, encode_put_store, encode_region_heartbeat, encode_store_heartbeat,
    encode_tso_allocate, encode_tso_peek,
};
pub(crate) use control::{
    BootstrapInput, ControlDecodeError, IdRange, PeerIdentity, PeerProgress, RegionRoute,
    RemoteRejection, StoreRecord,
};
pub(crate) use error::{ExecutionError, OutcomeUnknownCause, UnavailablePath};
pub(crate) use heartbeat::{
    HeartbeatState, ObservationIdentity, RegionHeartbeat, RegionObservation, StoreHeartbeat,
};
pub(crate) use kv::{
    DeleteCommand, KeyRange, PutCommand, RangeCommand, RangeOption, TxnCommand, TxnFailure,
    TxnOption, TxnSuccess, ValidatedRange, split_key,
};
pub(crate) use result::{KeyValue, RangeOutcome, RangeResult, TxnOutcome, TxnResult};
pub(crate) use revision::{
    RevisionFailure, RevisionRequest, TsoRange, allocate_revision, peek_revision,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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
