mod codec;
mod control;
mod discovery;
mod error;
mod heartbeat;
mod kv;
pub(crate) mod meta;
mod result;
mod revision;

pub(crate) use codec::{
    cas_error, cas_response, command_meta, decode_alloc_id, decode_bootstrap,
    decode_get_all_stores, decode_get_members, decode_get_region, decode_get_region_by_id,
    decode_get_store, decode_put_store, decode_region_heartbeat, decode_store_heartbeat,
    decode_tso_allocation, decode_tso_peek, encode_alloc_id, encode_bootstrap,
    encode_get_all_stores, encode_get_members, encode_get_region, encode_get_region_by_id,
    encode_get_store, encode_put_store, encode_region_heartbeat, encode_store_heartbeat,
    encode_tso_allocate, encode_tso_peek, execution_error, range_error, range_response,
};
pub(crate) use control::{
    BootstrapInput, ControlDecodeError, IdRange, PeerProgress, RemoteRejection, RemoteRejectionKind,
};
pub(crate) use discovery::{PeerAddressFailure, PeerAddressRequest, peer_address};
pub(crate) use error::{ExecutionError, OutcomeUnknownCause};
pub(crate) use heartbeat::{
    HeartbeatState, ObservationIdentity, RegionHeartbeat, RegionObservation, StoreHeartbeat,
};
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
