use bytes::Bytes;
use openraft::error::{Fatal, InstallSnapshotError, RaftError};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::TypeConfig;

pub(crate) type VoteRequestPayload = VoteRequest<u64>;
pub(crate) type VoteResponsePayload = Result<VoteResponse<u64>, Fatal<u64>>;
pub(crate) type AppendEntriesRequestPayload = AppendEntriesRequest<TypeConfig>;
pub(crate) type AppendEntriesResponsePayload = Result<AppendEntriesResponse<u64>, Fatal<u64>>;
pub(crate) type InstallSnapshotRequestPayload = InstallSnapshotRequest<TypeConfig>;
pub(crate) type InstallSnapshotResponsePayload =
    Result<InstallSnapshotResponse<u64>, RaftError<u64, InstallSnapshotError>>;

#[derive(Debug, thiserror::Error)]
pub(crate) enum WireError {
    #[error("bincode encode failed: {0}")]
    Encode(#[from] bincode::error::EncodeError),
    #[error("bincode decode failed: {0}")]
    Decode(#[from] bincode::error::DecodeError),
    #[error("bincode payload has trailing bytes")]
    TrailingBytes,
}

fn encode<T: Serialize>(value: &T) -> Result<Bytes, WireError> {
    bincode::serde::encode_to_vec(value, bincode::config::standard())
        .map(Bytes::from)
        .map_err(WireError::Encode)
}

fn decode<T: DeserializeOwned>(payload: &[u8]) -> Result<T, WireError> {
    let (value, consumed) = bincode::serde::decode_from_slice(payload, bincode::config::standard())
        .map_err(WireError::Decode)?;
    if consumed != payload.len() {
        return Err(WireError::TrailingBytes);
    }
    Ok(value)
}

pub(crate) fn encode_vote_request(value: &VoteRequestPayload) -> Result<Bytes, WireError> {
    encode(value)
}

pub(crate) fn decode_vote_request(payload: &[u8]) -> Result<VoteRequestPayload, WireError> {
    decode(payload)
}

pub(crate) fn encode_vote_response(value: &VoteResponsePayload) -> Result<Bytes, WireError> {
    encode(value)
}

pub(crate) fn decode_vote_response(payload: &[u8]) -> Result<VoteResponsePayload, WireError> {
    decode(payload)
}

pub(crate) fn encode_append_entries_request(
    value: &AppendEntriesRequestPayload,
) -> Result<Bytes, WireError> {
    encode(value)
}

pub(crate) fn decode_append_entries_request(
    payload: &[u8],
) -> Result<AppendEntriesRequestPayload, WireError> {
    decode(payload)
}

pub(crate) fn encode_append_entries_response(
    value: &AppendEntriesResponsePayload,
) -> Result<Bytes, WireError> {
    encode(value)
}

pub(crate) fn decode_append_entries_response(
    payload: &[u8],
) -> Result<AppendEntriesResponsePayload, WireError> {
    decode(payload)
}

pub(crate) fn encode_install_snapshot_request(
    value: &InstallSnapshotRequestPayload,
) -> Result<Bytes, WireError> {
    encode(value)
}

pub(crate) fn decode_install_snapshot_request(
    payload: &[u8],
) -> Result<InstallSnapshotRequestPayload, WireError> {
    decode(payload)
}

pub(crate) fn encode_install_snapshot_response(
    value: &InstallSnapshotResponsePayload,
) -> Result<Bytes, WireError> {
    encode(value)
}

pub(crate) fn decode_install_snapshot_response(
    payload: &[u8],
) -> Result<InstallSnapshotResponsePayload, WireError> {
    decode(payload)
}

#[cfg(test)]
#[path = "../../tests/unit/raft/wire.rs"]
mod tests;
