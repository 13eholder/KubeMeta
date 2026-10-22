mod control;
mod heartbeat;
mod kv;
mod revision;

pub(crate) use control::{
    decode_alloc_id, decode_bootstrap, decode_get_all_stores, decode_get_members,
    decode_get_region, decode_get_region_by_id, decode_put_store, encode_alloc_id,
    encode_bootstrap, encode_get_all_stores, encode_get_members, encode_get_region,
    encode_get_region_by_id, encode_put_store,
};
pub(crate) use heartbeat::{
    decode_region_heartbeat, decode_store_heartbeat, encode_region_heartbeat,
    encode_store_heartbeat,
};
pub(crate) use kv::{
    cas_error, cas_response, cluster_id_mismatch, command_meta, execution_error, invalid_argument,
    range_error, range_response, response_header, result_meta,
};
pub(crate) use revision::{
    decode_tso_allocation, decode_tso_peek, encode_tso_allocate, encode_tso_peek,
};

use super::{ControlDecodeError, RemoteRejection};

fn envelope(
    header: Option<kubemeta_proto::kubemeta::ResponseHeader>,
    cluster_id: u64,
) -> Result<(), ControlDecodeError> {
    let Some(header) = header else {
        return Err(ControlDecodeError::Protocol("response header is missing"));
    };
    if header.cluster_id != cluster_id {
        return Err(ControlDecodeError::Protocol(
            "response cluster id does not match",
        ));
    }
    if let Some(error) = header.error {
        return Err(ControlDecodeError::Remote(RemoteRejection::new(error)));
    }
    Ok(())
}
