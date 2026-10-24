use kubemeta_proto::kubemeta as native;

use super::envelope;
use crate::command::{ControlDecodeError, RegionHeartbeat, StoreHeartbeat, StoreState};

pub(crate) fn encode_store_heartbeat(
    cluster_id: u64,
    input: &StoreHeartbeat,
) -> native::StoreHeartbeatRequest {
    native::StoreHeartbeatRequest {
        header: Some(native::RequestHeader { cluster_id }),
        store_id: input.store_id,
        capacity_bytes: input.capacity_bytes,
        available_bytes: input.available_bytes,
        replica_count: input.replica_count,
    }
}

pub(crate) fn encode_region_heartbeat(
    cluster_id: u64,
    input: &RegionHeartbeat,
) -> Result<native::RegionHeartbeatRequest, ControlDecodeError> {
    let Some(leader_id) = input.leader_id else {
        return Err(ControlDecodeError::Protocol(
            "region heartbeat requires an elected leader",
        ));
    };
    let leader_store_id = input
        .leader_store_id
        .expect("region heartbeat input carries the elected leader store");
    Ok(native::RegionHeartbeatRequest {
        header: Some(native::RequestHeader { cluster_id }),
        region: Some(native::Region {
            region_id: input.region_id,
            range: Some(native::Interval {
                start_key: input.start_key.clone(),
                end_key: input.end_key.clone(),
            }),
            epoch: Some(native::RegionEpoch {
                version: input.epoch.version,
                conf_ver: input.epoch.conf_ver,
            }),
            peers: input
                .peers
                .iter()
                .map(|peer| native::Peer {
                    peer_id: peer.peer_id,
                    store_id: peer.store_id,
                })
                .collect(),
        }),
        leader: Some(native::Peer {
            peer_id: leader_id,
            store_id: leader_store_id,
        }),
        leader_term: input.leader_term,
        watermark: input.watermark,
        compact_revision: 0,
        leader_last_log_index: input.leader_last_log_index,
        progress: input
            .progress
            .iter()
            .map(|progress| native::PeerProgress {
                peer_id: progress.peer_id,
                matched_index: progress.matched_index,
            })
            .collect(),
    })
}

pub(crate) fn decode_store_heartbeat(
    response: native::StoreHeartbeatResponse,
    cluster_id: u64,
) -> Result<(), ControlDecodeError> {
    envelope(response.header, cluster_id)?;
    if StoreState::from_i32(response.store_state) != Some(StoreState::Up) {
        return Err(ControlDecodeError::Protocol(
            "store heartbeat did not report an up store",
        ));
    }
    u64::try_from(response.scheduler_time_unix_ms)
        .map_err(|_| ControlDecodeError::Protocol("store heartbeat time is not representable"))?;
    Ok(())
}

pub(crate) fn decode_region_heartbeat(
    response: native::RegionHeartbeatResponse,
    cluster_id: u64,
    region_id: u64,
) -> Result<(), ControlDecodeError> {
    envelope(response.header, cluster_id)?;
    if response.region_id != region_id {
        return Err(ControlDecodeError::Protocol(
            "region heartbeat response region id does not match",
        ));
    }
    Ok(())
}
#[cfg(test)]
#[path = "../../../tests/unit/command/codec/heartbeat.rs"]
mod tests;
