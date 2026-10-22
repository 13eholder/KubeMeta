use std::collections::BTreeMap;

use bytes::Bytes;

use super::{PeerIdentity, PeerProgress, RegionEpoch};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StoreHeartbeat {
    pub(crate) store_id: u64,
    pub(crate) capacity_bytes: u64,
    pub(crate) available_bytes: u64,
    pub(crate) replica_count: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RegionHeartbeat {
    pub(crate) region_id: u64,
    pub(crate) store_id: u64,
    pub(crate) start_key: Bytes,
    pub(crate) end_key: Bytes,
    pub(crate) peer_id: u64,
    pub(crate) epoch: RegionEpoch,
    pub(crate) peers: Vec<PeerIdentity>,
    pub(crate) leader_id: Option<u64>,
    pub(crate) leader_store_id: Option<u64>,
    pub(crate) leader_term: u64,
    pub(crate) watermark: i64,
    pub(crate) leader_last_log_index: Option<u64>,
    pub(crate) progress: Vec<PeerProgress>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RegionObservation {
    pub(crate) generation: u64,
    pub(crate) heartbeat: RegionHeartbeat,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) enum HeartbeatState {
    #[default]
    Pending,
    Active {
        store: StoreHeartbeat,
        regions: BTreeMap<u64, RegionObservation>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ObservationIdentity {
    pub(crate) region_id: u64,
    pub(crate) local_peer_id: u64,
    pub(crate) generation: u64,
}
