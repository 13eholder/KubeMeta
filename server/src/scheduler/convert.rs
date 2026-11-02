use std::num::NonZeroU32;

use kubemeta_proto::kubemeta as native;

use super::Error;
use crate::command::{
    Interval, Peer, Region, RegionEpoch, RegionRoute, Store, StoreState, TsoRange,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BootstrapInput {
    pub(crate) store_id: u64,
    pub(crate) region: Region,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct IdRange {
    pub(crate) first_id: u64,
    pub(crate) count: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StoreHeartbeat {
    pub(crate) store_id: u64,
    pub(crate) replica_count: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RegionHeartbeat {
    pub(crate) region_id: u64,
    pub(crate) store_id: u64,
    pub(crate) start_key: bytes::Bytes,
    pub(crate) end_key: bytes::Bytes,
    pub(crate) peer_id: u64,
    pub(crate) epoch: RegionEpoch,
    pub(crate) peers: Vec<Peer>,
    pub(crate) leader_id: Option<u64>,
    pub(crate) leader_store_id: Option<u64>,
    pub(crate) leader_term: u64,
    pub(crate) watermark: i64,
}

#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
#[error("{message}")]
pub(crate) struct RemoteRejection {
    kind: RemoteRejectionKind,
    message: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum RemoteRejectionKind {
    RegionNotFound,
    StoreNotFound,
    AlreadyBootstrapped { region_id: u64 },
    Other,
}

impl RemoteRejection {
    fn new(kind: RemoteRejectionKind, message: String) -> Self {
        Self { kind, message }
    }

    pub(crate) fn is_region_not_found(&self) -> bool {
        self.kind == RemoteRejectionKind::RegionNotFound
    }

    pub(crate) fn is_store_not_found(&self) -> bool {
        self.kind == RemoteRejectionKind::StoreNotFound
    }

    pub(crate) fn already_bootstrapped_region_id(&self) -> Option<u64> {
        match self.kind {
            RemoteRejectionKind::AlreadyBootstrapped { region_id } => Some(region_id),
            _ => None,
        }
    }
}

impl From<native::Error> for RemoteRejection {
    fn from(error: native::Error) -> Self {
        let kind = match error.kind {
            Some(native::error::Kind::RegionNotFound(_)) => RemoteRejectionKind::RegionNotFound,
            Some(native::error::Kind::StoreNotFound(_)) => RemoteRejectionKind::StoreNotFound,
            Some(native::error::Kind::AlreadyBootstrapped(error)) => {
                RemoteRejectionKind::AlreadyBootstrapped {
                    region_id: error.region_id,
                }
            }
            _ => RemoteRejectionKind::Other,
        };
        Self::new(kind, error.message)
    }
}

pub(super) fn validate(
    cluster_id: u64,
    header: Option<&native::ResponseHeader>,
) -> Result<(), Error> {
    let header = header.expect("scheduler response must carry a header");
    if header.cluster_id != cluster_id {
        return Err(Error::ClusterMismatch);
    }
    match header.error.clone() {
        Some(error) => Err(Error::Rejected(RemoteRejection::from(error))),
        None => Ok(()),
    }
}

pub(super) fn validate_discovery(header: Option<&native::ResponseHeader>) -> Result<u64, Error> {
    let header = header.expect("scheduler discovery response must carry a header");
    if let Some(error) = header.error.clone() {
        return Err(Error::Rejected(RemoteRejection::from(error)));
    }
    assert_ne!(header.cluster_id, 0, "scheduler reported a zero cluster id");
    Ok(header.cluster_id)
}

pub(super) fn tso_allocate_request(
    cluster_id: u64,
    count: NonZeroU32,
    min_revision: i64,
) -> native::TsoRequest {
    assert!(
        min_revision >= 0,
        "minimum TSO revision must be non-negative"
    );
    native::TsoRequest {
        header: Some(native::RequestHeader { cluster_id }),
        count: count.get(),
        peek: false,
        min_revision,
    }
}

pub(super) fn tso_peek_request(cluster_id: u64, min_revision: i64) -> native::TsoRequest {
    assert!(
        min_revision >= 0,
        "minimum TSO revision must be non-negative"
    );
    native::TsoRequest {
        header: Some(native::RequestHeader { cluster_id }),
        count: 0,
        peek: true,
        min_revision,
    }
}

impl From<&Peer> for native::Peer {
    fn from(peer: &Peer) -> Self {
        Self {
            peer_id: peer.peer_id,
            store_id: peer.store_id,
        }
    }
}

impl From<&native::Peer> for Peer {
    fn from(peer: &native::Peer) -> Self {
        Self {
            peer_id: peer.peer_id,
            store_id: peer.store_id,
        }
    }
}

impl From<&Interval> for native::Interval {
    fn from(range: &Interval) -> Self {
        Self {
            start_key: range.start_key.clone(),
            end_key: range.end_key.clone(),
        }
    }
}

impl From<&native::Interval> for Interval {
    fn from(range: &native::Interval) -> Self {
        Self {
            start_key: range.start_key.clone(),
            end_key: range.end_key.clone(),
        }
    }
}

impl From<&RegionEpoch> for native::RegionEpoch {
    fn from(epoch: &RegionEpoch) -> Self {
        Self {
            version: epoch.version,
            conf_ver: epoch.conf_ver,
        }
    }
}

impl From<&native::RegionEpoch> for RegionEpoch {
    fn from(epoch: &native::RegionEpoch) -> Self {
        Self {
            version: epoch.version,
            conf_ver: epoch.conf_ver,
        }
    }
}

impl From<&Region> for native::Region {
    fn from(region: &Region) -> Self {
        Self {
            region_id: region.region_id,
            range: Some(native::Interval::from(&region.range)),
            epoch: Some(native::RegionEpoch::from(&region.epoch)),
            peers: region.peers.iter().map(native::Peer::from).collect(),
        }
    }
}

impl From<&native::Region> for Region {
    fn from(region: &native::Region) -> Self {
        let range = region
            .range
            .as_ref()
            .expect("region must carry a range");
        let epoch = region
            .epoch
            .as_ref()
            .expect("region must carry an epoch");
        Self {
            region_id: region.region_id,
            range: Interval::from(range),
            epoch: RegionEpoch::from(epoch),
            peers: region.peers.iter().map(Peer::from).collect(),
        }
    }
}

impl From<&Store> for native::Store {
    fn from(store: &Store) -> Self {
        Self {
            store_id: store.store_id,
            client_address: store.client_address.clone(),
            peer_address: store.peer_address.clone(),
        }
    }
}

impl From<&native::Store> for Store {
    fn from(store: &native::Store) -> Self {
        Self {
            store_id: store.store_id,
            client_address: store.client_address.clone(),
            peer_address: store.peer_address.clone(),
        }
    }
}

impl From<&native::RegionRoute> for RegionRoute {
    fn from(route: &native::RegionRoute) -> Self {
        let region = route
            .region
            .as_ref()
            .expect("region route must carry a region");
        Self {
            region: Region::from(region),
            leader: route.leader.as_ref().map(Peer::from),
            leader_term: route.leader_term,
        }
    }
}

impl From<&native::AllocIdResponse> for IdRange {
    fn from(response: &native::AllocIdResponse) -> Self {
        Self {
            first_id: response.first_id,
            count: response.count,
        }
    }
}

impl From<&native::TsoResponse> for TsoRange {
    fn from(response: &native::TsoResponse) -> Self {
        Self {
            first_revision: response.first_revision,
            count: NonZeroU32::new(response.count).expect("TSO allocation count must be positive"),
            current_revision: response.current_revision,
        }
    }
}

pub(super) fn region_heartbeat_request(
    cluster_id: u64,
    input: &RegionHeartbeat,
) -> native::RegionHeartbeatRequest {
    let leader_id = input
        .leader_id
        .expect("region heartbeat requires an elected leader");
    let leader_store_id = input
        .leader_store_id
        .expect("region heartbeat input carries the elected leader store");
    native::RegionHeartbeatRequest {
        header: Some(native::RequestHeader { cluster_id }),
        region: Some(native::Region {
            region_id: input.region_id,
            range: Some(native::Interval {
                start_key: input.start_key.clone(),
                end_key: input.end_key.clone(),
            }),
            epoch: Some(native::RegionEpoch::from(&input.epoch)),
            peers: input.peers.iter().map(native::Peer::from).collect(),
        }),
        leader: Some(native::Peer {
            peer_id: leader_id,
            store_id: leader_store_id,
        }),
        leader_term: input.leader_term,
        watermark: input.watermark,
        compact_revision: 0,
    }
}

pub(super) fn checked_tso_allocation(
    response: &native::TsoResponse,
    count: NonZeroU32,
    min_revision: i64,
) -> TsoRange {
    assert_eq!(
        response.count,
        count.get(),
        "TSO allocation count must match the request"
    );
    assert!(
        response.first_revision > min_revision.max(1),
        "TSO allocation must exceed the minimum revision"
    );
    TsoRange::from(response)
}

pub(super) fn checked_tso_peek(response: &native::TsoResponse, min_revision: i64) -> i64 {
    assert!(
        response.current_revision >= min_revision.max(1),
        "TSO peek current revision is below the minimum"
    );
    response.current_revision
}

pub(super) fn store_heartbeat_ack(response: &native::StoreHeartbeatResponse) -> Result<(), Error> {
    match StoreState::from_i32(response.store_state).expect("scheduler store state must be known") {
        StoreState::Up => Ok(()),
        StoreState::Unspecified => Err(Error::StoreNotUp),
    }
}

#[cfg(test)]
#[path = "../../tests/unit/scheduler/conversions.rs"]
mod tests;
