use std::num::NonZeroU32;

use kubemeta_proto::kubemeta as native;

#[cfg(test)]
use crate::command::RegionRoute;
use crate::command::{Interval, Peer, Region, RegionEpoch, RegionHeartbeat, Store, StoreState};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TsoRange {
    pub(crate) first_revision: i64,
    pub(crate) count: NonZeroU32,
    pub(crate) current_revision: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum BootstrapOutcome {
    Pending,
    Ready(Region),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct IdRange {
    pub(crate) first_id: u64,
    pub(crate) count: u32,
}

#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
#[error("{message}")]
pub(crate) struct SchedulerError {
    kind: SchedulerErrorKind,
    message: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum SchedulerErrorKind {
    RegionNotFound,
    StoreNotFound,
    AlreadyBootstrapped { region_id: u64 },
    Transport,
    Timeout,
    Other,
}

impl SchedulerError {
    fn new(kind: SchedulerErrorKind, message: String) -> Self {
        Self { kind, message }
    }

    pub(crate) fn transport(message: impl Into<String>) -> Self {
        Self::new(SchedulerErrorKind::Transport, message.into())
    }

    pub(crate) fn timeout(message: impl Into<String>) -> Self {
        Self::new(SchedulerErrorKind::Timeout, message.into())
    }

    #[cfg(test)]
    pub(crate) fn is_region_not_found(&self) -> bool {
        self.kind == SchedulerErrorKind::RegionNotFound
    }

    pub(crate) fn is_store_not_found(&self) -> bool {
        self.kind == SchedulerErrorKind::StoreNotFound
    }

    pub(crate) fn is_transport(&self) -> bool {
        self.kind == SchedulerErrorKind::Transport
    }

    pub(crate) fn is_transient(&self) -> bool {
        matches!(
            self.kind,
            SchedulerErrorKind::Transport | SchedulerErrorKind::Timeout
        )
    }

    #[cfg(test)]
    pub(crate) fn is_timeout(&self) -> bool {
        self.kind == SchedulerErrorKind::Timeout
    }

    #[cfg(test)]
    pub(crate) fn already_bootstrapped_region_id(&self) -> Option<u64> {
        match self.kind {
            SchedulerErrorKind::AlreadyBootstrapped { region_id } => Some(region_id),
            _ => None,
        }
    }

    #[cfg(test)]
    pub(crate) fn is_already_bootstrapped(&self) -> bool {
        self.already_bootstrapped_region_id().is_some()
    }
}

impl From<native::BootstrapResponse> for BootstrapOutcome {
    fn from(response: native::BootstrapResponse) -> Self {
        match native::BootstrapStatus::try_from(response.status) {
            Ok(native::BootstrapStatus::BootstrapPending) => Self::Pending,
            Ok(native::BootstrapStatus::BootstrapReady) => Self::Ready(Region::from(
                response
                    .region
                    .expect("ready bootstrap response must carry a region"),
            )),
            Ok(native::BootstrapStatus::BootstrapUnspecified) | Err(_) => {
                panic!("scheduler returned an unknown bootstrap status")
            }
        }
    }
}

impl From<native::Error> for SchedulerError {
    fn from(error: native::Error) -> Self {
        let kind = match error.kind {
            Some(native::error::Kind::RegionNotFound(_)) => SchedulerErrorKind::RegionNotFound,
            Some(native::error::Kind::StoreNotFound(_)) => SchedulerErrorKind::StoreNotFound,
            Some(native::error::Kind::AlreadyBootstrapped(error)) => {
                SchedulerErrorKind::AlreadyBootstrapped {
                    region_id: error.region_id,
                }
            }
            _ => SchedulerErrorKind::Other,
        };
        Self::new(kind, error.message)
    }
}

pub(super) fn validate(
    cluster_id: u64,
    header: Option<&native::ResponseHeader>,
) -> Result<(), SchedulerError> {
    let header = header.expect("scheduler response must carry a header");
    assert_eq!(
        header.cluster_id, cluster_id,
        "scheduler response cluster id mismatch"
    );
    match header.error.clone() {
        Some(error) => Err(SchedulerError::from(error)),
        None => Ok(()),
    }
}

pub(super) fn validate_discovery(
    header: Option<&native::ResponseHeader>,
) -> Result<u64, SchedulerError> {
    let header = header.expect("scheduler discovery response must carry a header");
    if let Some(error) = header.error.clone() {
        return Err(SchedulerError::from(error));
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

impl From<native::Peer> for Peer {
    fn from(peer: native::Peer) -> Self {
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

impl From<native::Interval> for Interval {
    fn from(range: native::Interval) -> Self {
        Self {
            start_key: range.start_key,
            end_key: range.end_key,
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

impl From<native::RegionEpoch> for RegionEpoch {
    fn from(epoch: native::RegionEpoch) -> Self {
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

impl From<native::Region> for Region {
    fn from(region: native::Region) -> Self {
        let range = region.range.expect("region must carry a range");
        let epoch = region.epoch.expect("region must carry an epoch");
        Self {
            region_id: region.region_id,
            range: Interval::from(range),
            epoch: RegionEpoch::from(epoch),
            peers: region.peers.into_iter().map(Peer::from).collect(),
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

impl From<native::Store> for Store {
    fn from(store: native::Store) -> Self {
        Self {
            store_id: store.store_id,
            client_address: store.client_address,
            peer_address: store.peer_address,
        }
    }
}

#[cfg(test)]
impl From<native::RegionRoute> for RegionRoute {
    fn from(route: native::RegionRoute) -> Self {
        let region = route.region.expect("region route must carry a region");
        Self {
            region: Region::from(region),
            leader: route.leader.map(Peer::from),
            leader_term: route.leader_term,
        }
    }
}

impl From<native::AllocIdResponse> for IdRange {
    fn from(response: native::AllocIdResponse) -> Self {
        Self {
            first_id: response.first_id,
            count: response.count,
        }
    }
}

impl From<native::TsoResponse> for TsoRange {
    fn from(response: native::TsoResponse) -> Self {
        Self {
            first_revision: response.first_revision,
            count: NonZeroU32::new(response.count).expect("TSO allocation count must be positive"),
            current_revision: response.current_revision,
        }
    }
}

pub(super) fn region_heartbeat_request(
    cluster_id: u64,
    input: RegionHeartbeat,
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
                start_key: input.start_key,
                end_key: input.end_key,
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
    response: native::TsoResponse,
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

pub(super) fn checked_tso_peek(response: native::TsoResponse, min_revision: i64) -> i64 {
    assert!(
        response.current_revision >= min_revision.max(1),
        "TSO peek current revision is below the minimum"
    );
    response.current_revision
}

pub(super) fn store_heartbeat_ack(response: &native::StoreHeartbeatResponse) {
    match StoreState::from_i32(response.store_state).expect("scheduler store state must be known") {
        StoreState::Up => {}
        StoreState::Unspecified => panic!("scheduler store state must be up"),
    }
}

#[cfg(test)]
#[path = "../../tests/unit/scheduler/conversions.rs"]
mod tests;
