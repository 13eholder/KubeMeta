#![allow(dead_code)]

use std::num::{NonZeroU32, NonZeroU64};
use std::time::Instant;

use bytes::Bytes;

use crate::config::CanonicalAddress;

pub(crate) const SCHEDULER_MEMBER_ID: u64 = 1;

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("metadata id must be in 1..u64::MAX")]
pub(crate) struct InvalidId;

#[repr(transparent)]
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct MetaId(NonZeroU64);

impl MetaId {
    pub(crate) fn get(&self) -> u64 {
        self.0.get()
    }
}

impl TryFrom<u64> for MetaId {
    type Error = InvalidId;

    fn try_from(value: u64) -> Result<Self, InvalidId> {
        match NonZeroU64::new(value) {
            Some(value) if value.get() != u64::MAX => Ok(Self(value)),
            _ => Err(InvalidId),
        }
    }
}

#[repr(transparent)]
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct StoreId(MetaId);

impl StoreId {
    pub(crate) fn meta_id(&self) -> MetaId {
        self.0
    }

    pub(crate) fn get(&self) -> u64 {
        self.0.get()
    }
}

impl From<MetaId> for StoreId {
    fn from(value: MetaId) -> Self {
        Self(value)
    }
}

#[repr(transparent)]
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct RegionId(MetaId);

impl RegionId {
    pub(crate) fn meta_id(&self) -> MetaId {
        self.0
    }

    pub(crate) fn get(&self) -> u64 {
        self.0.get()
    }
}

impl From<MetaId> for RegionId {
    fn from(value: MetaId) -> Self {
        Self(value)
    }
}

#[repr(transparent)]
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct PeerId(MetaId);

impl PeerId {
    pub(crate) fn meta_id(&self) -> MetaId {
        self.0
    }

    pub(crate) fn get(&self) -> u64 {
        self.0.get()
    }
}

impl From<MetaId> for PeerId {
    fn from(value: MetaId) -> Self {
        Self(value)
    }
}

#[repr(transparent)]
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct ClusterId(NonZeroU64);

impl ClusterId {
    pub(crate) fn get(&self) -> u64 {
        self.0.get()
    }
}

impl TryFrom<u64> for ClusterId {
    type Error = InvalidId;

    fn try_from(value: u64) -> Result<Self, InvalidId> {
        NonZeroU64::new(value).map(Self).ok_or(InvalidId)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum IdKind {
    Store,
    Region,
    Peer,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct IssuedId(MetaId);

impl IssuedId {
    pub(crate) fn new(id: MetaId) -> Self {
        Self(id)
    }

    pub(crate) fn meta_id(&self) -> MetaId {
        self.0
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct IdRange {
    first: MetaId,
    count: NonZeroU32,
}

impl IdRange {
    pub(crate) fn new(first: MetaId, count: NonZeroU32) -> Self {
        Self { first, count }
    }

    pub(crate) fn first(&self) -> MetaId {
        self.first
    }

    pub(crate) fn count(&self) -> NonZeroU32 {
        self.count
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct SchedulerMemberRecord {
    pub(crate) id: u64,
    pub(crate) address: CanonicalAddress,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StoreRecord {
    pub(crate) id: StoreId,
    pub(crate) client_address: CanonicalAddress,
    pub(crate) peer_address: CanonicalAddress,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct StoreStats {
    pub(crate) capacity_bytes: u64,
    pub(crate) available_bytes: u64,
    pub(crate) replica_count: u32,
    pub(crate) observed_at: Instant,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct BootstrapRecord {
    pub(crate) store_id: StoreId,
    pub(crate) region: RegionRecord,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PeerRecord {
    pub(crate) id: PeerId,
    pub(crate) store_id: StoreId,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RegionEpoch {
    pub(crate) version: u64,
    pub(crate) conf_ver: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct RegionRecord {
    pub(crate) id: RegionId,
    pub(crate) start_key: Bytes,
    pub(crate) end_key: Bytes,
    pub(crate) epoch: RegionEpoch,
    pub(crate) peers: Vec<PeerRecord>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct PeerProgressRecord {
    pub(crate) peer_id: PeerId,
    pub(crate) matched_index: Option<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct RegionHeartbeat {
    pub(crate) region: RegionRecord,
    pub(crate) leader: PeerRecord,
    pub(crate) leader_term: u64,
    pub(crate) watermark: i64,
    pub(crate) compact_revision: i64,
    pub(crate) leader_last_log_index: Option<u64>,
    pub(crate) progress: Vec<PeerProgressRecord>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct RegionRoute {
    pub(crate) region: RegionRecord,
    pub(crate) leader: Option<PeerRecord>,
    pub(crate) leader_term: Option<u64>,
}

#[derive(Clone, Debug)]
pub(crate) struct BootstrapInput {
    pub(crate) store_id: StoreId,
    pub(crate) region: RegionRecord,
    pub(crate) region_id: IssuedId,
    pub(crate) peer_ids: Vec<IssuedId>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum HeartbeatOutcome {
    Applied,
    StaleDropped,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ScanQuery {
    pub(crate) start: Option<Bytes>,
    pub(crate) end: Option<Bytes>,
    pub(crate) limit: NonZeroU32,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ScanResult {
    pub(crate) routes: Vec<RegionRoute>,
    pub(crate) more: bool,
}

#[cfg(test)]
#[path = "../tests/unit/model.rs"]
mod tests;
