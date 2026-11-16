use bytes::Bytes;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RegionEpoch {
    pub(crate) version: u64,
    pub(crate) conf_ver: u64,
}

impl Default for RegionEpoch {
    fn default() -> Self {
        Self {
            version: 1,
            conf_ver: 1,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Interval {
    pub(crate) start_key: Bytes,
    pub(crate) end_key: Bytes,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Peer {
    pub(crate) peer_id: u64,
    pub(crate) store_id: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Store {
    pub(crate) store_id: u64,
    pub(crate) client_address: String,
    pub(crate) peer_address: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum StoreState {
    Unspecified,
    Up,
}

impl StoreState {
    pub(crate) fn from_i32(value: i32) -> Option<Self> {
        match value {
            0 => Some(Self::Unspecified),
            1 => Some(Self::Up),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Region {
    pub(crate) region_id: u64,
    pub(crate) range: Interval,
    pub(crate) epoch: RegionEpoch,
    pub(crate) peers: Vec<Peer>,
}

#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RegionRoute {
    pub(crate) region: Region,
    pub(crate) leader: Option<Peer>,
    pub(crate) leader_term: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RegionContext {
    pub(crate) region_id: u64,
    pub(crate) epoch: RegionEpoch,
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
    pub(crate) start_key: Bytes,
    pub(crate) end_key: Bytes,
    pub(crate) peer_id: u64,
    pub(crate) epoch: RegionEpoch,
    pub(crate) peers: Vec<Peer>,
    pub(crate) leader_id: Option<u64>,
    pub(crate) leader_store_id: Option<u64>,
    pub(crate) leader_term: u64,
    pub(crate) watermark: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct KeyInterval {
    pub(crate) start_key: Bytes,
    pub(crate) end_key: Option<Bytes>,
}

/// 单个key或半开区间[start, end)的owned视图。
///
/// `Point`明确表示单点读取；`Interval`的`end = None`表示资源内无上界。
/// 不使用空Bytes同时表达单点和无界范围。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum KeyRange {
    PointKey(Bytes),
    Interval(KeyInterval),
}
