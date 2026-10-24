use bytes::Bytes;

use crate::command::RegionEpoch;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PeerIdentity {
    pub(crate) peer_id: u64,
    pub(crate) store_id: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PeerProgress {
    pub(crate) peer_id: u64,
    pub(crate) matched_index: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StoreRecord {
    pub(crate) store_id: u64,
    pub(crate) client_address: String,
    pub(crate) peer_address: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct IdRange {
    pub(crate) first_id: u64,
    pub(crate) count: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RegionRoute {
    pub(crate) region_id: u64,
    pub(crate) start_key: Bytes,
    pub(crate) end_key: Bytes,
    pub(crate) epoch: RegionEpoch,
    pub(crate) peers: Vec<PeerIdentity>,
    pub(crate) leader: Option<PeerIdentity>,
    pub(crate) leader_term: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BootstrapInput {
    pub(crate) store_id: u64,
    pub(crate) region_id: u64,
    pub(crate) peers: Vec<PeerIdentity>,
    pub(crate) start_key: Bytes,
    pub(crate) end_key: Bytes,
    pub(crate) epoch: RegionEpoch,
}

#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub(crate) enum ControlDecodeError {
    #[error("control plane protocol error: {0}")]
    Protocol(&'static str),
    #[error("scheduler rejected the request: {0}")]
    Remote(#[source] RemoteRejection),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RemoteRejection {
    kind: RemoteRejectionKind,
    message: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RemoteRejectionKind {
    RegionNotFound,
    AlreadyBootstrapped { region_id: u64 },
    Other,
}

impl RemoteRejection {
    pub(super) fn new(kind: RemoteRejectionKind, message: String) -> Self {
        Self { kind, message }
    }

    pub(crate) fn is_region_not_found(&self) -> bool {
        self.kind == RemoteRejectionKind::RegionNotFound
    }

    pub(crate) fn already_bootstrapped_region_id(&self) -> Option<u64> {
        match self.kind {
            RemoteRejectionKind::AlreadyBootstrapped { region_id } => Some(region_id),
            _ => None,
        }
    }
}

impl std::fmt::Display for RemoteRejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for RemoteRejection {}
