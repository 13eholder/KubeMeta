use bytes::Bytes;

use crate::error::RequestError;
use crate::model::{
    BootstrapInput, PeerId, PeerRecord, RegionEpoch, RegionId, RegionRecord, StoreId,
};

pub(crate) const BOOTSTRAP_START_KEY: &[u8] = b"/registry/";
pub(crate) const BOOTSTRAP_END_KEY: &[u8] = b"/registry0";
pub(crate) const BOOTSTRAP_EPOCH_VERSION: u64 = 1;
pub(crate) const BOOTSTRAP_EPOCH_CONF_VER: u64 = 1;

pub(crate) struct BootstrapTopology {
    pub(crate) store_id: StoreId,
    pub(crate) region_id: RegionId,
    pub(crate) start_key: Bytes,
    pub(crate) end_key: Bytes,
    pub(crate) epoch: RegionEpoch,
    pub(crate) peers: Vec<PeerRecord>,
}

impl BootstrapTopology {
    pub(crate) fn from_input(input: &BootstrapInput) -> Self {
        Self {
            store_id: input.store_id,
            region_id: RegionId::from(input.region_id.meta_id()),
            start_key: input.start_key.clone(),
            end_key: input.end_key.clone(),
            epoch: input.epoch,
            peers: input
                .peers
                .iter()
                .map(|peer| PeerRecord {
                    id: PeerId::from(peer.id.meta_id()),
                    store_id: peer.store_id,
                })
                .collect(),
        }
    }



    pub(crate) fn into_region_record(self) -> RegionRecord {
        RegionRecord {
            id: self.region_id,
            start_key: self.start_key,
            end_key: self.end_key,
            epoch: self.epoch,
            peers: self.peers,
        }
    }
}

pub(crate) fn canonicalize_peers(peers: &mut [PeerRecord]) {
    peers.sort_by_key(|peer| peer.id);
}


pub(crate) fn validate(topology: &BootstrapTopology) -> Result<(), RequestError> {
    if topology.peers.is_empty() {
        return Err(RequestError::InvalidArgument {
            field: "region.peers",
            reason: "bootstrap region requires at least one peer".to_string(),
        });
    }
    if topology
        .peers
        .windows(2)
        .any(|pair| pair[0].id >= pair[1].id)
    {
        return Err(RequestError::InvalidArgument {
            field: "region.peers",
            reason: "bootstrap peers must be unique and sorted by peer id".to_string(),
        });
    }
    let mut peer_stores = std::collections::BTreeSet::new();
    for peer in &topology.peers {
        if !peer_stores.insert(peer.store_id) {
            return Err(RequestError::InvalidArgument {
                field: "region.peers",
                reason: "bootstrap peer stores must be unique".to_string(),
            });
        }
    }
    if !peer_stores.contains(&topology.store_id) {
        return Err(RequestError::InvalidArgument {
            field: "region.peers",
            reason: "peer stores must include the bootstrapped store".to_string(),
        });
    }
    if topology.start_key.as_ref() != BOOTSTRAP_START_KEY
        || topology.end_key.as_ref() != BOOTSTRAP_END_KEY
    {
        return Err(RequestError::InvalidArgument {
            field: "region",
            reason: "bootstrap region must cover the fixed range".to_string(),
        });
    }
    if topology.epoch.version != BOOTSTRAP_EPOCH_VERSION
        || topology.epoch.conf_ver != BOOTSTRAP_EPOCH_CONF_VER
    {
        return Err(RequestError::InvalidArgument {
            field: "region.epoch",
            reason: "bootstrap region epoch must be (1, 1)".to_string(),
        });
    }
    if topology.store_id.meta_id() == topology.region_id.meta_id()
        || topology.peers.iter().any(|peer| {
            peer.id.meta_id() == topology.store_id.meta_id()
                || peer.id.meta_id() == topology.region_id.meta_id()
        })
    {
        return Err(RequestError::InvalidArgument {
            field: "region_id",
            reason: "store, region and peer ids must differ".to_string(),
        });
    }
    Ok(())
}
