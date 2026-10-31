use std::collections::HashSet;

use bytes::Bytes;
use kubemeta_proto::kubemeta as native;

use super::envelope;
use crate::command::{
    BootstrapInput, ControlDecodeError, IdRange, Interval, Peer, Region, RegionEpoch, RegionRoute,
    Store,
};

pub(crate) fn encode_get_members() -> native::GetMembersRequest {
    native::GetMembersRequest {}
}

pub(crate) fn decode_get_members(
    response: native::GetMembersResponse,
) -> Result<u64, ControlDecodeError> {
    let Some(header) = response.header else {
        return Err(ControlDecodeError::Protocol("response header is missing"));
    };
    if let Some(error) = header.error {
        return Err(super::remote_rejection(error));
    }
    if header.cluster_id == 0 {
        return Err(ControlDecodeError::Protocol(
            "discovery reported a zero cluster id",
        ));
    }
    Ok(header.cluster_id)
}

pub(crate) fn encode_alloc_id(cluster_id: u64, count: u32) -> native::AllocIdRequest {
    native::AllocIdRequest {
        header: Some(native::RequestHeader { cluster_id }),
        count,
    }
}

pub(crate) fn decode_alloc_id(
    response: native::AllocIdResponse,
    cluster_id: u64,
    count: u32,
) -> Result<IdRange, ControlDecodeError> {
    envelope(response.header, cluster_id)?;
    let Some(span) = count.checked_sub(1) else {
        return Err(ControlDecodeError::Protocol(
            "allocated id count must be positive",
        ));
    };
    if response.count != count {
        return Err(ControlDecodeError::Protocol(
            "allocated id count does not match the request",
        ));
    }
    let Some(last) = response.first_id.checked_add(u64::from(span)) else {
        return Err(ControlDecodeError::Protocol("allocated id range overflows"));
    };
    if response.first_id == 0 || last == u64::MAX {
        return Err(ControlDecodeError::Protocol(
            "allocated id range is not usable",
        ));
    }
    Ok(IdRange {
        first_id: response.first_id,
        count,
    })
}

pub(crate) fn encode_put_store(cluster_id: u64, store: &Store) -> native::PutStoreRequest {
    native::PutStoreRequest {
        header: Some(native::RequestHeader { cluster_id }),
        store: Some(native::Store {
            store_id: store.store_id,
            client_address: store.client_address.clone(),
            peer_address: store.peer_address.clone(),
        }),
    }
}

pub(crate) fn decode_put_store(
    response: native::PutStoreResponse,
    cluster_id: u64,
    store_id: u64,
) -> Result<(), ControlDecodeError> {
    envelope(response.header, cluster_id)?;
    let Some(store) = response.store else {
        return Err(ControlDecodeError::Protocol(
            "put store response is missing the store",
        ));
    };
    if store.store_id != store_id {
        return Err(ControlDecodeError::Protocol(
            "put store response echoes another store",
        ));
    }
    Ok(())
}

pub(crate) fn encode_bootstrap(
    cluster_id: u64,
    input: &BootstrapInput,
) -> native::BootstrapRequest {
    native::BootstrapRequest {
        header: Some(native::RequestHeader { cluster_id }),
        region: Some(native::Region {
            region_id: input.region.region_id,
            range: Some(native::Interval {
                start_key: input.region.range.start_key.clone(),
                end_key: input.region.range.end_key.clone(),
            }),
            epoch: Some(native::RegionEpoch {
                version: input.region.epoch.version,
                conf_ver: input.region.epoch.conf_ver,
            }),
            peers: input
                .region
                .peers
                .iter()
                .map(|peer| native::Peer {
                    peer_id: peer.peer_id,
                    store_id: peer.store_id,
                })
                .collect(),
        }),
        store_id: input.store_id,
    }
}

pub(crate) fn decode_bootstrap(
    response: native::BootstrapResponse,
    cluster_id: u64,
) -> Result<(), ControlDecodeError> {
    envelope(response.header, cluster_id)
}

pub(crate) fn encode_get_region(cluster_id: u64, key: Bytes) -> native::GetRegionRequest {
    native::GetRegionRequest {
        header: Some(native::RequestHeader { cluster_id }),
        key,
    }
}

pub(crate) fn decode_get_region(
    response: native::GetRegionResponse,
    cluster_id: u64,
    key: &[u8],
) -> Result<RegionRoute, ControlDecodeError> {
    envelope(response.header, cluster_id)?;
    let Some(route) = response.route else {
        return Err(ControlDecodeError::Protocol(
            "get region response is missing the route",
        ));
    };
    let route = decode_route(route)?;
    if route.region.range.start_key.as_ref() > key || key >= route.region.range.end_key.as_ref() {
        return Err(ControlDecodeError::Protocol(
            "get region route does not cover the requested key",
        ));
    }
    Ok(route)
}

pub(crate) fn encode_get_region_by_id(
    cluster_id: u64,
    region_id: u64,
) -> native::GetRegionByIdRequest {
    native::GetRegionByIdRequest {
        header: Some(native::RequestHeader { cluster_id }),
        region_id,
    }
}

pub(crate) fn decode_get_region_by_id(
    response: native::GetRegionByIdResponse,
    cluster_id: u64,
    region_id: u64,
) -> Result<RegionRoute, ControlDecodeError> {
    envelope(response.header, cluster_id)?;
    let Some(route) = response.route else {
        return Err(ControlDecodeError::Protocol(
            "get region by id response is missing the route",
        ));
    };
    let route = decode_route(route)?;
    if route.region.region_id != region_id {
        return Err(ControlDecodeError::Protocol(
            "get region by id response echoes another region",
        ));
    }
    Ok(route)
}

pub(crate) fn encode_get_all_stores(cluster_id: u64) -> native::GetAllStoresRequest {
    native::GetAllStoresRequest {
        header: Some(native::RequestHeader { cluster_id }),
    }
}

pub(crate) fn decode_get_all_stores(
    response: native::GetAllStoresResponse,
    cluster_id: u64,
) -> Result<Vec<Store>, ControlDecodeError> {
    envelope(response.header, cluster_id)?;
    let mut records = Vec::with_capacity(response.stores.len());
    let mut store_ids = HashSet::with_capacity(response.stores.len());
    for store in response.stores {
        let record = decode_store(store)?;
        if !store_ids.insert(record.store_id) {
            return Err(ControlDecodeError::Protocol(
                "get all stores reported a duplicate store",
            ));
        }
        records.push(record);
    }
    Ok(records)
}

pub(crate) fn encode_get_store(cluster_id: u64, store_id: u64) -> native::GetStoreRequest {
    native::GetStoreRequest {
        header: Some(native::RequestHeader { cluster_id }),
        store_id,
    }
}

pub(crate) fn decode_get_store(
    response: native::GetStoreResponse,
    cluster_id: u64,
    store_id: u64,
) -> Result<Store, ControlDecodeError> {
    envelope(response.header, cluster_id)?;
    let store = response.store.ok_or(ControlDecodeError::Protocol(
        "get store response is missing the store",
    ))?;
    let store = decode_store(store)?;
    if store.store_id != store_id {
        return Err(ControlDecodeError::Protocol(
            "get store response carries another store",
        ));
    }
    if store
        .peer_address
        .parse::<std::net::SocketAddrV4>()
        .ok()
        .is_none_or(|address| address.port() == 0)
    {
        return Err(ControlDecodeError::Protocol(
            "get store response carries an invalid peer address",
        ));
    }
    Ok(store)
}

fn decode_store(store: native::Store) -> Result<Store, ControlDecodeError> {
    if store.store_id == 0 {
        return Err(ControlDecodeError::Protocol(
            "store record carries a zero store id",
        ));
    }
    Ok(Store {
        store_id: store.store_id,
        client_address: store.client_address,
        peer_address: store.peer_address,
    })
}

fn decode_route(route: native::RegionRoute) -> Result<RegionRoute, ControlDecodeError> {
    let Some(region) = route.region else {
        return Err(ControlDecodeError::Protocol(
            "region route is missing the region",
        ));
    };
    let Some(range) = region.range else {
        return Err(ControlDecodeError::Protocol(
            "region route is missing the range",
        ));
    };
    let Some(epoch) = region.epoch else {
        return Err(ControlDecodeError::Protocol(
            "region route is missing the epoch",
        ));
    };
    if range.start_key >= range.end_key {
        return Err(ControlDecodeError::Protocol("region route range is empty"));
    }
    if region.peers.is_empty() {
        return Err(ControlDecodeError::Protocol(
            "region route carries no peers",
        ));
    }
    let mut peers = Vec::with_capacity(region.peers.len());
    let mut peer_ids = HashSet::with_capacity(region.peers.len());
    let mut store_ids = HashSet::with_capacity(region.peers.len());
    for peer in region.peers {
        if peer.peer_id == 0 {
            return Err(ControlDecodeError::Protocol(
                "region route carries a zero peer id",
            ));
        }
        if !peer_ids.insert(peer.peer_id) || !store_ids.insert(peer.store_id) {
            return Err(ControlDecodeError::Protocol(
                "region route peers must have unique peer and store ids",
            ));
        }
        peers.push(Peer {
            peer_id: peer.peer_id,
            store_id: peer.store_id,
        });
    }
    let leader = route.leader.map(|leader| Peer {
        peer_id: leader.peer_id,
        store_id: leader.store_id,
    });
    if let Some(leader) = &leader
        && !peers.contains(leader)
    {
        return Err(ControlDecodeError::Protocol(
            "region route leader is not a member peer",
        ));
    }
    Ok(RegionRoute {
        region: Region {
            region_id: region.region_id,
            range: Interval {
                start_key: range.start_key,
                end_key: range.end_key,
            },
            epoch: RegionEpoch {
                version: epoch.version,
                conf_ver: epoch.conf_ver,
            },
            peers,
        },
        leader,
        leader_term: route.leader_term,
    })
}
#[cfg(test)]
#[path = "../../../tests/unit/command/codec/control.rs"]
mod tests;
