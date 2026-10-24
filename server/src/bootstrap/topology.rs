use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::watch;
use tokio::time::{Instant, sleep};

use super::{BootstrapError, BoundIdentity, IdentityError, check_cancelled};
use crate::command::{BootstrapInput, Peer, RegionEpoch, RegionRoute, Store};
use crate::context::PeerNode;
use crate::scheduler::{Client, ControlPlaneOperation};

pub(super) const REGION_START: &[u8] = b"/registry/";
pub(super) const REGION_END: &[u8] = b"/registry0";
pub(super) const TOPOLOGY_WAIT_TIMEOUT: Duration = Duration::from_secs(5);
const TOPOLOGY_POLL_INTERVAL: Duration = Duration::from_millis(50);
pub(super) const INITIAL_EPOCH: RegionEpoch = RegionEpoch {
    version: 1,
    conf_ver: 1,
};

pub(super) struct DiscoveredRegion {
    pub(super) region_id: u64,
    pub(super) local_peer_id: u64,
    pub(super) peers: BTreeMap<u64, PeerNode>,
}

pub(super) async fn bootstrap_topology(
    scheduler: &mut Client,
    store_id: u64,
    replicas: u32,
    deadline: Instant,
    stop: &mut watch::Receiver<bool>,
) -> Result<DiscoveredRegion, BootstrapError> {
    let mut stores = wait_for_stores(scheduler, replicas, deadline, stop).await?;
    check_cancelled(stop)?;
    let Some(id_count) = replicas.checked_add(1) else {
        return Err(BootstrapError::Topology {
            reason: format!("replica count {replicas} leaves no id for the region"),
        });
    };
    check_cancelled(stop)?;
    let ids = scheduler
        .alloc_id(id_count, deadline)
        .await
        .map_err(|source| BootstrapError::Scheduler {
            operation: ControlPlaneOperation::AllocId,
            source,
        })?;
    check_cancelled(stop)?;
    stores.sort_by_key(|store| store.store_id);
    let mut peers = BTreeMap::new();
    let mut local_peer_id = None;
    for (offset, store) in stores.iter().enumerate() {
        let peer_id = ids.first_id + 1 + offset as u64;
        if store.store_id == store_id {
            local_peer_id = Some(peer_id);
        }
        peers.insert(
            peer_id,
            PeerNode {
                store_id: store.store_id,
                peer_address: store.peer_address.clone(),
            },
        );
    }
    let Some(local_peer_id) = local_peer_id else {
        return Err(BootstrapError::Topology {
            reason: format!("cluster store list does not include store {store_id}"),
        });
    };
    let input = BootstrapInput {
        store_id,
        region_id: ids.first_id,
        peers: peers
            .iter()
            .map(|(peer_id, node)| Peer {
                peer_id: *peer_id,
                store_id: node.store_id,
            })
            .collect(),
        start_key: Bytes::from_static(REGION_START),
        end_key: Bytes::from_static(REGION_END),
        epoch: INITIAL_EPOCH,
    };
    check_cancelled(stop)?;
    let bootstrap = scheduler.bootstrap(&input, deadline).await;
    check_cancelled(stop)?;
    match bootstrap {
        Ok(()) => Ok(DiscoveredRegion {
            region_id: ids.first_id,
            local_peer_id,
            peers,
        }),
        Err(error) if error.is_already_bootstrapped() => {
            let Some(existing_region_id) = error.already_bootstrapped_region_id() else {
                return Err(BootstrapError::Topology {
                    reason: String::from(
                        "already bootstrapped rejection does not carry the region id",
                    ),
                });
            };
            adopt_existing(
                scheduler,
                store_id,
                existing_region_id,
                &stores,
                deadline,
                stop,
            )
            .await
        }
        Err(source) => Err(BootstrapError::Scheduler {
            operation: ControlPlaneOperation::Bootstrap,
            source,
        }),
    }
}

async fn adopt_existing(
    scheduler: &mut Client,
    store_id: u64,
    region_id: u64,
    stores: &[Store],
    deadline: Instant,
    stop: &mut watch::Receiver<bool>,
) -> Result<DiscoveredRegion, BootstrapError> {
    check_cancelled(stop)?;
    let route = scheduler
        .get_region_by_id(region_id, deadline)
        .await
        .map_err(|source| BootstrapError::Scheduler {
            operation: ControlPlaneOperation::GetRegion,
            source,
        })?;
    check_cancelled(stop)?;
    discover_route(store_id, route, stores)
}

pub(super) fn discover_route(
    store_id: u64,
    route: RegionRoute,
    stores: &[Store],
) -> Result<DiscoveredRegion, BootstrapError> {
    if route.region.range.start_key != Bytes::from_static(REGION_START)
        || route.region.range.end_key != Bytes::from_static(REGION_END)
        || route.region.epoch != INITIAL_EPOCH
    {
        return Err(BootstrapError::Topology {
            reason: format!(
                "bootstrap record for region {} does not match the fixed range and epoch",
                route.region.region_id
            ),
        });
    }
    let mut stores_by_id = BTreeMap::new();
    for store in stores {
        if stores_by_id.insert(store.store_id, store).is_some() {
            return Err(BootstrapError::Topology {
                reason: String::from("scheduler returned duplicate stores"),
            });
        }
    }
    if route.region.peers.len() != stores_by_id.len() {
        return Err(BootstrapError::Topology {
            reason: format!(
                "bootstrap record does not cover the complete store set: region {} has {} peers but scheduler returned {} stores",
                route.region.region_id,
                route.region.peers.len(),
                stores_by_id.len()
            ),
        });
    }
    let mut peers = BTreeMap::new();
    let mut member_stores = BTreeSet::new();
    let mut local_peer_id = None;
    for peer in &route.region.peers {
        let Some(store) = stores_by_id.get(&peer.store_id) else {
            return Err(BootstrapError::Topology {
                reason: String::from("bootstrap record refers to an unknown store"),
            });
        };
        if peers.contains_key(&peer.peer_id) || !member_stores.insert(peer.store_id) {
            return Err(BootstrapError::Topology {
                reason: String::from("bootstrap record contains duplicate peer identities"),
            });
        }
        if peer.store_id == store_id && local_peer_id.replace(peer.peer_id).is_some() {
            return Err(BootstrapError::Topology {
                reason: format!("bootstrap record carries multiple peers for store {store_id}"),
            });
        }
        peers.insert(
            peer.peer_id,
            PeerNode {
                store_id: peer.store_id,
                peer_address: store.peer_address.clone(),
            },
        );
    }
    if member_stores.len() != stores_by_id.len() {
        return Err(BootstrapError::Topology {
            reason: String::from("bootstrap record does not map every store to one peer"),
        });
    }
    let Some(local_peer_id) = local_peer_id else {
        return Err(BootstrapError::Topology {
            reason: format!(
                "bootstrap record for region {} carries no peer on store {store_id}",
                route.region.region_id
            ),
        });
    };
    Ok(DiscoveredRegion {
        region_id: route.region.region_id,
        local_peer_id,
        peers,
    })
}

pub(super) fn verify_allocated_store(
    store: &Store,
    stores: &[Store],
) -> Result<(), BootstrapError> {
    let mut existing = None;
    for current in stores {
        if current.store_id == store.store_id {
            if existing.replace(current).is_some() {
                return Err(BootstrapError::Identity(IdentityError::IdentityConflict));
            }
        } else if current.client_address == store.client_address
            || current.client_address == store.peer_address
            || current.peer_address == store.client_address
            || current.peer_address == store.peer_address
        {
            return Err(BootstrapError::Identity(IdentityError::AddressConflict));
        }
    }
    if existing.is_some_and(|current: &Store| {
        current.client_address != store.client_address || current.peer_address != store.peer_address
    }) {
        return Err(BootstrapError::Identity(IdentityError::IdentityConflict));
    }
    Ok(())
}

pub(super) fn verify_bound(
    bound: &BoundIdentity,
    stores: &[Store],
    route: &RegionRoute,
) -> Result<DiscoveredRegion, BootstrapError> {
    let conflict = || BootstrapError::Identity(IdentityError::IdentityConflict);
    if bound.region_id == 0
        || bound.region_id == u64::MAX
        || bound.allocated.store_id == 0
        || bound.allocated.store_id == u64::MAX
        || bound.local_peer_id == 0
        || bound.local_peer_id == u64::MAX
        || bound.peers.is_empty()
        || bound.start_key != Bytes::from_static(REGION_START)
        || bound.end_key != Bytes::from_static(REGION_END)
        || bound.epoch != INITIAL_EPOCH
        || route.region.region_id != bound.region_id
        || route.region.range.start_key != bound.start_key
        || route.region.range.end_key != bound.end_key
        || route.region.epoch != bound.epoch
    {
        return Err(conflict());
    }
    let local = bound.peers.get(&bound.local_peer_id).ok_or_else(conflict)?;
    if local.store_id != bound.allocated.store_id
        || local.peer_address != bound.allocated.peer_address.to_string()
    {
        return Err(conflict());
    }

    let mut stores_by_id = BTreeMap::new();
    for store in stores {
        if stores_by_id.insert(store.store_id, store).is_some() {
            return Err(conflict());
        }
    }
    let expected_store_ids: BTreeSet<u64> =
        bound.peers.values().map(|peer| peer.store_id).collect();
    if expected_store_ids.len() != bound.peers.len()
        || expected_store_ids.len() != stores_by_id.len()
        || !expected_store_ids
            .iter()
            .all(|store_id| stores_by_id.contains_key(store_id))
        || !route.region.peers.iter().all(|peer| {
            bound
                .peers
                .get(&peer.peer_id)
                .is_some_and(|expected| expected.store_id == peer.store_id)
        })
        || route.region.peers.len() != bound.peers.len()
    {
        return Err(conflict());
    }
    let mut route_peers = BTreeMap::new();
    let mut member_stores = BTreeSet::new();
    for peer in &route.region.peers {
        if route_peers.insert(peer.peer_id, peer.store_id).is_some()
            || !member_stores.insert(peer.store_id)
        {
            return Err(conflict());
        }
    }
    let expected_peers: BTreeMap<u64, u64> = bound
        .peers
        .iter()
        .map(|(peer_id, peer)| (*peer_id, peer.store_id))
        .collect();
    if route_peers != expected_peers || member_stores != expected_store_ids {
        return Err(conflict());
    }
    for peer in bound.peers.values() {
        if stores_by_id
            .get(&peer.store_id)
            .is_none_or(|store| store.peer_address != peer.peer_address)
        {
            return Err(conflict());
        }
    }
    let local_store = stores_by_id
        .get(&bound.allocated.store_id)
        .ok_or_else(conflict)?;
    if local_store.client_address != bound.allocated.client_address.to_string() {
        return Err(conflict());
    }
    let peers = bound
        .peers
        .iter()
        .map(|(peer_id, peer)| {
            (
                *peer_id,
                PeerNode {
                    store_id: peer.store_id,
                    peer_address: peer.peer_address.clone(),
                },
            )
        })
        .collect();
    Ok(DiscoveredRegion {
        region_id: bound.region_id,
        local_peer_id: bound.local_peer_id,
        peers,
    })
}

pub(super) async fn join_topology(
    scheduler: &mut Client,
    store_id: u64,
    deadline: Instant,
    stop: &mut watch::Receiver<bool>,
) -> Result<DiscoveredRegion, BootstrapError> {
    let route = wait_for_region(scheduler, deadline, stop).await?;
    check_cancelled(stop)?;
    let stores =
        scheduler
            .get_all_stores(deadline)
            .await
            .map_err(|source| BootstrapError::Scheduler {
                operation: ControlPlaneOperation::GetAllStores,
                source,
            })?;
    check_cancelled(stop)?;
    discover_route(store_id, route, &stores)
}

async fn wait_for_stores(
    scheduler: &mut Client,
    replicas: u32,
    deadline: Instant,
    stop: &mut watch::Receiver<bool>,
) -> Result<Vec<Store>, BootstrapError> {
    let deadline = deadline.min(Instant::now() + TOPOLOGY_WAIT_TIMEOUT);
    loop {
        check_cancelled(stop)?;
        let stores = scheduler.get_all_stores(deadline).await.map_err(|source| {
            BootstrapError::Scheduler {
                operation: ControlPlaneOperation::GetAllStores,
                source,
            }
        })?;
        check_cancelled(stop)?;
        if stores.len() > replicas as usize {
            return Err(BootstrapError::Topology {
                reason: format!(
                    "cluster registers {} stores but replicas is {replicas}",
                    stores.len()
                ),
            });
        }
        if stores.len() == replicas as usize {
            return Ok(stores);
        }
        if Instant::now() + TOPOLOGY_POLL_INTERVAL >= deadline {
            return Err(BootstrapError::Topology {
                reason: format!(
                    "timed out waiting for {replicas} stores; {} registered",
                    stores.len()
                ),
            });
        }
        tokio::select! {
            biased;
            changed = stop.changed() => {
                if changed.is_err() || *stop.borrow_and_update() {
                    return Err(BootstrapError::Canceled);
                }
            }
            _ = sleep(TOPOLOGY_POLL_INTERVAL) => {}
        }
    }
}

async fn wait_for_region(
    scheduler: &mut Client,
    deadline: Instant,
    stop: &mut watch::Receiver<bool>,
) -> Result<RegionRoute, BootstrapError> {
    let deadline = deadline.min(Instant::now() + TOPOLOGY_WAIT_TIMEOUT);
    loop {
        check_cancelled(stop)?;
        let result = scheduler
            .get_region(Bytes::from_static(REGION_START), deadline)
            .await;
        check_cancelled(stop)?;
        match result {
            Ok(route) => return Ok(route),
            Err(error) if error.is_region_not_found() => {
                if Instant::now() + TOPOLOGY_POLL_INTERVAL >= deadline {
                    return Err(BootstrapError::Topology {
                        reason: String::from("timed out waiting for the bootstrap record"),
                    });
                }
                tokio::select! {
                    biased;
                    changed = stop.changed() => {
                        if changed.is_err() || *stop.borrow_and_update() {
                            return Err(BootstrapError::Canceled);
                        }
                    }
                    _ = sleep(TOPOLOGY_POLL_INTERVAL) => {}
                }
            }
            Err(source) => {
                return Err(BootstrapError::Scheduler {
                    operation: ControlPlaneOperation::GetRegion,
                    source,
                });
            }
        }
    }
}
