use std::collections::BTreeSet;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::watch;
use tokio::time::{Instant, sleep, timeout_at};

use super::{BootstrapError, check_cancelled};
use crate::command::{Interval, Peer, Region, RegionEpoch, RegionRoute, Store};
use crate::scheduler::BootstrapInput;
use crate::scheduler::{Client, ControlPlaneOperation};

pub(super) const REGION_START: &[u8] = b"/registry/";
pub(super) const REGION_END: &[u8] = b"/registry0";
pub(super) const TOPOLOGY_WAIT_TIMEOUT: Duration = Duration::from_secs(5);
const TOPOLOGY_POLL_INTERVAL: Duration = Duration::from_millis(50);
pub(super) const INITIAL_EPOCH: RegionEpoch = RegionEpoch {
    version: 1,
    conf_ver: 1,
};

pub(super) async fn bootstrap_topology(
    scheduler: &mut Client,
    store_id: u64,
    replicas: u32,
    stop: &mut watch::Receiver<bool>,
) -> Result<Region, BootstrapError> {
    let mut stores = wait_for_stores(scheduler, replicas, stop).await?;
    check_cancelled(stop)?;
    let id_count = replicas
        .checked_add(1)
        .ok_or_else(|| BootstrapError::Topology {
            reason: format!("replica count {replicas} leaves no id for the region"),
        })?;
    let ids = scheduler
        .alloc_id(id_count)
        .await
        .map_err(|source| BootstrapError::Scheduler {
            operation: ControlPlaneOperation::AllocId,
            source,
        })?;
    check_cancelled(stop)?;
    stores.sort_by_key(|store| store.store_id);
    let region = Region {
        region_id: ids.first_id,
        range: Interval {
            start_key: Bytes::from_static(REGION_START),
            end_key: Bytes::from_static(REGION_END),
        },
        epoch: INITIAL_EPOCH,
        peers: stores
            .iter()
            .enumerate()
            .map(|(offset, store)| Peer {
                peer_id: ids.first_id + 1 + offset as u64,
                store_id: store.store_id,
            })
            .collect(),
    };
    if !region.peers.iter().any(|peer| peer.store_id == store_id) {
        return Err(BootstrapError::Topology {
            reason: format!("cluster store list does not include store {store_id}"),
        });
    }
    let input = BootstrapInput { store_id, region };
    let result = scheduler.bootstrap(&input).await;
    check_cancelled(stop)?;
    match result {
        Ok(()) => Ok(input.region),
        Err(error) if error.is_already_bootstrapped() => {
            let region_id = error
                .already_bootstrapped_region_id()
                .expect("typed bootstrap rejection carries its region");
            let route = scheduler
                .get_region_by_id(region_id)
                .await
                .map_err(|source| BootstrapError::Scheduler {
                    operation: ControlPlaneOperation::GetRegion,
                    source,
                })?;
            check_cancelled(stop)?;
            let actual: BTreeSet<_> = route
                .region
                .peers
                .iter()
                .map(|peer| peer.store_id)
                .collect();
            let expected: BTreeSet<_> = stores.iter().map(|store| store.store_id).collect();
            if actual != expected {
                return Err(BootstrapError::Topology {
                    reason: String::from("bootstrap record does not cover the complete store set"),
                });
            }
            discover_route(store_id, route, replicas)
        }
        Err(source) => Err(BootstrapError::Scheduler {
            operation: ControlPlaneOperation::Bootstrap,
            source,
        }),
    }
}

pub(super) fn discover_route(
    store_id: u64,
    route: RegionRoute,
    replicas: u32,
) -> Result<Region, BootstrapError> {
    let mut region = route.region;
    if region.range.start_key.as_ref() != REGION_START
        || region.range.end_key.as_ref() != REGION_END
        || region.epoch != INITIAL_EPOCH
        || region.peers.len() != replicas as usize
        || !region.peers.iter().any(|peer| peer.store_id == store_id)
    {
        return Err(BootstrapError::Topology {
            reason: format!(
                "region {} does not match the fixed topology for store {store_id}",
                region.region_id
            ),
        });
    }
    region.peers.sort_unstable_by_key(|peer| peer.peer_id);
    Ok(region)
}

pub(super) async fn join_topology(
    scheduler: &mut Client,
    store_id: u64,
    replicas: u32,
    stop: &mut watch::Receiver<bool>,
) -> Result<Region, BootstrapError> {
    let route = wait_for_region(scheduler, stop).await?;
    check_cancelled(stop)?;
    discover_route(store_id, route, replicas)
}

async fn wait_for_stores(
    scheduler: &mut Client,
    replicas: u32,
    stop: &mut watch::Receiver<bool>,
) -> Result<Vec<Store>, BootstrapError> {
    let deadline = Instant::now() + TOPOLOGY_WAIT_TIMEOUT;
    loop {
        check_cancelled(stop)?;
        let stores = match timeout_at(deadline, scheduler.get_all_stores()).await {
            Ok(Ok(stores)) => stores,
            Ok(Err(source)) => {
                return Err(BootstrapError::Scheduler {
                    operation: ControlPlaneOperation::GetAllStores,
                    source,
                });
            }
            Err(_) => {
                return Err(BootstrapError::Topology {
                    reason: format!("timed out waiting for {replicas} stores"),
                });
            }
        };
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
                if changed.is_err() || *stop.borrow_and_update() { return Err(BootstrapError::Canceled); }
            }
            _ = sleep(TOPOLOGY_POLL_INTERVAL) => {}
        }
    }
}

async fn wait_for_region(
    scheduler: &mut Client,
    stop: &mut watch::Receiver<bool>,
) -> Result<RegionRoute, BootstrapError> {
    let deadline = Instant::now() + TOPOLOGY_WAIT_TIMEOUT;
    loop {
        check_cancelled(stop)?;
        let result = match timeout_at(
            deadline,
            scheduler.get_region(Bytes::from_static(REGION_START)),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => {
                return Err(BootstrapError::Topology {
                    reason: String::from("timed out waiting for the bootstrap record"),
                });
            }
        };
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
                        if changed.is_err() || *stop.borrow_and_update() { return Err(BootstrapError::Canceled); }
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
