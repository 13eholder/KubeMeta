mod identity;
pub(crate) mod node;

pub(crate) use identity::{
    AllocatedIdentity, BoundIdentity, IdentityError, IdentityPeer, StoreIdentity, load_identity,
    persist_identity,
};

use fs_err as fs;
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::net::SocketAddrV4;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, sleep};

use crate::tasks::join_error;

use crate::command::{
    BootstrapInput, HeartbeatState, PeerIdentity, RegionEpoch, RegionRoute, RevisionRequest,
    StoreRecord,
};
use crate::config::Config;
use crate::context::{PeerNode, RegionMeta, StoreMeta};
use crate::node::NodeStorage;
use crate::peer::PeerStartMode;
use crate::scheduler::{Client, ControlPlaneOperation, Error as SchedulerError, HeartbeatConfig};

const REGION_START: &[u8] = b"/registry/";
const REGION_END: &[u8] = b"/registry0";
const STORE_ID_COUNT: u32 = 1;
const TOPOLOGY_WAIT_TIMEOUT: Duration = Duration::from_secs(5);
const TOPOLOGY_POLL_INTERVAL: Duration = Duration::from_millis(50);
const CONTROL_PLANE_DEADLINE: Duration = Duration::from_secs(10);
const INITIAL_EPOCH: RegionEpoch = RegionEpoch {
    version: 1,
    conf_ver: 1,
};

pub(crate) struct AssembledNode {
    pub(crate) node: Arc<NodeStorage>,
    pub(crate) plan: BTreeMap<u64, PeerStartMode>,
    pub(crate) client: Client,
    pub(crate) heartbeat_rx: watch::Receiver<Arc<HeartbeatState>>,
    pub(crate) revision_tx: mpsc::Sender<RevisionRequest>,
    pub(crate) revision_rx: mpsc::Receiver<RevisionRequest>,
    pub(crate) heartbeats: HeartbeatConfig,
    pub(crate) observation_interval: Duration,
}

pub(crate) struct PreparedBind {
    pub(crate) client_address: SocketAddrV4,
    pub(crate) peer_address: SocketAddrV4,
    pub(crate) identity: Option<StoreIdentity>,
}
pub(crate) fn prepare_bind(config: &Config) -> Result<PreparedBind, IdentityError> {
    let identity = load_identity(&config.storage.data_dir)?;
    let client_address = config.network.client_address;
    let peer_address = config.network.peer_address;
    let (client_address, peer_address) = match &identity {
        Some(StoreIdentity::Allocated(allocated)) => (
            restore_address(client_address, allocated.client_address)?,
            restore_address(peer_address, allocated.peer_address)?,
        ),
        Some(StoreIdentity::Bound(bound)) => (
            restore_address(client_address, bound.allocated.client_address)?,
            restore_address(peer_address, bound.allocated.peer_address)?,
        ),
        None => (client_address, peer_address),
    };
    Ok(PreparedBind {
        client_address,
        peer_address,
        identity,
    })
}

fn restore_address(
    configured: SocketAddrV4,
    stored: SocketAddrV4,
) -> Result<SocketAddrV4, IdentityError> {
    if stored.port() == 0
        || configured.ip() != stored.ip()
        || (configured.port() != 0 && configured.port() != stored.port())
    {
        return Err(IdentityError::AddressConflict);
    }
    Ok(stored)
}

fn reject_existing_business_data(config: &Config) -> Result<(), IdentityError> {
    for (path, allow_identity_temp) in [
        (config.storage.data_dir.as_path(), true),
        (config.storage.snap_dir.as_path(), false),
    ] {
        let entries = match fs::read_dir(path) {
            Ok(entries) => entries,
            Err(source) if source.kind() == std::io::ErrorKind::NotFound => continue,
            Err(source) => {
                return Err(IdentityError::Io {
                    path: path.to_path_buf(),
                    source,
                });
            }
        };
        for entry in entries {
            let entry = entry.map_err(|source| IdentityError::Io {
                path: path.to_path_buf(),
                source,
            })?;
            if allow_identity_temp && entry.file_name() == OsStr::new("store-identity.bin.tmp") {
                continue;
            }
            return Err(IdentityError::IdentityConflict);
        }
    }
    Ok(())
}

pub(crate) async fn assemble(
    config: Config,
    client_local_addr: SocketAddrV4,
    peer_local_addr: SocketAddrV4,
    identity: Option<StoreIdentity>,
    mut stop: watch::Receiver<bool>,
) -> Result<AssembledNode, BootstrapError> {
    check_cancelled(&mut stop)?;
    if identity.is_none() {
        let config = config.clone();
        blocking(move || reject_existing_business_data(&config).map_err(BootstrapError::from))
            .await?;
    }
    let client_address = client_local_addr;
    let peer_address = peer_local_addr;

    let deadline = Instant::now() + CONTROL_PLANE_DEADLINE;
    let mut client = Client::connect(config.scheduler.endpoint, deadline)
        .await
        .map_err(|source| BootstrapError::Scheduler {
            operation: ControlPlaneOperation::Discover,
            source,
        })?;
    check_cancelled(&mut stop)?;

    let mut bound_discovered = None;
    let identity = match identity {
        Some(StoreIdentity::Allocated(allocated)) => {
            if allocated.cluster_id != client.cluster_id()
                || allocated.client_address != client_address
                || allocated.peer_address != peer_address
            {
                return Err(BootstrapError::Identity(IdentityError::IdentityConflict));
            }
            StoreIdentity::Allocated(allocated)
        }
        Some(StoreIdentity::Bound(bound)) => {
            if bound.allocated.cluster_id != client.cluster_id()
                || bound.allocated.client_address != client_address
                || bound.allocated.peer_address != peer_address
            {
                return Err(BootstrapError::Identity(IdentityError::IdentityConflict));
            }
            let stores = client.get_all_stores(deadline).await.map_err(|source| {
                BootstrapError::Scheduler {
                    operation: ControlPlaneOperation::GetAllStores,
                    source,
                }
            })?;
            check_cancelled(&mut stop)?;
            let route = match client.get_region_by_id(bound.region_id, deadline).await {
                Ok(route) => route,
                Err(source) if source.is_region_not_found() => {
                    return Err(BootstrapError::Identity(IdentityError::IdentityConflict));
                }
                Err(source) => {
                    return Err(BootstrapError::Scheduler {
                        operation: ControlPlaneOperation::GetRegion,
                        source,
                    });
                }
            };
            check_cancelled(&mut stop)?;
            bound_discovered = Some(verify_bound(&bound, &stores, &route)?);
            StoreIdentity::Bound(bound)
        }
        None => {
            let store_ids = client
                .alloc_id(STORE_ID_COUNT, deadline)
                .await
                .map_err(|source| BootstrapError::Scheduler {
                    operation: ControlPlaneOperation::AllocId,
                    source,
                })?;
            check_cancelled(&mut stop)?;
            let allocated = AllocatedIdentity {
                cluster_id: client.cluster_id(),
                store_id: store_ids.first_id,
                client_address,
                peer_address,
            };
            persist_identity_async(
                config.storage.data_dir.clone(),
                StoreIdentity::Allocated(allocated.clone()),
            )
            .await?;
            check_cancelled(&mut stop)?;
            StoreIdentity::Allocated(allocated)
        }
    };
    let allocated = match &identity {
        StoreIdentity::Allocated(allocated) => allocated,
        StoreIdentity::Bound(bound) => &bound.allocated,
    };
    let store = StoreRecord {
        store_id: allocated.store_id,
        client_address: allocated.client_address.to_string(),
        peer_address: allocated.peer_address.to_string(),
    };
    if matches!(&identity, StoreIdentity::Allocated(_)) {
        let stores =
            client
                .get_all_stores(deadline)
                .await
                .map_err(|source| BootstrapError::Scheduler {
                    operation: ControlPlaneOperation::GetAllStores,
                    source,
                })?;
        check_cancelled(&mut stop)?;
        verify_allocated_store(&store, &stores)?;
    }
    client
        .put_store(&store, deadline)
        .await
        .map_err(|source| BootstrapError::Scheduler {
            operation: ControlPlaneOperation::PutStore,
            source,
        })?;
    check_cancelled(&mut stop)?;

    let discovered = match (&identity, bound_discovered) {
        (StoreIdentity::Bound(_), Some(discovered)) => discovered,
        (StoreIdentity::Bound(_), None) => unreachable!("bound identity was not verified"),
        (StoreIdentity::Allocated(_), None) if config.cluster.bootstrap => {
            match client
                .get_region(Bytes::from_static(REGION_START), deadline)
                .await
            {
                Ok(route) => {
                    let stores = client.get_all_stores(deadline).await.map_err(|source| {
                        BootstrapError::Scheduler {
                            operation: ControlPlaneOperation::GetAllStores,
                            source,
                        }
                    })?;
                    discover_route(allocated.store_id, route, &stores)?
                }
                Err(error) if error.is_region_not_found() => {
                    bootstrap_topology(
                        &mut client,
                        allocated.store_id,
                        config.cluster.replicas,
                        deadline,
                        &mut stop,
                    )
                    .await?
                }
                Err(source) => {
                    return Err(BootstrapError::Scheduler {
                        operation: ControlPlaneOperation::GetRegion,
                        source,
                    });
                }
            }
        }
        (StoreIdentity::Allocated(_), None) => {
            join_topology(&mut client, allocated.store_id, deadline, &mut stop).await?
        }
        (StoreIdentity::Allocated(_), Some(_)) => {
            unreachable!("allocated identity cannot have a bound topology")
        }
    };
    check_cancelled(&mut stop)?;

    if let StoreIdentity::Allocated(allocated) = &identity {
        let bound = BoundIdentity {
            allocated: allocated.clone(),
            region_id: discovered.region_id,
            local_peer_id: discovered.local_peer_id,
            start_key: Bytes::from_static(REGION_START),
            end_key: Bytes::from_static(REGION_END),
            epoch: INITIAL_EPOCH,
            peers: discovered
                .peers
                .iter()
                .map(|(peer_id, node)| {
                    (
                        *peer_id,
                        IdentityPeer {
                            store_id: node.store_id,
                            peer_address: node.peer_address.clone(),
                        },
                    )
                })
                .collect(),
        };
        persist_identity_async(config.storage.data_dir.clone(), StoreIdentity::Bound(bound))
            .await?;
        check_cancelled(&mut stop)?;
    }

    let mut store_meta = StoreMeta::new(client.cluster_id(), allocated.store_id);
    store_meta.add_region(
        discovered.region_id,
        RegionMeta::with_peers(
            Bytes::from_static(REGION_START),
            Bytes::from_static(REGION_END),
            discovered.local_peer_id,
            discovered.peers,
        ),
    );
    let store_interval = Duration::from_millis(config.scheduler.store_heartbeat_interval_ms);
    let region_interval = Duration::from_millis(config.scheduler.region_heartbeat_interval_ms);
    let heartbeats = HeartbeatConfig::new(store_interval, region_interval);
    let observation_interval = Duration::from_secs(1)
        .min(store_interval)
        .min(region_interval);
    let revision_capacity = store_meta
        .regions()
        .keys()
        .try_fold(0usize, |total, _| {
            total.checked_add(config.node.admission_permits.get())
        })
        .expect("revision request channel capacity overflowed");
    let (revision_tx, revision_rx) = mpsc::channel(revision_capacity);
    let (heartbeat_tx, heartbeat_rx) = watch::channel(Arc::new(HeartbeatState::Pending));
    let (node, plan) = node::bootstrap_node(config, store_meta, heartbeat_tx).await?;
    check_cancelled(&mut stop)?;
    Ok(AssembledNode {
        node,
        plan,
        client,
        heartbeat_rx,
        revision_tx,
        revision_rx,
        heartbeats,
        observation_interval,
    })
}

struct DiscoveredRegion {
    region_id: u64,
    local_peer_id: u64,
    peers: BTreeMap<u64, PeerNode>,
}

async fn bootstrap_topology(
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
            .map(|(peer_id, node)| PeerIdentity {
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
    stores: &[StoreRecord],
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

fn discover_route(
    store_id: u64,
    route: RegionRoute,
    stores: &[StoreRecord],
) -> Result<DiscoveredRegion, BootstrapError> {
    if route.start_key != Bytes::from_static(REGION_START)
        || route.end_key != Bytes::from_static(REGION_END)
        || route.epoch != INITIAL_EPOCH
    {
        return Err(BootstrapError::Topology {
            reason: format!(
                "bootstrap record for region {} does not match the fixed range and epoch",
                route.region_id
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
    if route.peers.len() != stores_by_id.len() {
        return Err(BootstrapError::Topology {
            reason: format!(
                "bootstrap record does not cover the complete store set: region {} has {} peers but scheduler returned {} stores",
                route.region_id,
                route.peers.len(),
                stores_by_id.len()
            ),
        });
    }
    let mut peers = BTreeMap::new();
    let mut member_stores = BTreeSet::new();
    let mut local_peer_id = None;
    for peer in &route.peers {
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
                route.region_id
            ),
        });
    };
    Ok(DiscoveredRegion {
        region_id: route.region_id,
        local_peer_id,
        peers,
    })
}

fn verify_allocated_store(
    store: &StoreRecord,
    stores: &[StoreRecord],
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
    if existing.is_some_and(|current: &StoreRecord| {
        current.client_address != store.client_address || current.peer_address != store.peer_address
    }) {
        return Err(BootstrapError::Identity(IdentityError::IdentityConflict));
    }
    Ok(())
}

fn verify_bound(
    bound: &BoundIdentity,
    stores: &[StoreRecord],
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
        || route.region_id != bound.region_id
        || route.start_key != bound.start_key
        || route.end_key != bound.end_key
        || route.epoch != bound.epoch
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
        || !route.peers.iter().all(|peer| {
            bound
                .peers
                .get(&peer.peer_id)
                .is_some_and(|expected| expected.store_id == peer.store_id)
        })
        || route.peers.len() != bound.peers.len()
    {
        return Err(conflict());
    }
    let mut route_peers = BTreeMap::new();
    let mut member_stores = BTreeSet::new();
    for peer in &route.peers {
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

async fn join_topology(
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
) -> Result<Vec<StoreRecord>, BootstrapError> {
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

/// 启动失败：保留目录、数据库、Raft 状态或调度拓扑的实际来源。
#[derive(Debug, thiserror::Error)]
pub enum BootstrapError {
    #[error("prepare directory {path}")]
    PrepareDirectory {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error("open rocksdb storage")]
    RocksDb(#[source] kubemeta_rocksdb::Error),

    #[error("read persisted raft state")]
    RaftState {
        #[source]
        source: crate::raft::RaftStateError,
    },

    #[error("scheduler {operation} failed")]
    Scheduler {
        operation: ControlPlaneOperation,
        #[source]
        source: SchedulerError,
    },

    #[error(transparent)]
    Identity(#[from] IdentityError),
    #[error("node bootstrap was canceled")]
    Canceled,
    #[error("blocking bootstrap task failed")]
    Blocking(#[source] tokio::task::JoinError),
    #[error("cluster topology: {reason}")]
    Topology { reason: String },
}

async fn persist_identity_async(
    data_dir: PathBuf,
    identity: StoreIdentity,
) -> Result<(), BootstrapError> {
    blocking(move || persist_identity(&data_dir, &identity).map_err(BootstrapError::from)).await
}

pub(super) async fn blocking<T, F>(operation: F) -> Result<T, BootstrapError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, BootstrapError> + Send + 'static,
{
    tokio::task::spawn_blocking(operation)
        .await
        .map_err(|error| BootstrapError::Blocking(join_error(error)))?
}
fn check_cancelled(stop: &mut watch::Receiver<bool>) -> Result<(), BootstrapError> {
    if *stop.borrow_and_update() {
        Err(BootstrapError::Canceled)
    } else {
        Ok(())
    }
}

#[cfg(test)]
#[path = "../tests/unit/bootstrap/test_support.rs"]
pub(crate) mod test_support;

#[cfg(test)]
#[path = "../tests/unit/bootstrap.rs"]
mod tests;
