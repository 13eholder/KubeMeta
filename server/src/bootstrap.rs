mod identity;
pub(crate) mod node;
mod topology;

use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::net::SocketAddrV4;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use fs_err as fs;
pub(crate) use identity::{
    AllocatedIdentity, BoundIdentity, IdentityError, IdentityPeer, StoreIdentity, load_identity,
    persist_identity,
};
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use topology::{
    INITIAL_EPOCH, REGION_END, REGION_START, bootstrap_topology, discover_route, join_topology,
    verify_allocated_store, verify_bound,
};

use crate::command::{HeartbeatState, RevisionRequest, Store};
use crate::config::Config;
use crate::context::{RegionMeta, StoreMeta};
use crate::node::NodeStorage;
use crate::peer::PeerStartMode;
use crate::scheduler::{Client, ControlPlaneOperation, Error as SchedulerError, HeartbeatConfig};
use crate::tasks::join_error;

const STORE_ID_COUNT: u32 = 1;
const CONTROL_PLANE_DEADLINE: Duration = Duration::from_secs(10);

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
    let store = Store {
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
pub(super) fn check_cancelled(stop: &mut watch::Receiver<bool>) -> Result<(), BootstrapError> {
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
