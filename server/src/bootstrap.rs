pub(crate) mod node;
mod topology;

use std::net::SocketAddrV4;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use topology::{REGION_START, bootstrap_topology, discover_route, join_topology};

use crate::command::{PeerAddressRequest, RevisionRequest, Store};
use crate::config::Config;
use crate::context::{NodeContext, StoreMeta};
use crate::node::NodeStorage;
use crate::scheduler::{
    Client, ControlPlaneOperation, Error as SchedulerError, HeartbeatConfig, HeartbeatState,
};
use crate::tasks::join_error;

const STORE_ID_COUNT: u32 = 1;
const CONTROL_PLANE_DEADLINE: Duration = Duration::from_secs(10);

pub(crate) struct AssembledNode {
    pub(crate) node: Arc<NodeStorage>,
    pub(crate) client: Client,
    pub(crate) store: Store,
    pub(crate) heartbeat_rx: watch::Receiver<Arc<HeartbeatState>>,
    pub(crate) revision_tx: mpsc::Sender<RevisionRequest>,
    pub(crate) revision_rx: mpsc::Receiver<RevisionRequest>,
    pub(crate) address_tx: mpsc::Sender<PeerAddressRequest>,
    pub(crate) address_rx: mpsc::Receiver<PeerAddressRequest>,
    pub(crate) heartbeats: HeartbeatConfig,
    pub(crate) observation_interval: Duration,
}

pub(crate) async fn assemble(
    config: Config,
    client_local_addr: SocketAddrV4,
    peer_local_addr: SocketAddrV4,
    mut stop: watch::Receiver<bool>,
) -> Result<AssembledNode, BootstrapError> {
    check_cancelled(&mut stop)?;
    let (storage, snapshots, persisted) = node::prepare(&config).await?;
    check_cancelled(&mut stop)?;
    let deadline = Instant::now() + CONTROL_PLANE_DEADLINE;
    let mut client = Client::connect(config.scheduler.endpoint, deadline)
        .await
        .map_err(|source| BootstrapError::Scheduler {
            operation: ControlPlaneOperation::Discover,
            source,
        })?;
    check_cancelled(&mut stop)?;
    let mut store_meta = match persisted {
        Some(meta) => {
            if meta.cluster_id != client.cluster_id() {
                return Err(BootstrapError::Topology {
                    reason: String::from("persisted cluster identity differs from the scheduler"),
                });
            }
            meta
        }
        None => {
            let store_id = client
                .alloc_id(STORE_ID_COUNT, deadline)
                .await
                .map_err(|source| BootstrapError::Scheduler {
                    operation: ControlPlaneOperation::AllocId,
                    source,
                })?
                .first_id;
            check_cancelled(&mut stop)?;
            let cluster_id = client.cluster_id();
            let shared = storage.clone();
            blocking(move || {
                shared
                    .persist_identity(cluster_id, store_id)
                    .map_err(BootstrapError::Metadata)
            })
            .await?;
            check_cancelled(&mut stop)?;
            StoreMeta::new(cluster_id, store_id)
        }
    };
    let store = Store {
        store_id: store_meta.store_id,
        client_address: client_local_addr.to_string(),
        peer_address: peer_local_addr.to_string(),
    };
    client
        .put_store(&store, deadline)
        .await
        .map_err(|source| BootstrapError::Scheduler {
            operation: ControlPlaneOperation::PutStore,
            source,
        })?;
    check_cancelled(&mut stop)?;
    if store_meta.regions().is_empty() {
        let region = if config.cluster.bootstrap {
            match client
                .get_region(Bytes::from_static(REGION_START), deadline)
                .await
            {
                Ok(route) => discover_route(store.store_id, route, config.cluster.replicas)?,
                Err(error) if error.is_region_not_found() => {
                    bootstrap_topology(
                        &mut client,
                        store.store_id,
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
        } else {
            join_topology(
                &mut client,
                store.store_id,
                config.cluster.replicas,
                deadline,
                &mut stop,
            )
            .await?
        };
        check_cancelled(&mut stop)?;
        store_meta.add_region(region);
        let shared = storage.clone();
        store_meta = blocking(move || {
            shared
                .persist_regions(store_meta.regions())
                .map_err(BootstrapError::Metadata)?;
            Ok(store_meta)
        })
        .await?;
        check_cancelled(&mut stop)?;
    }
    let store_interval = Duration::from_millis(config.scheduler.store_heartbeat_interval_ms);
    let region_interval = Duration::from_millis(config.scheduler.region_heartbeat_interval_ms);
    let heartbeats = HeartbeatConfig::new(store_interval, region_interval);
    let observation_interval = Duration::from_secs(1)
        .min(store_interval)
        .min(region_interval);
    let capacity = store_meta
        .regions()
        .len()
        .checked_mul(config.node.admission_permits.get())
        .expect("request channel capacity overflowed");
    let (revision_tx, revision_rx) = mpsc::channel(capacity);
    let (address_tx, address_rx) = mpsc::channel(capacity);
    let (heartbeat_tx, heartbeat_rx) = watch::channel(Arc::new(HeartbeatState::Pending));
    let ctx = Arc::new(NodeContext { config, store_meta });
    let node = Arc::new(NodeStorage::new(ctx, storage, snapshots, heartbeat_tx));
    Ok(AssembledNode {
        node,
        client,
        store,
        heartbeat_rx,
        revision_tx,
        revision_rx,
        address_tx,
        address_rx,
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
    #[error("persisted store metadata")]
    Metadata(#[source] crate::raft::LogStoreError),
    #[error("open snapshot inventory")]
    Snapshots(#[source] crate::raft::SnapshotStoreError),
    #[error("scheduler {operation} failed")]
    Scheduler {
        operation: ControlPlaneOperation,
        #[source]
        source: SchedulerError,
    },
    #[error("node bootstrap was canceled")]
    Canceled,
    #[error("blocking bootstrap task failed")]
    Blocking(#[source] tokio::task::JoinError),
    #[error("cluster topology: {reason}")]
    Topology { reason: String },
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
