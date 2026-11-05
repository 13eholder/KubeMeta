mod topology;

use std::net::SocketAddrV4;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::{mpsc, watch};
use topology::{REGION_START, bootstrap_topology, discover_route, join_topology};

use crate::command::Store;
use crate::config::Config;
use crate::context::{NodeContext, SchedulerHandle, StoreMeta};
use crate::node::NodeStorage;
use crate::scheduler::{Client, HeartbeatState, SchedulerError};
use crate::tasks::join_error;

const STORE_ID_COUNT: u32 = 1;

pub(crate) struct AssembledNode {
    pub(crate) node: Arc<NodeStorage>,
    pub(crate) observation_interval: Duration,
}

pub(crate) async fn assemble(
    config: Config,
    client_local_addr: SocketAddrV4,
    peer_local_addr: SocketAddrV4,
) -> Result<AssembledNode, BootstrapError> {
    for directory in [&config.storage.data_dir, &config.storage.snap_dir] {
        fs_err::create_dir_all(directory).map_err(BootstrapError::PrepareDirectory)?;
    }
    let data_dir = config.storage.data_dir.clone();
    let snap_dir = config.storage.snap_dir.clone();
    let (storage, snapshots, persisted) = blocking(move || {
        crate::raft::open_storage(&data_dir, &snap_dir).map_err(BootstrapError::Storage)
    })
    .await?;
    let mut client = Client::connect(config.scheduler.endpoint)
        .await
        .map_err(|source| BootstrapError::Scheduler { source })?;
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
                .alloc_id(STORE_ID_COUNT)
                .await
                .map_err(|source| BootstrapError::Scheduler { source })?
                .first_id;
            let cluster_id = client.cluster_id();
            let shared = storage.clone();
            blocking(move || {
                shared
                    .persist_identity(cluster_id, store_id)
                    .map_err(BootstrapError::Metadata)
            })
            .await?;
            StoreMeta::new(cluster_id, store_id)
        }
    };
    let store = Store {
        store_id: store_meta.store_id,
        client_address: client_local_addr.to_string(),
        peer_address: peer_local_addr.to_string(),
    };
    client
        .put_store(&store)
        .await
        .map_err(|source| BootstrapError::Scheduler { source })?;
    if store_meta.regions().is_empty() {
        let region = if config.cluster.bootstrap {
            match client.get_region(Bytes::from_static(REGION_START)).await {
                Ok(route) => discover_route(store.store_id, route, config.cluster.replicas)?,
                Err(error) if error.is_region_not_found() => {
                    bootstrap_topology(&mut client, store.store_id, config.cluster.replicas).await?
                }
                Err(source) => {
                    return Err(BootstrapError::Scheduler { source });
                }
            }
        } else {
            join_topology(&mut client, store.store_id, config.cluster.replicas).await?
        };
        store_meta.add_region(region);
        let shared = storage.clone();
        store_meta = blocking(move || {
            shared
                .persist_regions(store_meta.regions())
                .map_err(BootstrapError::Metadata)?;
            Ok(store_meta)
        })
        .await?;
    }
    let observation_interval = Duration::from_secs(1);
    let capacity = store_meta
        .regions()
        .len()
        .checked_mul(config.node.admission_permits.get())
        .expect("request channel capacity overflowed");
    let (revision_tx, revision_rx) = mpsc::channel(capacity);
    let (address_tx, address_rx) = mpsc::channel(capacity);
    let (heartbeat_tx, _) = watch::channel(Arc::new(HeartbeatState::Pending));
    let ctx = Arc::new(NodeContext {
        config,
        store_meta,
        scheduler: SchedulerHandle {
            revisions: revision_tx,
            addresses: address_tx,
        },
    });
    let node = Arc::new(NodeStorage::new(
        ctx,
        storage,
        snapshots,
        heartbeat_tx,
        client,
        store,
        crate::node::SchedulerPorts {
            revisions: revision_rx,
            addresses: address_rx,
        },
    ));
    Ok(AssembledNode {
        node,
        observation_interval,
    })
}

/// 启动失败：保留目录、数据库、Raft 状态或调度拓扑的实际来源。
#[derive(Debug, thiserror::Error)]
pub enum BootstrapError {
    #[error("prepare directory")]
    PrepareDirectory(#[source] std::io::Error),
    #[error("open node storage")]
    Storage(#[source] crate::raft::StorageOpenError),
    #[error("persisted store metadata")]
    Metadata(#[source] crate::raft::LogStoreError),
    #[error("scheduler request failed")]
    Scheduler {
        #[source]
        source: SchedulerError,
    },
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

#[cfg(test)]
#[path = "../tests/unit/bootstrap/test_support.rs"]
pub(crate) mod test_support;

#[cfg(test)]
#[path = "../tests/unit/bootstrap.rs"]
mod tests;
