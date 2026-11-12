use std::collections::BTreeMap;
use std::net::SocketAddrV4;
use std::sync::Arc;

use anyhow::{Context, Result};
use bytes::Bytes;
use kubemeta_rocksdb::{Direction, IteratorMode, ReadOptions, WriteBatch};
use tokio::sync::{mpsc, watch};

use crate::codec::{decode_value, encode_value};
use crate::command::{Interval, Peer, Region, RegionEpoch, Store};
use crate::config::Config;
use crate::context::{NodeContext, SchedulerHandle, StoreMeta};
use crate::node::NodeStorage;
use crate::raft::SnapshotManager;
use crate::raft::join_error;
use crate::scheduler::{
    AddressWorker, BootstrapInput, Client, HeartbeatState, REGION_HEARTBEAT_BUFFER,
    RegionHeartbeatScheduler, RegionHeartbeatWorker, StoreHeartbeatWorker, TsoWorker,
};
use crate::storage::{META_CF, META_REGION_KEY, META_STORE_KEY, SharedStorage, meta_region_key};

const REGION_START: &[u8] = b"/registry/";
const REGION_END: &[u8] = b"/registry0";
const INITIAL_EPOCH: RegionEpoch = RegionEpoch {
    version: 1,
    conf_ver: 1,
};

pub(crate) struct AssembledNode {
    pub(crate) node: Arc<NodeStorage>,
    pub(crate) workers: SchedulerWorkers,
}

pub(crate) struct SchedulerWorkers {
    pub(crate) tso: TsoWorker,
    pub(crate) address: AddressWorker,
    pub(crate) store: StoreHeartbeatWorker,
    pub(crate) region: RegionHeartbeatWorker,
    pub(crate) producer: RegionHeartbeatScheduler,
}

pub(crate) async fn bootstrap(
    config: Config,
    client_local_addr: SocketAddrV4,
    peer_local_addr: SocketAddrV4,
    stop: watch::Receiver<bool>,
) -> Result<AssembledNode> {
    fs_err::create_dir_all(&config.storage.data_dir).context("create data directory")?;
    fs_err::create_dir_all(&config.storage.snap_dir).context("create snapshot directory")?;

    let storage = SharedStorage::open(&config.storage.data_dir).context("open shared storage")?;
    let persisted = load_meta(&storage).context("load store metadata")?;
    let snapshots = SnapshotManager::open(
        config.storage.snap_dir.clone(),
        persisted.as_ref().map(StoreMeta::regions),
    )
    .context("restore snapshots")?;

    let mut client = Client::connect(config.scheduler.endpoint)
        .await
        .context("connect scheduler")?;
    let bootstrapped = client
        .is_bootstrapped()
        .await
        .context("query scheduler bootstrap state")?;
    let has_identity = persisted.is_some();

    let mut store_meta = match persisted {
        Some(meta) => {
            if meta.cluster_id != client.cluster_id() {
                anyhow::bail!("persisted cluster identity differs from the scheduler");
            }
            if !bootstrapped && !meta.regions().is_empty() {
                anyhow::bail!("persisted regions require a bootstrapped scheduler");
            }
            meta
        }
        None => {
            let store_id = client
                .alloc_id(1)
                .await
                .context("allocate store id")?
                .first_id;
            let cluster_id = client.cluster_id();
            persist_identity(&storage, cluster_id, store_id).context("persist store identity")?;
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
        .context("register store with scheduler")?;

    if store_meta.regions().is_empty() {
        let region = if !bootstrapped {
            Some(bootstrap_region(&mut client, store_meta.store_id).await?)
        } else if has_identity {
            Some(
                client
                    .get_region(Bytes::from_static(REGION_START))
                    .await
                    .context("fetch bootstrapped region")?
                    .region,
            )
        } else {
            None
        };
        if let Some(region) = region.filter(|region| {
            region
                .peers
                .iter()
                .any(|peer| peer.store_id == store_meta.store_id)
        }) {
            store_meta.add_region(region);
            let shared = storage.clone();
            store_meta = blocking(move || {
                persist_regions(&shared, store_meta.regions())
                    .context("persist region metadata")?;
                Ok(store_meta)
            })
            .await?;
        }
    }
    let capacity = store_meta
        .regions()
        .len()
        .max(1)
        .checked_mul(config.node.admission_permits.get())
        .expect("request channel capacity overflowed");

    let (revision_tx, revision_rx) = mpsc::channel(capacity);
    let (address_tx, address_rx) = mpsc::channel(capacity);
    let (heartbeat_tx, _) = watch::channel(Arc::new(HeartbeatState::Pending));
    let (region_tasks_tx, region_tasks_rx) = mpsc::channel(REGION_HEARTBEAT_BUFFER);
    let (region_retry_tx, region_retry_rx) = mpsc::channel(REGION_HEARTBEAT_BUFFER);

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
        heartbeat_tx.clone(),
    ));

    let workers = SchedulerWorkers {
        tso: TsoWorker::new(client.clone(), revision_rx, stop.clone()),
        address: AddressWorker::new(client.clone(), address_rx, stop.clone()),
        store: StoreHeartbeatWorker::new(
            client.clone(),
            store,
            heartbeat_tx.subscribe(),
            stop.clone(),
        ),
        region: RegionHeartbeatWorker::new(
            client.clone(),
            region_tasks_rx,
            region_retry_tx,
            stop.clone(),
        ),
        producer: RegionHeartbeatScheduler::new(
            heartbeat_tx.subscribe(),
            region_tasks_tx,
            region_retry_rx,
            stop,
        ),
    };
    Ok(AssembledNode { node, workers })
}

async fn bootstrap_region(client: &mut Client, store_id: u64) -> Result<Region> {
    let ids = client.alloc_id(2).await.context("allocate region ids")?;
    let input = BootstrapInput {
        store_id,
        region: Region {
            region_id: ids.first_id,
            range: Interval {
                start_key: Bytes::from_static(REGION_START),
                end_key: Bytes::from_static(REGION_END),
            },
            epoch: INITIAL_EPOCH,
            peers: vec![Peer {
                peer_id: ids.first_id + 1,
                store_id,
            }],
        },
    };
    match client.bootstrap(&input).await {
        Ok(()) => Ok(input.region),
        Err(error) if error.is_already_bootstrapped() => {
            let region_id = error
                .already_bootstrapped_region_id()
                .expect("typed bootstrap rejection carries its region");
            Ok(client
                .get_region_by_id(region_id)
                .await
                .context("fetch bootstrapped region")?
                .region)
        }
        Err(source) => Err(anyhow::Error::new(source).context("bootstrap region")),
    }
}

pub(crate) fn load_meta(storage: &SharedStorage) -> Result<Option<StoreMeta>> {
    let db = storage.db();
    let identity = db.get_pinned_cf(db.column_family(META_CF), &META_STORE_KEY)?;
    let Some(bytes) = identity else {
        return Ok(None);
    };
    let (cluster_id, store_id) = decode_value(bytes.as_ref())?;
    let mut meta = StoreMeta::new(cluster_id, store_id);
    for item in db.iterator_cf(
        db.column_family(META_CF),
        ReadOptions::default(),
        IteratorMode::From(&META_REGION_KEY, Direction::Forward),
    ) {
        let (key, value) = item?;
        if !key.starts_with(&META_REGION_KEY) {
            break;
        }
        meta.add_region(decode_value(&value)?);
    }
    Ok(Some(meta))
}

pub(crate) fn persist_identity(
    storage: &SharedStorage,
    cluster_id: u64,
    store_id: u64,
) -> Result<()> {
    let db = storage.db();
    let mut batch = WriteBatch::default();
    batch.put_cf(
        db.column_family(META_CF),
        META_STORE_KEY,
        encode_value(&(cluster_id, store_id))?,
    );
    db.write_sync(batch)?;
    Ok(())
}

pub(crate) fn persist_regions(
    storage: &SharedStorage,
    regions: &BTreeMap<u64, Region>,
) -> Result<()> {
    let db = storage.db();
    let mut batch = WriteBatch::default();
    for (&region_id, region) in regions {
        batch.put_cf(
            db.column_family(META_CF),
            meta_region_key(region_id),
            encode_value(region)?,
        );
    }
    db.write_sync(batch)?;
    Ok(())
}

async fn blocking<T, F>(operation: F) -> Result<T>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T> + Send + 'static,
{
    tokio::task::spawn_blocking(operation)
        .await
        .map_err(join_error)?
}

#[cfg(test)]
#[path = "../tests/unit/bootstrap/test_support.rs"]
pub(crate) mod test_support;

#[cfg(test)]
#[path = "../tests/unit/bootstrap.rs"]
mod tests;
