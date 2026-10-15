#![allow(dead_code)]

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, RwLock};

use bytes::Bytes;
use tokio::sync::Mutex;

use crate::config::{CanonicalUrl, Config};
use crate::error::{
    CorruptState, FatalError, FatalState, HardStateOperation, MetaStoreError, OperationError,
    RequestError, StartupError,
};
use crate::meta_store::{
    AllocatorRecord, LoadedMetadata, MetaStore, PersistedBootstrapV1, PersistedStoreV1,
};
use crate::model::{
    BootstrapInput, BootstrapRecord, ClusterId, IdKind, IssuedId, MetaId, PeerId,
    PeerProgressRecord, PeerRecord, RegionEpoch, RegionId, RegionRecord, SCHEDULER_MEMBER_ID,
    SchedulerMemberRecord, StoreId, StoreRecord, StoreStats,
};

const BOOTSTRAP_START_KEY: &[u8] = b"/registry/";
const BOOTSTRAP_END_KEY: &[u8] = b"/registry0";
const BOOTSTRAP_EPOCH_VERSION: u64 = 1;
const BOOTSTRAP_EPOCH_CONF_VER: u64 = 1;

pub(crate) struct Metadata {
    cluster_id: ClusterId,
    member: SchedulerMemberRecord,
    store: Arc<MetaStore>,
    commit: Mutex<()>,
    published: RwLock<PublishedMetadata>,
    fatal: Arc<FatalState>,
}

struct PublishedMetadata {
    stores: StoreRegistry,
    bootstrap: Option<BootstrapRecord>,
    regions: RegionView,
    claims: HashMap<MetaId, IdKind>,
}

#[derive(Default)]
struct StoreRegistry {
    by_id: BTreeMap<StoreId, StoreEntry>,
    url_owner: HashMap<CanonicalUrl, StoreId>,
}

struct StoreEntry {
    record: StoreRecord,
    heartbeat: Option<StoreStats>,
}

impl StoreRegistry {
    fn insert(&mut self, record: StoreRecord) -> Result<(), CorruptState> {
        if self.by_id.contains_key(&record.id) {
            return Err(CorruptState::new(format!(
                "store {} is recorded twice",
                record.id.get()
            )));
        }
        for url in [&record.client_url, &record.peer_url] {
            if self.url_owner.insert(url.clone(), record.id).is_some() {
                return Err(CorruptState::new(format!(
                    "store {} url is claimed twice",
                    record.id.get()
                )));
            }
        }
        self.by_id.insert(
            record.id,
            StoreEntry {
                record,
                heartbeat: None,
            },
        );
        Ok(())
    }
}

#[derive(Default)]
struct RegionView {
    by_start: BTreeMap<Bytes, RegionId>,
    by_id: HashMap<RegionId, RegionEntry>,
}

struct RegionEntry {
    record: RegionRecord,
    runtime: Option<RegionRuntime>,
}

struct RegionRuntime {
    leader: PeerRecord,
    leader_term: u64,
    watermark: i64,
    compact_revision: i64,
    leader_last_log_index: Option<u64>,
    progress: Vec<PeerProgressRecord>,
}

impl RegionView {
    fn insert(&mut self, record: RegionRecord) -> Result<(), CorruptState> {
        let id = record.id;
        if self.by_start.insert(record.start_key.clone(), id).is_some()
            || self
                .by_id
                .insert(
                    id,
                    RegionEntry {
                        record,
                        runtime: None,
                    },
                )
                .is_some()
        {
            return Err(CorruptState::new(format!(
                "region {} is recorded twice",
                id.get()
            )));
        }
        Ok(())
    }
}

enum StorePlan {
    Unchanged(StoreRecord),
    Commit(StoreRecord),
}

enum BootstrapPlan {
    Unchanged(BootstrapRecord),
    Commit {
        record: BootstrapRecord,
        persisted: PersistedBootstrapV1,
        peer_id: PeerId,
    },
}

impl Metadata {
    pub(crate) async fn open(
        config: &Config,
        fatal: Arc<FatalState>,
    ) -> Result<(Arc<Self>, AllocatorRecord), StartupError> {
        let (store, loaded) =
            MetaStore::open(config.data_dir().to_path_buf(), config.cluster_id()).await?;
        let cluster_id = loaded.cluster_id;
        let allocator = loaded.allocator;
        let published = restore(loaded)?;
        let member = SchedulerMemberRecord {
            id: SCHEDULER_MEMBER_ID,
            url: config.advertise_url().clone(),
        };
        Ok((
            Arc::new(Self {
                cluster_id,
                member,
                store,
                commit: Mutex::new(()),
                published: RwLock::new(published),
                fatal,
            }),
            allocator,
        ))
    }

    pub(crate) fn cluster_id(&self) -> ClusterId {
        self.cluster_id
    }

    pub(crate) fn member(&self) -> &SchedulerMemberRecord {
        &self.member
    }

    pub(crate) fn ensure_serving(&self) -> Result<(), Arc<FatalError>> {
        self.fatal.ensure_serving()
    }

    pub(crate) fn subscribe_fatal(&self) -> tokio::sync::watch::Receiver<bool> {
        self.fatal.subscribe()
    }

    pub(crate) async fn persist_allocator(
        &self,
        record: AllocatorRecord,
    ) -> Result<(), Arc<FatalError>> {
        let _commit = self.commit.lock().await;
        self.ensure_serving()?;
        self.store
            .commit_allocator(record)
            .await
            .map_err(|source| self.fatal.poison(HardStateOperation::Allocate, source))
    }

    pub(crate) fn is_bootstrapped(&self) -> bool {
        self.published.read().unwrap().bootstrap.is_some()
    }

    pub(crate) async fn bootstrap(
        self: &Arc<Self>,
        input: BootstrapInput,
    ) -> Result<BootstrapRecord, OperationError> {
        let metadata = Arc::clone(self);
        let task = tokio::spawn(async move { metadata.bootstrap_committed(input).await });
        join_commit(task, &self.fatal, HardStateOperation::Bootstrap).await
    }

    pub(crate) async fn put_store(
        self: &Arc<Self>,
        store_id: IssuedId,
        client_url: CanonicalUrl,
        peer_url: CanonicalUrl,
    ) -> Result<StoreRecord, OperationError> {
        let metadata = Arc::clone(self);
        let task = tokio::spawn(async move {
            metadata
                .put_store_committed(store_id, client_url, peer_url)
                .await
        });
        join_commit(task, &self.fatal, HardStateOperation::PutStore).await
    }

    pub(crate) fn get_store(&self, id: StoreId) -> Result<StoreRecord, RequestError> {
        self.published
            .read()
            .unwrap()
            .stores
            .by_id
            .get(&id)
            .map(|entry| entry.record.clone())
            .ok_or(RequestError::StoreNotFound(id))
    }

    pub(crate) fn all_stores(&self) -> Vec<StoreRecord> {
        self.published
            .read()
            .unwrap()
            .stores
            .by_id
            .values()
            .map(|entry| entry.record.clone())
            .collect()
    }

    async fn bootstrap_committed(
        &self,
        input: BootstrapInput,
    ) -> Result<BootstrapRecord, OperationError> {
        let _commit = self.commit.lock().await;
        self.ensure_serving().map_err(OperationError::Fatal)?;
        let plan = self
            .plan_bootstrap(&input)
            .map_err(OperationError::Request)?;
        let (record, persisted, peer_id) = match plan {
            BootstrapPlan::Unchanged(record) => return Ok(record),
            BootstrapPlan::Commit {
                record,
                persisted,
                peer_id,
            } => (record, persisted, peer_id),
        };
        if let Err(source) = self.store.commit_bootstrap(persisted).await {
            return Err(OperationError::Fatal(
                self.fatal.poison(HardStateOperation::Bootstrap, source),
            ));
        }
        self.publish_bootstrap(&record, peer_id);
        Ok(record)
    }

    async fn put_store_committed(
        &self,
        store_id: IssuedId,
        client_url: CanonicalUrl,
        peer_url: CanonicalUrl,
    ) -> Result<StoreRecord, OperationError> {
        let _commit = self.commit.lock().await;
        self.ensure_serving().map_err(OperationError::Fatal)?;
        let plan = self
            .plan_store(store_id, client_url, peer_url)
            .map_err(OperationError::Request)?;
        let record = match plan {
            StorePlan::Unchanged(record) => return Ok(record),
            StorePlan::Commit(record) => record,
        };
        let persisted = PersistedStoreV1 {
            store_id: record.id.get(),
            client_url: record.client_url.as_str().to_owned(),
            peer_url: record.peer_url.as_str().to_owned(),
        };
        if let Err(source) = self.store.commit_store(persisted).await {
            return Err(OperationError::Fatal(
                self.fatal.poison(HardStateOperation::PutStore, source),
            ));
        }
        self.publish_store(&record);
        Ok(record)
    }

    fn plan_store(
        &self,
        store_id: IssuedId,
        client_url: CanonicalUrl,
        peer_url: CanonicalUrl,
    ) -> Result<StorePlan, RequestError> {
        if client_url == peer_url {
            return Err(RequestError::InvalidArgument {
                field: "client_url",
                reason: "store urls must differ".to_string(),
            });
        }
        let record = StoreRecord {
            id: StoreId::from(store_id.meta_id()),
            client_url,
            peer_url,
        };
        let published = self.published.read().unwrap();
        match published.claims.get(&store_id.meta_id()).copied() {
            None => {
                check_url_availability(&published.stores, &record, None)?;
                Ok(StorePlan::Commit(record))
            }
            Some(IdKind::Store) => {
                let entry =
                    published.stores.by_id.get(&record.id).unwrap_or_else(|| {
                        panic!("store claim is published without a store record")
                    });
                if entry.record == record {
                    return Ok(StorePlan::Unchanged(record));
                }
                check_url_availability(&published.stores, &record, Some(record.id))?;
                Ok(StorePlan::Commit(record))
            }
            Some(_) => Err(RequestError::InvalidArgument {
                field: "store_id",
                reason: "id is claimed by another object kind".to_string(),
            }),
        }
    }

    fn plan_bootstrap(&self, input: &BootstrapInput) -> Result<BootstrapPlan, RequestError> {
        let BootstrapInput {
            store_id,
            region,
            region_id,
            peer_id,
        } = input;
        let published = self.published.read().unwrap();
        if !published.stores.by_id.contains_key(store_id) {
            return Err(RequestError::StoreNotFound(*store_id));
        }
        let [peer] = region.peers.as_slice() else {
            return Err(RequestError::InvalidArgument {
                field: "region.peers",
                reason: "bootstrap region must have exactly one peer".to_string(),
            });
        };
        if region.id.meta_id() != region_id.meta_id() {
            return Err(RequestError::InvalidArgument {
                field: "region",
                reason: "region id does not match the allocated region id".to_string(),
            });
        }
        if peer.id.meta_id() != peer_id.meta_id() {
            return Err(RequestError::InvalidArgument {
                field: "region.peers",
                reason: "peer id does not match the allocated peer id".to_string(),
            });
        }
        if peer.store_id != *store_id {
            return Err(RequestError::InvalidArgument {
                field: "region.peers",
                reason: "peer store does not match the bootstrapped store".to_string(),
            });
        }
        if region.start_key.as_ref() != BOOTSTRAP_START_KEY
            || region.end_key.as_ref() != BOOTSTRAP_END_KEY
        {
            return Err(RequestError::InvalidArgument {
                field: "region",
                reason: "bootstrap region must cover the fixed range".to_string(),
            });
        }
        if region.epoch.version != BOOTSTRAP_EPOCH_VERSION
            || region.epoch.conf_ver != BOOTSTRAP_EPOCH_CONF_VER
        {
            return Err(RequestError::InvalidArgument {
                field: "region.epoch",
                reason: "bootstrap region epoch must be (1, 1)".to_string(),
            });
        }
        let ids = [store_id.meta_id(), region_id.meta_id(), peer_id.meta_id()];
        if ids[0] == ids[1] || ids[0] == ids[2] || ids[1] == ids[2] {
            return Err(RequestError::InvalidArgument {
                field: "region_id",
                reason: "store, region and peer ids must differ".to_string(),
            });
        }
        let record = BootstrapRecord {
            store_id: *store_id,
            region: region.clone(),
        };
        if let Some(winner) = &published.bootstrap {
            if *winner == record {
                return Ok(BootstrapPlan::Unchanged(winner.clone()));
            }
            return Err(RequestError::AlreadyBootstrapped(winner.clone()));
        }
        for id in [region_id.meta_id(), peer_id.meta_id()] {
            if published.claims.contains_key(&id) {
                return Err(RequestError::InvalidArgument {
                    field: "region_id",
                    reason: "id is claimed by another object".to_string(),
                });
            }
        }
        let persisted = PersistedBootstrapV1 {
            store_id: store_id.get(),
            region_id: region.id.get(),
            start_key: region.start_key.to_vec(),
            end_key: region.end_key.to_vec(),
            version: region.epoch.version,
            conf_ver: region.epoch.conf_ver,
            peer_id: peer.id.get(),
        };
        Ok(BootstrapPlan::Commit {
            record,
            persisted,
            peer_id: peer.id,
        })
    }

    fn publish_store(&self, record: &StoreRecord) {
        let mut published = self.published.write().unwrap();
        let PublishedMetadata { stores, claims, .. } = &mut *published;
        let previous = stores
            .by_id
            .get_mut(&record.id)
            .map(|entry| std::mem::replace(&mut entry.record, record.clone()));
        match previous {
            Some(previous) => {
                stores.url_owner.remove(&previous.client_url);
                stores.url_owner.remove(&previous.peer_url);
            }
            None => {
                claims.insert(record.id.meta_id(), IdKind::Store);
                stores.by_id.insert(
                    record.id,
                    StoreEntry {
                        record: record.clone(),
                        heartbeat: None,
                    },
                );
            }
        }
        stores
            .url_owner
            .insert(record.client_url.clone(), record.id);
        stores.url_owner.insert(record.peer_url.clone(), record.id);
    }

    fn publish_bootstrap(&self, record: &BootstrapRecord, peer_id: PeerId) {
        let mut published = self.published.write().unwrap();
        let PublishedMetadata {
            bootstrap,
            regions,
            claims,
            ..
        } = &mut *published;
        regions
            .insert(record.region.clone())
            .expect("bootstrap region is not recorded with its claims");
        claims.insert(record.region.id.meta_id(), IdKind::Region);
        claims.insert(peer_id.meta_id(), IdKind::Peer);
        *bootstrap = Some(record.clone());
    }
}

async fn join_commit<T>(
    task: tokio::task::JoinHandle<Result<T, OperationError>>,
    fatal: &FatalState,
    operation: HardStateOperation,
) -> Result<T, OperationError> {
    match task.await {
        Ok(result) => result,
        Err(source) => Err(OperationError::Fatal(
            fatal.poison(operation, MetaStoreError::Join(source)),
        )),
    }
}

fn check_url_availability(
    stores: &StoreRegistry,
    record: &StoreRecord,
    owner: Option<StoreId>,
) -> Result<(), RequestError> {
    for url in [&record.client_url, &record.peer_url] {
        if let Some(found) = stores.url_owner.get(url)
            && Some(*found) != owner
        {
            return Err(RequestError::AddressOccupied {
                url: url.clone(),
                owner: *found,
            });
        }
    }
    Ok(())
}

fn restore(loaded: LoadedMetadata) -> Result<PublishedMetadata, CorruptState> {
    let mut stores = StoreRegistry::default();
    let mut claims = HashMap::with_capacity(loaded.stores.len() + 2);
    for store in loaded.stores {
        let meta_id = checked_meta_id(store.store_id, "store")?;
        let record = StoreRecord {
            id: StoreId::from(meta_id),
            client_url: canonical_url(&store.client_url, store.store_id, "client_url")?,
            peer_url: canonical_url(&store.peer_url, store.store_id, "peer_url")?,
        };
        claim(&mut claims, meta_id, IdKind::Store)?;
        stores.insert(record)?;
    }
    let mut regions = RegionView::default();
    let bootstrap = match loaded.bootstrap {
        None => None,
        Some(record) => {
            let region_meta_id = checked_meta_id(record.region_id, "region")?;
            let peer_meta_id = checked_meta_id(record.peer_id, "peer")?;
            let store_id = StoreId::from(checked_meta_id(record.store_id, "store")?);
            claim(&mut claims, region_meta_id, IdKind::Region)?;
            claim(&mut claims, peer_meta_id, IdKind::Peer)?;
            let region = RegionRecord {
                id: RegionId::from(region_meta_id),
                start_key: Bytes::from(record.start_key),
                end_key: Bytes::from(record.end_key),
                epoch: RegionEpoch {
                    version: record.version,
                    conf_ver: record.conf_ver,
                },
                peers: vec![PeerRecord {
                    id: PeerId::from(peer_meta_id),
                    store_id,
                }],
            };
            regions.insert(region.clone())?;
            Some(BootstrapRecord { store_id, region })
        }
    };
    Ok(PublishedMetadata {
        stores,
        bootstrap,
        regions,
        claims,
    })
}

fn checked_meta_id(value: u64, kind: &str) -> Result<MetaId, CorruptState> {
    MetaId::try_from(value)
        .map_err(|_| CorruptState::new(format!("{kind} id {value} is not a valid metadata id")))
}

fn canonical_url(raw: &str, store_id: u64, role: &str) -> Result<CanonicalUrl, CorruptState> {
    CanonicalUrl::parse(raw)
        .map_err(|_| CorruptState::new(format!("store {store_id} {role} is not a valid url")))
}

fn claim(
    claims: &mut HashMap<MetaId, IdKind>,
    id: MetaId,
    kind: IdKind,
) -> Result<(), CorruptState> {
    if claims.insert(id, kind).is_some() {
        return Err(CorruptState::new(format!(
            "metadata id {} is claimed twice",
            id.get()
        )));
    }
    Ok(())
}

#[cfg(test)]
#[path = "../tests/unit/metadata.rs"]
mod tests;
