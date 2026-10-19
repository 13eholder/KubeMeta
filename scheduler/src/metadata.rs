#![allow(dead_code)]

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Bound;
use std::sync::{Arc, RwLock};

use bytes::Bytes;
use tokio::sync::Mutex;

use crate::config::{CanonicalAddress, Config};
use crate::error::{
    CorruptState, FatalError, FatalState, HardStateOperation, MetaStoreError, OperationError,
    RequestError, StartupError,
};
use crate::meta_store::{
    AllocatorRecord, LoadedMetadata, MetaStore, PersistedBootstrapV2, PersistedPeerV1,
    PersistedStoreV1, TsoRecord,
};
use crate::model::{
    BootstrapInput, BootstrapRecord, ClusterId, HeartbeatOutcome, IdKind, IssuedId, MetaId, PeerId,
    PeerProgressRecord, PeerRecord, RegionEpoch, RegionHeartbeat, RegionId, RegionRecord,
    RegionRoute, SCHEDULER_MEMBER_ID, ScanQuery, ScanResult, SchedulerMemberRecord, StoreId,
    StoreRecord, StoreStats,
};

const BOOTSTRAP_START_KEY: &[u8] = b"/registry/";
const BOOTSTRAP_END_KEY: &[u8] = b"/registry0";
const BOOTSTRAP_EPOCH_VERSION: u64 = 1;
const BOOTSTRAP_EPOCH_CONF_VER: u64 = 1;
const MAX_SCAN_LIMIT: u32 = 10_000;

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
    address_owner: HashMap<CanonicalAddress, StoreId>,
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
        for address in [&record.client_address, &record.peer_address] {
            if self.address_owner.insert(*address, record.id).is_some() {
                return Err(CorruptState::new(format!(
                    "store {} address is claimed twice",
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

    fn entry(&self, id: &RegionId) -> &RegionEntry {
        match self.by_id.get(id) {
            Some(entry) => entry,
            None => panic!("region index is published without a region record"),
        }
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
        persisted: PersistedBootstrapV2,
        peer_ids: Vec<PeerId>,
    },
}

impl Metadata {
    pub(crate) async fn open(
        config: &Config,
        fatal: Arc<FatalState>,
    ) -> Result<(Arc<Self>, AllocatorRecord, TsoRecord), StartupError> {
        let (store, loaded) =
            MetaStore::open(config.data_dir().to_path_buf(), config.cluster_id()).await?;
        let cluster_id = loaded.cluster_id;
        let allocator = loaded.allocator;
        let tso = loaded.tso;
        let published = restore(loaded)?;
        let member = SchedulerMemberRecord {
            id: SCHEDULER_MEMBER_ID,
            address: *config.advertise_address(),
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
            tso,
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

    pub(crate) async fn persist_tso(&self, record: TsoRecord) -> Result<(), Arc<FatalError>> {
        let _commit = self.commit.lock().await;
        self.ensure_serving()?;
        self.store
            .commit_tso(record)
            .await
            .map_err(|source| self.fatal.poison(HardStateOperation::Tso, source))
    }

    pub(crate) fn report_tso_task_failure(
        &self,
        source: tokio::task::JoinError,
    ) -> Arc<FatalError> {
        self.fatal
            .poison(HardStateOperation::Tso, MetaStoreError::Join(source))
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
        client_address: CanonicalAddress,
        peer_address: CanonicalAddress,
    ) -> Result<StoreRecord, OperationError> {
        let metadata = Arc::clone(self);
        let task = tokio::spawn(async move {
            metadata
                .put_store_committed(store_id, client_address, peer_address)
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

    pub(crate) fn store_heartbeat(
        &self,
        id: StoreId,
        stats: StoreStats,
    ) -> Result<(), RequestError> {
        let mut published = self.published.write().unwrap();
        let Some(entry) = published.stores.by_id.get_mut(&id) else {
            return Err(RequestError::StoreNotFound(id));
        };
        if stats.available_bytes > stats.capacity_bytes {
            return Err(RequestError::InvalidArgument {
                field: "available_bytes",
                reason: "available bytes must not exceed capacity bytes".to_string(),
            });
        }
        entry.heartbeat = Some(stats);
        Ok(())
    }

    pub(crate) fn region_heartbeat(
        &self,
        heartbeat: RegionHeartbeat,
    ) -> Result<HeartbeatOutcome, RequestError> {
        let mut published = self.published.write().unwrap();
        let leader_store = heartbeat.leader.store_id;
        let registered = published.stores.by_id.contains_key(&leader_store);
        let Some(entry) = published.regions.by_id.get_mut(&heartbeat.region.id) else {
            return Err(RequestError::RegionNotFound(Some(heartbeat.region.id)));
        };
        let record = &entry.record;
        let requested = heartbeat.region.epoch;
        if heartbeat.region.start_key != record.start_key
            || heartbeat.region.end_key != record.end_key
            || !same_peers(&heartbeat.region.peers, &record.peers)
        {
            return Err(RequestError::InvalidArgument {
                field: "region",
                reason: "heartbeat region does not match the static region record".to_string(),
            });
        }
        if !record.peers.contains(&heartbeat.leader) {
            return Err(RequestError::InvalidArgument {
                field: "region.leader",
                reason: "leader must be one of the region peers".to_string(),
            });
        }
        if !registered {
            return Err(RequestError::InvalidArgument {
                field: "region.leader",
                reason: "leader store is not registered".to_string(),
            });
        }
        if heartbeat.leader_term == 0 {
            return Err(RequestError::InvalidArgument {
                field: "leader_term",
                reason: "leader term must be positive".to_string(),
            });
        }
        if heartbeat.watermark < 0 {
            return Err(RequestError::InvalidArgument {
                field: "watermark",
                reason: "watermark must not be negative".to_string(),
            });
        }
        if heartbeat.compact_revision < 0 {
            return Err(RequestError::InvalidArgument {
                field: "compact_revision",
                reason: "compact revision must not be negative".to_string(),
            });
        }
        let peers: HashSet<PeerId> = record.peers.iter().map(|peer| peer.id).collect();
        let mut progressed = HashSet::with_capacity(heartbeat.progress.len());
        for progress in &heartbeat.progress {
            if !peers.contains(&progress.peer_id) {
                return Err(RequestError::InvalidArgument {
                    field: "progress",
                    reason: "progress references an unknown peer".to_string(),
                });
            }
            if !progressed.insert(progress.peer_id) {
                return Err(RequestError::InvalidArgument {
                    field: "progress",
                    reason: "progress peers must be unique".to_string(),
                });
            }
        }
        let current = record.epoch;
        if requested.version > current.version || requested.conf_ver > current.conf_ver {
            return Err(RequestError::EpochMismatch { requested, current });
        }
        if requested.version < current.version || requested.conf_ver < current.conf_ver {
            return Ok(HeartbeatOutcome::StaleDropped);
        }
        if let Some(runtime) = &entry.runtime
            && heartbeat.leader_term < runtime.leader_term
        {
            return Ok(HeartbeatOutcome::StaleDropped);
        }
        entry.runtime = Some(RegionRuntime {
            leader: heartbeat.leader,
            leader_term: heartbeat.leader_term,
            watermark: heartbeat.watermark,
            compact_revision: heartbeat.compact_revision,
            leader_last_log_index: heartbeat.leader_last_log_index,
            progress: heartbeat.progress,
        });
        Ok(HeartbeatOutcome::Applied)
    }

    pub(crate) fn get_region(&self, key: &[u8]) -> Result<RegionRoute, RequestError> {
        if key.is_empty() {
            return Err(RequestError::InvalidArgument {
                field: "key",
                reason: "region lookup key must not be empty".to_string(),
            });
        }
        let published = self.published.read().unwrap();
        let regions = &published.regions;
        let bounds = (Bound::Unbounded, Bound::Included(key));
        let mut probe = regions.by_start.range::<[u8], _>(bounds);
        let Some((_, id)) = probe.next_back() else {
            return Err(RequestError::RegionNotFound(None));
        };
        let entry = regions.entry(id);
        if entry.record.end_key.as_ref() <= key {
            return Err(RequestError::RegionNotFound(None));
        }
        Ok(route(entry))
    }

    pub(crate) fn get_region_by_id(&self, id: RegionId) -> Result<RegionRoute, RequestError> {
        let published = self.published.read().unwrap();
        let Some(entry) = published.regions.by_id.get(&id) else {
            return Err(RequestError::RegionNotFound(Some(id)));
        };
        Ok(route(entry))
    }

    pub(crate) fn scan_regions(&self, query: ScanQuery) -> Result<ScanResult, RequestError> {
        if query.limit.get() > MAX_SCAN_LIMIT {
            return Err(RequestError::InvalidArgument {
                field: "limit",
                reason: "scan limit must not exceed 10000".to_string(),
            });
        }
        if let (Some(start), Some(end)) = (query.start.as_ref(), query.end.as_ref())
            && start >= end
        {
            return Err(RequestError::InvalidArgument {
                field: "end",
                reason: "scan start must be less than scan end".to_string(),
            });
        }
        let published = self.published.read().unwrap();
        let regions = &published.regions;
        let limit = query.limit.get() as usize;
        let mut routes = Vec::new();
        let mut more = false;
        for id in regions.by_start.values() {
            let entry = regions.entry(id);
            if !intersects(&entry.record, &query) {
                continue;
            }
            if routes.len() == limit {
                more = true;
                break;
            }
            routes.push(route(entry));
        }
        Ok(ScanResult { routes, more })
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
        let (record, persisted, peer_ids) = match plan {
            BootstrapPlan::Unchanged(record) => return Ok(record),
            BootstrapPlan::Commit {
                record,
                persisted,
                peer_ids,
            } => (record, persisted, peer_ids),
        };
        if let Err(source) = self.store.commit_bootstrap(persisted).await {
            return Err(OperationError::Fatal(
                self.fatal.poison(HardStateOperation::Bootstrap, source),
            ));
        }
        self.publish_bootstrap(&record, &peer_ids);
        Ok(record)
    }

    async fn put_store_committed(
        &self,
        store_id: IssuedId,
        client_address: CanonicalAddress,
        peer_address: CanonicalAddress,
    ) -> Result<StoreRecord, OperationError> {
        let _commit = self.commit.lock().await;
        self.ensure_serving().map_err(OperationError::Fatal)?;
        let plan = self
            .plan_store(store_id, client_address, peer_address)
            .map_err(OperationError::Request)?;
        let record = match plan {
            StorePlan::Unchanged(record) => return Ok(record),
            StorePlan::Commit(record) => record,
        };
        let persisted = PersistedStoreV1 {
            store_id: record.id.get(),
            client_address: record.client_address.to_string(),
            peer_address: record.peer_address.to_string(),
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
        client_address: CanonicalAddress,
        peer_address: CanonicalAddress,
    ) -> Result<StorePlan, RequestError> {
        if client_address == peer_address {
            return Err(RequestError::InvalidArgument {
                field: "client_address",
                reason: "store addresses must differ".to_string(),
            });
        }
        let record = StoreRecord {
            id: StoreId::from(store_id.meta_id()),
            client_address,
            peer_address,
        };
        let published = self.published.read().unwrap();
        match published.claims.get(&store_id.meta_id()).copied() {
            None => {
                check_address_availability(&published.stores, &record, None)?;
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
                check_address_availability(&published.stores, &record, Some(record.id))?;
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
            peer_ids,
        } = input;
        let published = self.published.read().unwrap();
        if !published.stores.by_id.contains_key(store_id) {
            return Err(RequestError::StoreNotFound(*store_id));
        }
        if region.peers.is_empty() || peer_ids.is_empty() {
            return Err(RequestError::InvalidArgument {
                field: "region.peers",
                reason: "bootstrap region requires at least one peer".to_string(),
            });
        }
        let mut peers = region.peers.clone();
        peers.sort_by_key(|peer| peer.id);
        for pair in peers.windows(2) {
            if pair[0].id == pair[1].id {
                return Err(RequestError::InvalidArgument {
                    field: "region.peers",
                    reason: "bootstrap peer ids must be unique".to_string(),
                });
            }
        }
        let mut peer_stores = HashSet::with_capacity(peers.len());
        for peer in &peers {
            if !peer_stores.insert(peer.store_id) {
                return Err(RequestError::InvalidArgument {
                    field: "region.peers",
                    reason: "bootstrap peer stores must be unique".to_string(),
                });
            }
        }
        if region.id.meta_id() != region_id.meta_id() {
            return Err(RequestError::InvalidArgument {
                field: "region",
                reason: "region id does not match the allocated region id".to_string(),
            });
        }
        let mut proofs = peer_ids.clone();
        proofs.sort_by_key(|proof| proof.meta_id());
        if proofs.len() != peers.len()
            || peers
                .iter()
                .zip(&proofs)
                .any(|(peer, proof)| peer.id.meta_id() != proof.meta_id())
        {
            return Err(RequestError::InvalidArgument {
                field: "region.peers",
                reason: "peer ids do not match the allocated peer ids".to_string(),
            });
        }
        if !peers.iter().any(|peer| peer.store_id == *store_id) {
            return Err(RequestError::InvalidArgument {
                field: "region.peers",
                reason: "peer stores must include the bootstrapped store".to_string(),
            });
        }
        for peer in &peers {
            if !published.stores.by_id.contains_key(&peer.store_id) {
                return Err(RequestError::StoreNotFound(peer.store_id));
            }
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
        if store_id.meta_id() == region_id.meta_id()
            || peers.iter().any(|peer| {
                peer.id.meta_id() == store_id.meta_id() || peer.id.meta_id() == region_id.meta_id()
            })
        {
            return Err(RequestError::InvalidArgument {
                field: "region_id",
                reason: "store, region and peer ids must differ".to_string(),
            });
        }
        let record = BootstrapRecord {
            store_id: *store_id,
            region: RegionRecord {
                id: region.id,
                start_key: region.start_key.clone(),
                end_key: region.end_key.clone(),
                epoch: region.epoch,
                peers: peers.clone(),
            },
        };
        if let Some(winner) = &published.bootstrap {
            if *winner == record {
                return Ok(BootstrapPlan::Unchanged(winner.clone()));
            }
            return Err(RequestError::AlreadyBootstrapped(winner.clone()));
        }
        for id in
            std::iter::once(region_id.meta_id()).chain(peers.iter().map(|peer| peer.id.meta_id()))
        {
            if published.claims.contains_key(&id) {
                return Err(RequestError::InvalidArgument {
                    field: "region_id",
                    reason: "id is claimed by another object".to_string(),
                });
            }
        }
        let persisted = PersistedBootstrapV2 {
            store_id: store_id.get(),
            region_id: region.id.get(),
            start_key: region.start_key.to_vec(),
            end_key: region.end_key.to_vec(),
            version: region.epoch.version,
            conf_ver: region.epoch.conf_ver,
            peers: peers
                .iter()
                .map(|peer| PersistedPeerV1 {
                    peer_id: peer.id.get(),
                    store_id: peer.store_id.get(),
                })
                .collect(),
        };
        Ok(BootstrapPlan::Commit {
            record,
            persisted,
            peer_ids: peers.iter().map(|peer| peer.id).collect(),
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
                stores.address_owner.remove(&previous.client_address);
                stores.address_owner.remove(&previous.peer_address);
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
            .address_owner
            .insert(record.client_address, record.id);
        stores.address_owner.insert(record.peer_address, record.id);
    }

    fn publish_bootstrap(&self, record: &BootstrapRecord, peer_ids: &[PeerId]) {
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
        for peer_id in peer_ids {
            claims.insert(peer_id.meta_id(), IdKind::Peer);
        }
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

fn check_address_availability(
    stores: &StoreRegistry,
    record: &StoreRecord,
    owner: Option<StoreId>,
) -> Result<(), RequestError> {
    for address in [&record.client_address, &record.peer_address] {
        if let Some(found) = stores.address_owner.get(address)
            && Some(*found) != owner
        {
            return Err(RequestError::AddressOccupied {
                address: *address,
                owner: *found,
            });
        }
    }
    Ok(())
}

fn route(entry: &RegionEntry) -> RegionRoute {
    let (leader, leader_term) = match &entry.runtime {
        Some(runtime) => (Some(runtime.leader.clone()), Some(runtime.leader_term)),
        None => (None, None),
    };
    RegionRoute {
        region: entry.record.clone(),
        leader,
        leader_term,
    }
}

fn same_peers(requested: &[PeerRecord], recorded: &[PeerRecord]) -> bool {
    let mut requested: Vec<&PeerRecord> = requested.iter().collect();
    requested.sort_by_key(|peer| peer.id);
    let mut recorded: Vec<&PeerRecord> = recorded.iter().collect();
    recorded.sort_by_key(|peer| peer.id);
    requested == recorded
}

fn intersects(record: &RegionRecord, query: &ScanQuery) -> bool {
    let after_start = match &query.start {
        Some(start) => record.end_key.as_ref() > start.as_ref(),
        None => true,
    };
    let before_end = match &query.end {
        Some(end) => record.start_key.as_ref() < end.as_ref(),
        None => true,
    };
    after_start && before_end
}

fn restore(loaded: LoadedMetadata) -> Result<PublishedMetadata, CorruptState> {
    let mut stores = StoreRegistry::default();
    let mut claims = HashMap::with_capacity(loaded.stores.len() + 2);
    for store in loaded.stores {
        let meta_id = checked_meta_id(store.store_id, "store")?;
        let record = StoreRecord {
            id: StoreId::from(meta_id),
            client_address: canonical_address(
                &store.client_address,
                store.store_id,
                "client_address",
            )?,
            peer_address: canonical_address(&store.peer_address, store.store_id, "peer_address")?,
        };
        claim(&mut claims, meta_id, IdKind::Store)?;
        stores.insert(record)?;
    }
    let mut regions = RegionView::default();
    let bootstrap = match loaded.bootstrap {
        None => None,
        Some(record) => {
            let region_meta_id = checked_meta_id(record.region_id, "region")?;
            let store_id = StoreId::from(checked_meta_id(record.store_id, "store")?);
            claim(&mut claims, region_meta_id, IdKind::Region)?;
            let mut peers = Vec::with_capacity(record.peers.len());
            for peer in record.peers {
                let peer_meta_id = checked_meta_id(peer.peer_id, "peer")?;
                claim(&mut claims, peer_meta_id, IdKind::Peer)?;
                peers.push(PeerRecord {
                    id: PeerId::from(peer_meta_id),
                    store_id: StoreId::from(checked_meta_id(peer.store_id, "store")?),
                });
            }
            let region = RegionRecord {
                id: RegionId::from(region_meta_id),
                start_key: Bytes::from(record.start_key),
                end_key: Bytes::from(record.end_key),
                epoch: RegionEpoch {
                    version: record.version,
                    conf_ver: record.conf_ver,
                },
                peers,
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

fn canonical_address(
    raw: &str,
    store_id: u64,
    role: &str,
) -> Result<CanonicalAddress, CorruptState> {
    CanonicalAddress::parse(raw)
        .map_err(|_| CorruptState::new(format!("store {store_id} {role} is not a valid address")))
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
