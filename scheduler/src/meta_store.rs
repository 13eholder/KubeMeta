#![allow(dead_code)]

use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bincode::config;
use kubemeta_rocksdb::{Db, IteratorMode, ReadOptions, WriteBatch};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::config::CanonicalAddress;
use crate::error::{CorruptState, MetaStoreError, StartupError};
use crate::model::{ClusterId, MetaId};

const META_CF: &str = "meta";

const CLUSTER_KEY: u8 = 0x01;
const ALLOCATOR_KEY: u8 = 0x02;
const BOOTSTRAP_LEGACY_KEY: u8 = 0x03;
const STORE_KEY_PREFIX: u8 = 0x04;
const TSO_KEY: u8 = 0x05;
const BOOTSTRAP_V2_KEY: u8 = 0x06;
const RECORD_VERSION: u8 = 1;

const INITIAL_ISSUED_END: u64 = 1;
const INITIAL_TSO_RESERVED_END: i64 = 1;
const INITIAL_RESERVED_END: u64 = 1;

const BOOTSTRAP_START_KEY: &[u8] = b"/registry/";
const BOOTSTRAP_END_KEY: &[u8] = b"/registry0";
const BOOTSTRAP_EPOCH_VERSION: u64 = 1;
const BOOTSTRAP_EPOCH_CONF_VER: u64 = 1;

pub(crate) struct MetaStore {
    db: Arc<Db>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct AllocatorRecord {
    pub(crate) issued_end: u64,
    pub(crate) reserved_end: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct TsoRecord {
    pub(crate) reserved_end: i64,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct PersistedStoreV1 {
    pub(crate) store_id: u64,
    pub(crate) client_address: String,
    pub(crate) peer_address: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct PersistedPeerV1 {
    pub(crate) peer_id: u64,
    pub(crate) store_id: u64,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct PersistedBootstrapV1 {
    pub(crate) store_id: u64,
    pub(crate) region_id: u64,
    pub(crate) start_key: Vec<u8>,
    pub(crate) end_key: Vec<u8>,
    pub(crate) version: u64,
    pub(crate) conf_ver: u64,
    pub(crate) peer_id: u64,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct PersistedBootstrapV2 {
    pub(crate) store_id: u64,
    pub(crate) region_id: u64,
    pub(crate) start_key: Vec<u8>,
    pub(crate) end_key: Vec<u8>,
    pub(crate) version: u64,
    pub(crate) conf_ver: u64,
    pub(crate) peers: Vec<PersistedPeerV1>,
}

pub(crate) struct LoadedMetadata {
    pub(crate) cluster_id: ClusterId,
    pub(crate) allocator: AllocatorRecord,
    pub(crate) tso: TsoRecord,
    pub(crate) stores: Vec<PersistedStoreV1>,
    pub(crate) bootstrap: Option<PersistedBootstrapV2>,
}

impl MetaStore {
    pub(crate) async fn open(
        data_dir: PathBuf,
        configured_cluster_id: ClusterId,
    ) -> Result<(Arc<Self>, LoadedMetadata), StartupError> {
        let (db, metadata) = tokio::task::spawn_blocking(move || {
            let db = Arc::new(open_db(&data_dir)?);
            let metadata = load_metadata(&db, configured_cluster_id)?;
            Ok::<_, StartupError>((db, metadata))
        })
        .await
        .map_err(MetaStoreError::Join)??;
        Ok((Arc::new(Self { db }), metadata))
    }

    pub(crate) async fn commit_allocator(
        &self,
        record: AllocatorRecord,
    ) -> Result<(), MetaStoreError> {
        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || {
            let mut batch = WriteBatch::default();
            batch.put_cf(
                db.column_family(META_CF),
                [ALLOCATOR_KEY],
                encode_allocator(record),
            );
            db.write_sync(batch).map_err(MetaStoreError::Db)
        })
        .await
        .map_err(MetaStoreError::Join)?
    }

    pub(crate) async fn commit_tso(&self, record: TsoRecord) -> Result<(), MetaStoreError> {
        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || {
            let value = encode_record(&record)?;
            let mut batch = WriteBatch::default();
            batch.put_cf(db.column_family(META_CF), [TSO_KEY], value);
            db.write_sync(batch).map_err(MetaStoreError::Db)
        })
        .await
        .map_err(MetaStoreError::Join)?
    }

    pub(crate) async fn commit_store(
        &self,
        record: PersistedStoreV1,
    ) -> Result<(), MetaStoreError> {
        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || {
            let value = encode_record(&record)?;
            let mut batch = WriteBatch::default();
            batch.put_cf(db.column_family(META_CF), store_key(record.store_id), value);
            db.write_sync(batch).map_err(MetaStoreError::Db)
        })
        .await
        .map_err(MetaStoreError::Join)?
    }

    pub(crate) async fn commit_bootstrap(
        &self,
        record: PersistedBootstrapV2,
    ) -> Result<(), MetaStoreError> {
        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || {
            let value = encode_record(&record)?;
            let mut batch = WriteBatch::default();
            batch.put_cf(db.column_family(META_CF), [BOOTSTRAP_V2_KEY], value);
            db.write_sync(batch).map_err(MetaStoreError::Db)
        })
        .await
        .map_err(MetaStoreError::Join)?
    }
}

fn open_db(data_dir: &Path) -> Result<Db, StartupError> {
    fs::create_dir_all(data_dir)?;
    let db = Db::open(data_dir, &[META_CF]).map_err(MetaStoreError::Db)?;
    Ok(db)
}

fn store_key(store_id: u64) -> [u8; 9] {
    let mut key = [STORE_KEY_PREFIX; 9];
    key[1..].copy_from_slice(&store_id.to_be_bytes());
    key
}

fn encode_allocator(record: AllocatorRecord) -> [u8; 16] {
    let mut value = [0u8; 16];
    value[..8].copy_from_slice(&record.issued_end.to_be_bytes());
    value[8..].copy_from_slice(&record.reserved_end.to_be_bytes());
    value
}

fn encode_record<T: Serialize>(record: &T) -> Result<Vec<u8>, MetaStoreError> {
    let payload = bincode::serde::encode_to_vec(record, config::standard())
        .map_err(MetaStoreError::Encode)?;
    let mut value = Vec::with_capacity(payload.len() + 1);
    value.push(RECORD_VERSION);
    value.extend_from_slice(&payload);
    Ok(value)
}

fn decode_be_u64s<const N: usize>(value: &[u8]) -> Option<[u64; N]> {
    let mut parts = [0u64; N];
    let mut rest = value;
    for part in &mut parts {
        let (head, tail) = rest.split_first_chunk::<8>()?;
        *part = u64::from_be_bytes(*head);
        rest = tail;
    }
    rest.is_empty().then_some(parts)
}

fn decode_cluster_id(value: &[u8]) -> Result<ClusterId, StartupError> {
    let Some([raw]) = decode_be_u64s::<1>(value) else {
        return Err(CorruptState::new("cluster record is not an 8 byte big-endian id").into());
    };
    let cluster_id =
        ClusterId::try_from(raw).map_err(|_| CorruptState::new("cluster record is zero"))?;
    Ok(cluster_id)
}

fn decode_allocator(value: &[u8]) -> Result<AllocatorRecord, StartupError> {
    let Some([issued_end, reserved_end]) = decode_be_u64s::<2>(value) else {
        return Err(CorruptState::new("allocator record is not two big-endian u64 values").into());
    };
    Ok(AllocatorRecord {
        issued_end,
        reserved_end,
    })
}

fn decode_tso(value: &[u8]) -> Result<TsoRecord, StartupError> {
    let record: TsoRecord = decode_record(value, "TSO")?;
    if record.reserved_end < INITIAL_TSO_RESERVED_END {
        return Err(CorruptState::new("TSO record requires reserved_end >= 1").into());
    }
    Ok(record)
}

fn decode_record<T: DeserializeOwned>(value: &[u8], kind: &str) -> Result<T, StartupError> {
    let Some((version, payload)) = value.split_first() else {
        return Err(CorruptState::new(format!("{kind} record is empty")).into());
    };
    if *version != RECORD_VERSION {
        return Err(
            CorruptState::new(format!("{kind} record version is not {RECORD_VERSION}")).into(),
        );
    }
    let (record, consumed) = bincode::serde::decode_from_slice::<T, _>(payload, config::standard())
        .map_err(MetaStoreError::Decode)?;
    if consumed != payload.len() {
        return Err(MetaStoreError::TrailingBytes.into());
    }
    Ok(record)
}

enum EntryKey {
    Cluster,
    Allocator,
    BootstrapV1,
    BootstrapV2,
    Tso,
    Store(u64),
    Unrecognized,
}

fn classify_key(key: &[u8]) -> EntryKey {
    let Some((&prefix, rest)) = key.split_first() else {
        return EntryKey::Unrecognized;
    };
    match prefix {
        CLUSTER_KEY if rest.is_empty() => EntryKey::Cluster,
        ALLOCATOR_KEY if rest.is_empty() => EntryKey::Allocator,
        BOOTSTRAP_LEGACY_KEY if rest.is_empty() => EntryKey::BootstrapV1,
        BOOTSTRAP_V2_KEY if rest.is_empty() => EntryKey::BootstrapV2,
        TSO_KEY if rest.is_empty() => EntryKey::Tso,
        STORE_KEY_PREFIX => match <[u8; 8]>::try_from(rest) {
            Ok(store_id) => EntryKey::Store(u64::from_be_bytes(store_id)),
            Err(_) => EntryKey::Unrecognized,
        },
        _ => EntryKey::Unrecognized,
    }
}

#[derive(Default)]
struct RawEntries {
    cluster: Option<Box<[u8]>>,
    allocator: Option<Box<[u8]>>,
    tso: Option<Box<[u8]>>,
    bootstrap_legacy: Option<Box<[u8]>>,
    bootstrap: Option<Box<[u8]>>,
    stores: Vec<(u64, Box<[u8]>)>,
}

fn read_entries(db: &Db) -> Result<RawEntries, MetaStoreError> {
    let column_family = db.column_family(META_CF);
    let mut entries = RawEntries::default();
    for item in db.iterator_cf(column_family, ReadOptions::default(), IteratorMode::Start) {
        let (key, value) = item.map_err(MetaStoreError::Db)?;
        match classify_key(&key) {
            EntryKey::Cluster => entries.cluster = Some(value),
            EntryKey::Tso => entries.tso = Some(value),
            EntryKey::Allocator => entries.allocator = Some(value),
            EntryKey::BootstrapV1 => entries.bootstrap_legacy = Some(value),
            EntryKey::BootstrapV2 => entries.bootstrap = Some(value),
            EntryKey::Store(store_id) => entries.stores.push((store_id, value)),
            EntryKey::Unrecognized => {}
        }
    }
    Ok(entries)
}

fn load_metadata(
    db: &Db,
    configured_cluster_id: ClusterId,
) -> Result<LoadedMetadata, StartupError> {
    let entries = read_entries(db)?;
    let Some(cluster) = entries.cluster.as_deref() else {
        return initialize(db, &entries, configured_cluster_id);
    };
    let cluster_id = decode_cluster_id(cluster)?;
    if cluster_id != configured_cluster_id {
        return Err(
            CorruptState::new("cluster record differs from the configured cluster id").into(),
        );
    }
    if entries.bootstrap_legacy.is_some() {
        return Err(CorruptState::new(
            "legacy single-peer bootstrap record is not compatible with this scheduler build",
        )
        .into());
    }
    let Some(allocator) = entries.allocator.as_deref() else {
        return Err(CorruptState::new("allocator record is missing").into());
    };
    let allocator = decode_allocator(allocator)?;
    let bootstrap = entries
        .bootstrap
        .as_deref()
        .map(|value| decode_record(value, "bootstrap"))
        .transpose()?;
    let mut stores = Vec::with_capacity(entries.stores.len());
    for (store_id, value) in &entries.stores {
        let store: PersistedStoreV1 = decode_record(value, "store")?;
        if store.store_id != *store_id {
            return Err(CorruptState::new("store record does not match its key").into());
        }
        stores.push(store);
    }
    verify_hard_state(allocator, &stores, bootstrap.as_ref())?;
    let Some(tso) = entries.tso.as_deref() else {
        return Err(CorruptState::new("TSO record is missing").into());
    };
    let tso = decode_tso(tso)?;
    Ok(LoadedMetadata {
        cluster_id,
        allocator,
        tso,
        stores,
        bootstrap,
    })
}

fn initialize(
    db: &Db,
    entries: &RawEntries,
    cluster_id: ClusterId,
) -> Result<LoadedMetadata, StartupError> {
    if entries.allocator.is_some()
        || entries.tso.is_some()
        || entries.bootstrap.is_some()
        || entries.bootstrap_legacy.is_some()
        || !entries.stores.is_empty()
    {
        return Err(
            CorruptState::new("cluster record is missing while other records exist").into(),
        );
    }
    let allocator = AllocatorRecord {
        issued_end: INITIAL_ISSUED_END,
        reserved_end: INITIAL_RESERVED_END,
    };
    let tso = TsoRecord {
        reserved_end: INITIAL_TSO_RESERVED_END,
    };
    let mut batch = WriteBatch::default();
    batch.put_cf(
        db.column_family(META_CF),
        [CLUSTER_KEY],
        cluster_id.get().to_be_bytes(),
    );
    batch.put_cf(
        db.column_family(META_CF),
        [ALLOCATOR_KEY],
        encode_allocator(allocator),
    );
    batch.put_cf(db.column_family(META_CF), [TSO_KEY], encode_record(&tso)?);
    db.write_sync(batch).map_err(MetaStoreError::Db)?;
    Ok(LoadedMetadata {
        cluster_id,
        allocator,
        tso,
        stores: Vec::new(),
        bootstrap: None,
    })
}

fn verify_hard_state(
    allocator: AllocatorRecord,
    stores: &[PersistedStoreV1],
    bootstrap: Option<&PersistedBootstrapV2>,
) -> Result<(), CorruptState> {
    if allocator.issued_end < INITIAL_ISSUED_END || allocator.issued_end > allocator.reserved_end {
        return Err(CorruptState::new(
            "allocator record requires 1 <= issued_end <= reserved_end",
        ));
    }
    let mut store_ids = HashSet::with_capacity(stores.len());
    let mut addresses = HashSet::with_capacity(stores.len() * 2);
    for store in stores {
        check_id("store", store.store_id, allocator.issued_end)?;
        if store.client_address == store.peer_address {
            return Err(CorruptState::new(format!(
                "store {} uses one address for both roles",
                store.store_id
            )));
        }
        check_address(&store.client_address, store.store_id, "client_address")?;
        check_address(&store.peer_address, store.store_id, "peer_address")?;
        if !addresses.insert(store.client_address.as_str())
            || !addresses.insert(store.peer_address.as_str())
        {
            return Err(CorruptState::new(format!(
                "store {} address is already claimed",
                store.store_id
            )));
        }
        store_ids.insert(store.store_id);
    }
    if let Some(bootstrap) = bootstrap {
        check_id("region", bootstrap.region_id, allocator.issued_end)?;
        if bootstrap.peers.is_empty() {
            return Err(CorruptState::new(
                "bootstrap record requires at least one peer",
            ));
        }
        if bootstrap
            .peers
            .windows(2)
            .any(|pair| pair[0].peer_id >= pair[1].peer_id)
        {
            return Err(CorruptState::new(
                "bootstrap peers must be unique and sorted by peer id",
            ));
        }
        let mut peer_stores = HashSet::with_capacity(bootstrap.peers.len());
        for peer in &bootstrap.peers {
            check_id("peer", peer.peer_id, allocator.issued_end)?;
            if !peer_stores.insert(peer.store_id) {
                return Err(CorruptState::new("bootstrap peer store is duplicated"));
            }
            if !store_ids.contains(&peer.store_id) {
                return Err(CorruptState::new("bootstrap peer store is not registered"));
            }
            if peer.peer_id == bootstrap.region_id || store_ids.contains(&peer.peer_id) {
                return Err(CorruptState::new("bootstrap id is already claimed"));
            }
        }
        if store_ids.contains(&bootstrap.region_id) {
            return Err(CorruptState::new("bootstrap id is already claimed"));
        }
        if !store_ids.contains(&bootstrap.store_id) {
            return Err(CorruptState::new("bootstrap store is not registered"));
        }
        if !peer_stores.contains(&bootstrap.store_id) {
            return Err(CorruptState::new(
                "bootstrap store does not carry a region peer",
            ));
        }
        if bootstrap.start_key != BOOTSTRAP_START_KEY || bootstrap.end_key != BOOTSTRAP_END_KEY {
            return Err(CorruptState::new(
                "bootstrap region range is not the fixed range",
            ));
        }
        if bootstrap.version != BOOTSTRAP_EPOCH_VERSION
            || bootstrap.conf_ver != BOOTSTRAP_EPOCH_CONF_VER
        {
            return Err(CorruptState::new("bootstrap region epoch is not (1, 1)"));
        }
    }
    Ok(())
}

fn check_id(kind: &str, id: u64, issued_end: u64) -> Result<(), CorruptState> {
    if MetaId::try_from(id).is_err() {
        return Err(CorruptState::new(format!(
            "{kind} id {id} is not a valid metadata id"
        )));
    }
    if id >= issued_end {
        return Err(CorruptState::new(format!(
            "{kind} id {id} is not below issued_end"
        )));
    }
    Ok(())
}

fn check_address(address: &str, store_id: u64, role: &str) -> Result<(), CorruptState> {
    let canonical = CanonicalAddress::parse(address).map_err(|_| {
        CorruptState::new(format!("store {store_id} {role} is not a valid address"))
    })?;
    if canonical.to_string() != address {
        return Err(CorruptState::new(format!(
            "store {store_id} {role} is not a canonical address"
        )));
    }
    Ok(())
}

#[cfg(test)]
#[path = "../tests/unit/meta_store.rs"]
mod tests;
