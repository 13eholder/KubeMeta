//! # Raft日志存储模块
//!
//! 存储系统元数据和RaftEntry
//! 固定 CF：`default` 保留不承载业务数据，`meta` 存 Raft 元数据，`log` 存日志条目。
//!
//! 元数据存储格式: namespace | region_id | meta_type | meta_value
//! Entry存储格式: namespace | region_id | log_index(big endian bytes) | log_entry

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::ops::{Bound, RangeBounds};
use std::path::Path;
use std::sync::Arc;

use bincode::config::standard;
use kubemeta_rocksdb::{Db, Direction, IteratorMode, ReadOptions, WriteBatch};
use openraft::storage::{LogFlushed, RaftLogStorage};
use openraft::{LogId, LogState, OptionalSend, RaftLogReader, StorageError, StorageIOError, Vote};
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::TypeConfig;
use crate::command::Region;
use crate::context::StoreMeta;
use crate::tasks::join_error;

const META_CF: &str = "meta";
const LOG_CF: &str = "log";

const RAFT_NS: u8 = 0x01;
const META_VOTE: u8 = 0x02;
const META_COMMITTED: u8 = 0x03;
const META_LAST_PURGED: u8 = 0x04;
const IDENTITY_KEY: [u8; 2] = [0x02, 0x01];
const REGION_META_PREFIX: [u8; 2] = [0x02, 0x02];

type Entry = <TypeConfig as openraft::RaftTypeConfig>::Entry;
type NodeId = <TypeConfig as openraft::RaftTypeConfig>::NodeId;

/// 节点级不透明共享存储句柄：全部 Region 复用同一 DB 实例。
#[derive(Clone)]
pub(crate) struct SharedStorage {
    db: Arc<Db>,
}

#[derive(Clone)]
pub(crate) struct RaftLogStore {
    region_id: u64,
    db: Arc<Db>,
}

/// meta CF key：`RAFT_NS | region_id | meta_type`。
fn meta_key(region_id: u64, meta_type: u8) -> [u8; 10] {
    let mut key = [0u8; 10];
    key[0] = RAFT_NS;
    key[1..9].copy_from_slice(&region_id.to_be_bytes());
    key[9] = meta_type;
    key
}

/// log CF key：`RAFT_NS | region_id | log_index`，固定宽度大端。
fn log_key(region_id: u64, index: u64) -> [u8; 17] {
    let mut key = [0u8; 17];
    key[0] = RAFT_NS;
    key[1..9].copy_from_slice(&region_id.to_be_bytes());
    key[9..].copy_from_slice(&index.to_be_bytes());
    key
}

fn region_prefix(region_id: u64) -> [u8; 9] {
    let mut prefix = [0u8; 9];
    prefix[0] = RAFT_NS;
    prefix[1..].copy_from_slice(&region_id.to_be_bytes());
    prefix
}

fn encode_value<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>, LogStoreError> {
    bincode::serde::encode_to_vec(value, standard()).map_err(LogStoreError::Encode)
}

fn decode_value<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, LogStoreError> {
    let (value, consumed) =
        bincode::serde::decode_from_slice(bytes, standard()).map_err(LogStoreError::Decode)?;
    if consumed != bytes.len() {
        return Err(LogStoreError::TrailingBytes);
    }
    Ok(value)
}

impl SharedStorage {
    pub(crate) fn open(path: &Path) -> Result<Self, kubemeta_rocksdb::Error> {
        Ok(Self {
            db: Arc::new(Db::open(path, &[META_CF, LOG_CF])?),
        })
    }

    pub(crate) fn load_meta(&self) -> Result<Option<StoreMeta>, LogStoreError> {
        let mut identity: Option<(u64, u64)> = None;
        let mut regions = Vec::new();
        let mut raft_ids = BTreeSet::new();
        for item in self.db.iterator_cf(
            self.db.column_family(META_CF),
            ReadOptions::default(),
            IteratorMode::Start,
        ) {
            let (key, value) = item?;
            if key.starts_with(&REGION_META_PREFIX) {
                let id = <[u8; 8]>::try_from(&key[2..]).map_err(|_| LogStoreError::InvalidKey)?;
                let region: Region = decode_value(&value)?;
                assert_eq!(
                    region.region_id,
                    u64::from_be_bytes(id),
                    "region metadata key must match its identity"
                );
                regions.push(region);
            } else if key.first() == Some(&RAFT_NS) {
                if key.len() != 10 {
                    return Err(LogStoreError::InvalidKey);
                }
                match key[9] {
                    META_VOTE => {
                        decode_value::<Vote<NodeId>>(&value)?;
                    }
                    META_COMMITTED | META_LAST_PURGED => {
                        decode_value::<LogId<NodeId>>(&value)?;
                    }
                    _ => return Err(LogStoreError::InvalidKey),
                }
                raft_ids.insert(u64::from_be_bytes(key[1..9].try_into().unwrap()));
            } else if key.as_ref() == IDENTITY_KEY {
                identity = Some(decode_value(&value)?);
            }
        }
        let mut seek = region_prefix(0);
        loop {
            let mut read = ReadOptions::default();
            read.set_iterate_upper_bound([RAFT_NS + 1]);
            let entry = self
                .db
                .iterator_cf(
                    self.db.column_family(LOG_CF),
                    read,
                    IteratorMode::From(&seek, Direction::Forward),
                )
                .next()
                .transpose()?;
            let Some((key, _)) = entry else { break };
            if key.len() != 17 || key[0] != RAFT_NS {
                return Err(LogStoreError::InvalidKey);
            }
            let region_id = u64::from_be_bytes(key[1..9].try_into().unwrap());
            assert!(
                region_id != 0 && region_id != u64::MAX,
                "raft region identity must be valid"
            );
            raft_ids.insert(region_id);
            seek = region_prefix(region_id + 1);
        }
        let Some((cluster_id, store_id)) = identity else {
            assert!(
                regions.is_empty() && raft_ids.is_empty(),
                "persisted region or raft state requires store identity"
            );
            return Ok(None);
        };
        assert!(
            cluster_id != 0 && store_id != 0 && store_id != u64::MAX,
            "persisted store identity must be valid"
        );
        let mut meta = StoreMeta::new(cluster_id, store_id);
        for region in regions {
            meta.add_region(region);
        }
        for region_id in raft_ids {
            assert!(
                meta.regions().contains_key(&region_id),
                "raft region {region_id} requires a persisted description"
            );
        }
        Ok(Some(meta))
    }

    pub(crate) fn persist_identity(
        &self,
        cluster_id: u64,
        store_id: u64,
    ) -> Result<(), LogStoreError> {
        let mut batch = WriteBatch::default();
        batch.put_cf(
            self.db.column_family(META_CF),
            IDENTITY_KEY,
            encode_value(&(cluster_id, store_id))?,
        );
        self.db.write_sync(batch)?;
        Ok(())
    }

    pub(crate) fn persist_regions(
        &self,
        regions: &BTreeMap<u64, Region>,
    ) -> Result<(), LogStoreError> {
        let mut batch = WriteBatch::default();
        for (&region_id, region) in regions {
            let mut key = [0u8; 10];
            key[..2].copy_from_slice(&REGION_META_PREFIX);
            key[2..].copy_from_slice(&region_id.to_be_bytes());
            batch.put_cf(self.db.column_family(META_CF), key, encode_value(region)?);
        }
        self.db.write_sync(batch)?;
        Ok(())
    }

    pub(super) fn log_store(&self, region_id: u64) -> RaftLogStore {
        RaftLogStore::new(region_id, Arc::clone(&self.db))
    }
}

impl RaftLogStore {
    pub(super) fn new(region_id: u64, db: Arc<Db>) -> Self {
        Self { region_id, db }
    }

    fn read_meta<T: DeserializeOwned>(&self, meta_type: u8) -> Result<Option<T>, LogStoreError> {
        let key = meta_key(self.region_id, meta_type);
        let value = self
            .db
            .get_pinned_cf(self.db.column_family(META_CF), &key)?;
        match value {
            Some(bytes) => Some(decode_value(bytes.as_ref())).transpose(),
            None => Ok(None),
        }
    }

    fn write_meta<T: Serialize + ?Sized>(
        &self,
        meta_type: u8,
        value: Option<&T>,
    ) -> Result<(), LogStoreError> {
        let key = meta_key(self.region_id, meta_type);
        let mut batch = WriteBatch::default();
        match value {
            Some(value) => {
                let encoded = encode_value(value)?;
                batch.put_cf(self.db.column_family(META_CF), key, encoded);
            }
            None => {
                batch.delete_cf(self.db.column_family(META_CF), key);
            }
        }
        self.db.write_sync(batch)?;
        Ok(())
    }

    fn last_entry(&self) -> Result<Option<Entry>, LogStoreError> {
        let mut seek = [0xffu8; 17];
        let prefix = region_prefix(self.region_id);
        seek[..9].copy_from_slice(&prefix);

        let mut iterator = self.db.iterator_cf(
            self.db.column_family(LOG_CF),
            ReadOptions::default(),
            IteratorMode::From(&seek, Direction::Reverse),
        );

        match iterator.next() {
            Some(Ok((key, value))) => {
                if key[..9] != prefix {
                    return Ok(None);
                }
                Ok(Some(decode_value(&value)?))
            }
            Some(Err(error)) => Err(error.into()),
            None => Ok(None),
        }
    }

    fn write_entries(&mut self, entries: &[Entry]) -> Result<(), LogStoreError> {
        let mut batch = WriteBatch::default();
        for entry in entries {
            let encoded = encode_value(entry)?;
            batch.put_cf(
                self.db.column_family(LOG_CF),
                log_key(self.region_id, entry.log_id.index),
                encoded,
            );
        }
        self.db.write_sync(batch)?;
        Ok(())
    }
}

async fn blocking<T, F>(operation: F) -> Result<T, LogStoreError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, LogStoreError> + Send + 'static,
{
    tokio::task::spawn_blocking(operation)
        .await
        .map_err(|error| LogStoreError::Join(join_error(error)))?
}

fn read_entries(
    store: &RaftLogStore,
    lower: [u8; 17],
    upper: [u8; 17],
) -> Result<Vec<Entry>, LogStoreError> {
    let mut read = ReadOptions::default();
    // 区间[lower,upper)
    read.set_iterate_lower_bound(lower);
    read.set_iterate_upper_bound(upper);
    let iterator = store
        .db
        .iterator_cf(store.db.column_family(LOG_CF), read, IteratorMode::Start);
    let mut entries = Vec::new();
    for item in iterator {
        let (_key, value) = item?;
        entries.push(decode_value(&value)?);
    }
    Ok(entries)
}

fn read_log_state(store: &RaftLogStore) -> Result<LogState<TypeConfig>, LogStoreError> {
    let last_purged_log_id = store.read_meta(META_LAST_PURGED)?;
    let last_log_id = store
        .last_entry()?
        .map(|entry| entry.log_id)
        .or(last_purged_log_id);
    Ok(LogState {
        last_purged_log_id,
        last_log_id,
    })
}

impl RaftLogReader<TypeConfig> for RaftLogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry>, StorageError<NodeId>> {
        let lower: [u8; 17] = match range.start_bound() {
            Bound::Included(&index) => log_key(self.region_id, index),
            Bound::Excluded(&index) => log_key(self.region_id, index + 1),
            Bound::Unbounded => log_key(self.region_id, 0),
        };
        let upper: [u8; 17] = match range.end_bound() {
            Bound::Included(&index) => log_key(self.region_id, index + 1),
            Bound::Excluded(&index) => log_key(self.region_id, index),
            Bound::Unbounded => {
                let mut bound = [0u8; 17];
                bound[..9].copy_from_slice(&region_prefix(self.region_id + 1));
                bound
            }
        };
        let store = self.clone();
        blocking(move || read_entries(&store, lower, upper))
            .await
            .map_err(read_logs_ctx)
    }
}

impl RaftLogStorage<TypeConfig> for RaftLogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, StorageError<NodeId>> {
        let store = self.clone();
        blocking(move || read_log_state(&store))
            .await
            .map_err(read_logs_ctx)
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote<NodeId>) -> Result<(), StorageError<NodeId>> {
        let store = self.clone();
        let vote = *vote;
        blocking(move || store.write_meta(META_VOTE, Some(&vote)))
            .await
            .map_err(write_vote_ctx)
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<NodeId>>, StorageError<NodeId>> {
        let store = self.clone();
        blocking(move || store.read_meta(META_VOTE))
            .await
            .map_err(read_vote_ctx)
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId<NodeId>>,
    ) -> Result<(), StorageError<NodeId>> {
        let store = self.clone();
        blocking(move || store.write_meta(META_COMMITTED, committed.as_ref()))
            .await
            .map_err(write_logs_ctx)
    }

    async fn read_committed(&mut self) -> Result<Option<LogId<NodeId>>, StorageError<NodeId>> {
        let store = self.clone();
        blocking(move || store.read_meta(META_COMMITTED))
            .await
            .map_err(read_logs_ctx)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: LogFlushed<TypeConfig>,
    ) -> Result<(), StorageError<NodeId>>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let entries = entries.into_iter().collect::<Vec<_>>();
        if entries.is_empty() {
            callback.log_io_completed(Ok(()));
            return Ok(());
        }

        let mut store = self.clone();
        match blocking(move || store.write_entries(&entries)).await {
            Ok(()) => {
                callback.log_io_completed(Ok(()));
                Ok(())
            }
            Err(error) => {
                let storage_error = write_logs_ctx(error);
                callback.log_io_completed(Err(std::io::Error::other(storage_error.clone())));
                Err(storage_error)
            }
        }
    }

    /// 清理掉[log_id.index,+inf]的日志
    async fn truncate(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        let store = self.clone();
        blocking(move || {
            let mut batch = WriteBatch::default();
            batch.delete_range_cf(
                store.db.column_family(LOG_CF),
                log_key(store.region_id, log_id.index).as_slice(),
                log_key(store.region_id + 1, 0).as_slice(),
            );
            store.db.write_sync(batch)?;
            Ok(())
        })
        .await
        .map_err(write_logs_ctx)
    }

    /// 清理掉[0,log_id.index]的日志
    async fn purge(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        let store = self.clone();
        blocking(move || {
            let encoded = encode_value(&log_id)?;
            let mut batch = WriteBatch::default();
            batch.delete_range_cf(
                store.db.column_family(LOG_CF),
                log_key(store.region_id, 0),
                log_key(store.region_id, log_id.index + 1),
            );
            batch.put_cf(
                store.db.column_family(META_CF),
                meta_key(store.region_id, META_LAST_PURGED),
                encoded,
            );
            store.db.write_sync(batch)?;
            Ok(())
        })
        .await
        .map_err(write_logs_ctx)
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum LogStoreError {
    #[error(transparent)]
    Db(#[from] kubemeta_rocksdb::Error),
    #[error("failed to encode raft record: {0}")]
    Encode(#[source] bincode::error::EncodeError),
    #[error("failed to decode raft record: {0}")]
    Decode(#[source] bincode::error::DecodeError),
    #[error("decoded raft record has trailing bytes")]
    TrailingBytes,
    #[error("blocking raft storage task failed")]
    Join(#[source] tokio::task::JoinError),
    #[error("persisted storage key has an invalid shape")]
    InvalidKey,
}

fn read_vote_ctx(error: LogStoreError) -> StorageError<NodeId> {
    StorageIOError::read_vote(&error).into()
}

fn write_vote_ctx(error: LogStoreError) -> StorageError<NodeId> {
    StorageIOError::write_vote(&error).into()
}

fn read_logs_ctx(error: LogStoreError) -> StorageError<NodeId> {
    StorageIOError::read_logs(&error).into()
}

fn write_logs_ctx(error: LogStoreError) -> StorageError<NodeId> {
    StorageIOError::write_logs(&error).into()
}

#[cfg(test)]
#[path = "../../tests/unit/raft/log_store.rs"]
mod tests;
