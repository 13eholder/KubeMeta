use std::fmt::Debug;
use std::ops::{Bound, RangeBounds};
use std::sync::Arc;

use kubemeta_rocksdb::{Db, Direction, IteratorMode, ReadOptions, WriteBatch};
use openraft::storage::{LogFlushed, RaftLogStorage};
use openraft::{LogId, LogState, OptionalSend, RaftLogReader, StorageError, StorageIOError, Vote};
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::TypeConfig;
use crate::codec::{CodecError, decode_value, encode_value};
use crate::raft::join_error;
use crate::storage::{
    LOG_CF, META_CF, RAFT_COMMITTED, RAFT_LAST_PURGED, RAFT_VOTE, raft_log_key, raft_meta_key,
    raft_region_prefix,
};

#[derive(Debug, thiserror::Error)]
enum LogStoreError {
    #[error(transparent)]
    Db(#[from] kubemeta_rocksdb::Error),
    #[error("failed to encode raft record: {0}")]
    Encode(#[from] bincode::error::EncodeError),
    #[error("failed to decode raft record: {0}")]
    Decode(#[from] CodecError),
    #[error("blocking raft storage task failed")]
    Join(#[source] tokio::task::JoinError),
}

type Entry = <TypeConfig as openraft::RaftTypeConfig>::Entry;
type NodeId = <TypeConfig as openraft::RaftTypeConfig>::NodeId;

#[derive(Clone)]
pub(crate) struct RaftLogStore {
    region_id: u64,
    db: Arc<Db>,
}

impl RaftLogStore {
    pub(super) fn new(region_id: u64, db: Arc<Db>) -> Self {
        Self { region_id, db }
    }

    fn read_meta<T: DeserializeOwned>(&self, meta_type: u8) -> Result<Option<T>, LogStoreError> {
        let key = raft_meta_key(self.region_id, meta_type);
        let value = self
            .db
            .get_pinned_cf(self.db.column_family(META_CF), &key)?;
        match value {
            Some(bytes) => decode_value(bytes.as_ref())
                .map(Some)
                .map_err(LogStoreError::from),
            None => Ok(None),
        }
    }

    fn write_meta<T: Serialize + ?Sized>(
        &self,
        meta_type: u8,
        value: Option<&T>,
    ) -> Result<(), LogStoreError> {
        let key = raft_meta_key(self.region_id, meta_type);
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
        let prefix = raft_region_prefix(self.region_id);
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
                raft_log_key(self.region_id, entry.log_id.index),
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
    let last_purged_log_id = store.read_meta(RAFT_LAST_PURGED)?;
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
            Bound::Included(&index) => raft_log_key(self.region_id, index),
            Bound::Excluded(&index) => raft_log_key(self.region_id, index + 1),
            Bound::Unbounded => raft_log_key(self.region_id, 0),
        };
        let upper: [u8; 17] = match range.end_bound() {
            Bound::Included(&index) => raft_log_key(self.region_id, index + 1),
            Bound::Excluded(&index) => raft_log_key(self.region_id, index),
            Bound::Unbounded => {
                let mut bound = [0u8; 17];
                bound[..9].copy_from_slice(&raft_region_prefix(self.region_id + 1));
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
        blocking(move || store.write_meta(RAFT_VOTE, Some(&vote)))
            .await
            .map_err(write_vote_ctx)
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<NodeId>>, StorageError<NodeId>> {
        let store = self.clone();
        blocking(move || store.read_meta(RAFT_VOTE))
            .await
            .map_err(read_vote_ctx)
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId<NodeId>>,
    ) -> Result<(), StorageError<NodeId>> {
        let store = self.clone();
        blocking(move || store.write_meta(RAFT_COMMITTED, committed.as_ref()))
            .await
            .map_err(write_logs_ctx)
    }

    async fn read_committed(&mut self) -> Result<Option<LogId<NodeId>>, StorageError<NodeId>> {
        let store = self.clone();
        blocking(move || store.read_meta(RAFT_COMMITTED))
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
                raft_log_key(store.region_id, log_id.index).as_slice(),
                raft_log_key(store.region_id + 1, 0).as_slice(),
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
                raft_log_key(store.region_id, 0),
                raft_log_key(store.region_id, log_id.index + 1),
            );
            batch.put_cf(
                store.db.column_family(META_CF),
                raft_meta_key(store.region_id, RAFT_LAST_PURGED),
                encoded,
            );
            store.db.write_sync(batch)?;
            Ok(())
        })
        .await
        .map_err(write_logs_ctx)
    }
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
