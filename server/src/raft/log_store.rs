//! RaftLogStore：Region 命名空间内的 Raft 日志与元数据存储。
//!
//! 持 region_id 与共享 `kubemeta_rocksdb::Db`，meta/log CF 与 Region 优先
//! key 布局落盘；value 用 bincode 编码。openraft 对同一存储实例的调用在
//! 内部单协程定序，本实现直接同步调用 RocksDB，不加执行环境。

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

/// key 根命名空间。
const RAFT_NS: u8 = 0x01;
/// 固定 CF：`default` 保留不承载业务数据，`meta` 存 Raft 元数据，`log` 存日志条目。
const META_CF: &str = "meta";
const LOG_CF: &str = "log";
/// meta_type 编号；RegionMeta 排在其他元数据之前
const META_VOTE: u8 = 0x02;
const META_COMMITTED: u8 = 0x03;
const META_LAST_PURGED: u8 = 0x04;

type Entry = <TypeConfig as openraft::RaftTypeConfig>::Entry;
type NodeId = <TypeConfig as openraft::RaftTypeConfig>::NodeId;

/// log-store 局部错误：只保留 OpenRaft 需要传播的引擎与 codec 失败。
#[derive(Debug, thiserror::Error)]
pub(crate) enum LogStoreError {
    #[error(transparent)]
    Db(#[from] kubemeta_rocksdb::Error),
    #[error("encode raft record: {0}")]
    Encode(#[source] bincode::error::EncodeError),
    #[error("decode raft record: {0}")]
    Decode(#[source] bincode::error::DecodeError),
    #[error("decoded raft record has trailing bytes")]
    TrailingBytes,
}

/// 节点级不透明共享存储句柄：全部 Region 复用同一 DB 实例。
#[derive(Clone)]
pub(crate) struct SharedStorage {
    db: Arc<Db>,
}

impl SharedStorage {
    /// 打开共享数据库句柄；引擎错误直接返回，不在此擦除类型。
    pub(crate) fn open(path: &Path) -> Result<Self, kubemeta_rocksdb::Error> {
        Ok(Self {
            db: Arc::new(Db::open(path, &[META_CF, LOG_CF])?),
        })
    }

    /// 从同一 DB 创建 Region 日志存储；不打开第二个数据库实例。
    pub(super) fn log_store(&self, region_id: u64) -> RaftLogStore {
        RaftLogStore::new(region_id, Arc::clone(&self.db))
    }
}

/// Region 日志与元数据的 RaftLogStorage/RaftLogReader 适配。
#[derive(Clone)]
pub(crate) struct RaftLogStore {
    region_id: u64,
    db: Arc<Db>,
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

impl RaftLogStore {
    pub(super) fn new(region_id: u64, db: Arc<Db>) -> Self {
        Self { region_id, db }
    }

    /// 本 Region 的 key 前缀：`RAFT_NS | region_id`。
    fn region_prefix(&self) -> [u8; 9] {
        let mut prefix = [0u8; 9];
        prefix[0] = RAFT_NS;
        prefix[1..].copy_from_slice(&self.region_id.to_be_bytes());
        prefix
    }

    /// 本 Region 前缀的后继；region_id 已在 Config/SharedStorage 边界保证有后继。
    fn region_upper_bound(&self) -> [u8; 9] {
        let next = self
            .region_id
            .checked_add(1)
            .expect("region id must have a key-space successor");
        let mut prefix = [0u8; 9];
        prefix[0] = RAFT_NS;
        prefix[1..].copy_from_slice(&next.to_be_bytes());
        prefix
    }

    /// log_index 的后继 key；溢出时用 Region 后继表示本 Region 末尾。
    fn index_upper_bound(&self, index: u64) -> [u8; 17] {
        let mut key = [0u8; 17];
        match index.checked_add(1) {
            Some(next) => {
                key[..9].copy_from_slice(&self.region_prefix());
                key[9..].copy_from_slice(&next.to_be_bytes());
            }
            None => key[..9].copy_from_slice(&self.region_upper_bound()),
        }
        key
    }

    /// 点查一个 meta CF 元数据并解码；不存在返回 None。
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

    /// 同步写一个 meta CF 元数据；None 表示删除，不是跳过。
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

    /// 定位本 Region 在 log CF 的末条 entry；无日志时返回 None。
    /// 反向 seek 从本前缀内最大可能 key 开始，首条结果不在前缀内即视为空。
    fn last_entry(&self) -> Result<Option<Entry>, LogStoreError> {
        let mut seek = [0xffu8; 17];
        seek[..9].copy_from_slice(&self.region_prefix());
        let mut iterator = self.db.iterator_cf(
            self.db.column_family(LOG_CF),
            ReadOptions::default(),
            IteratorMode::From(&seek, Direction::Reverse),
        );
        match iterator.next() {
            Some(Ok((key, value))) => {
                if key[..9] != self.region_prefix() {
                    return Ok(None);
                }
                Ok(Some(decode_value(&value)?))
            }
            Some(Err(error)) => Err(error.into()),
            None => Ok(None),
        }
    }

    /// 批量写日志条目（单 WriteBatch 同步落盘）；trait `append` 的无回调主体。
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

impl RaftLogReader<TypeConfig> for RaftLogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry>, StorageError<NodeId>> {
        let lower: [u8; 17] = match range.start_bound() {
            Bound::Included(&index) => log_key(self.region_id, index),
            Bound::Excluded(&index) => self.index_upper_bound(index),
            Bound::Unbounded => log_key(self.region_id, 0),
        };
        let upper: [u8; 17] = match range.end_bound() {
            Bound::Included(&index) => self.index_upper_bound(index),
            Bound::Excluded(&index) => log_key(self.region_id, index),
            Bound::Unbounded => {
                let mut bound = [0u8; 17];
                bound[..9].copy_from_slice(&self.region_upper_bound());
                bound
            }
        };

        let mut read = ReadOptions::default();
        read.set_iterate_lower_bound(lower);
        read.set_iterate_upper_bound(upper);
        let iterator =
            self.db
                .iterator_cf(self.db.column_family(LOG_CF), read, IteratorMode::Start);
        let mut entries = Vec::new();
        for item in iterator {
            let (_key, value) = item.map_err(LogStoreError::from).map_err(read_logs_ctx)?;
            entries.push(decode_value(&value).map_err(read_logs_ctx)?);
        }
        Ok(entries)
    }
}

impl RaftLogStorage<TypeConfig> for RaftLogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, StorageError<NodeId>> {
        let last_purged_log_id = self.read_meta(META_LAST_PURGED).map_err(read_logs_ctx)?;
        let last_log_id = self
            .last_entry()
            .map_err(read_logs_ctx)?
            .map(|entry| entry.log_id)
            // 无剩余日志时以 last_purged 作为日志尾（上游 LogState 契约）。
            .or(last_purged_log_id);
        Ok(LogState {
            last_purged_log_id,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote<NodeId>) -> Result<(), StorageError<NodeId>> {
        self.write_meta(META_VOTE, Some(vote))
            .map_err(write_vote_ctx)
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<NodeId>>, StorageError<NodeId>> {
        self.read_meta(META_VOTE).map_err(read_vote_ctx)
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId<NodeId>>,
    ) -> Result<(), StorageError<NodeId>> {
        self.write_meta(META_COMMITTED, committed.as_ref())
            .map_err(write_logs_ctx)
    }

    async fn read_committed(&mut self) -> Result<Option<LogId<NodeId>>, StorageError<NodeId>> {
        self.read_meta(META_COMMITTED).map_err(read_logs_ctx)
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

        // callback 时已落盘；成功/失败都恰好完成一次。
        match self.write_entries(&entries) {
            Ok(()) => {
                callback.log_io_completed(Ok(()));
                Ok(())
            }
            Err(error) => {
                // 失败只转换一次：克隆体满足回调的 io 契约，原体作为返回值，
                // 两个出口保留同一 Logs/Write 分类。
                let storage_error = write_logs_ctx(error);
                callback.log_io_completed(Err(std::io::Error::other(storage_error.clone())));
                Err(storage_error)
            }
        }
    }

    async fn truncate(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        // 删除冲突后缀 [index, +∞)，上界用 region 后继回避 u64::MAX 哨兵问题。
        (|| -> Result<(), LogStoreError> {
            let upper = self.region_upper_bound();
            let mut batch = WriteBatch::default();
            batch.delete_range_cf(
                self.db.column_family(LOG_CF),
                log_key(self.region_id, log_id.index).as_slice(),
                upper.as_slice(),
            );
            self.db.write_sync(batch)?;
            Ok(())
        })()
        .map_err(write_logs_ctx)
    }

    async fn purge(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        // 前缀删除与 LastPurged 更新放同一 batch 原子提交。
        (|| -> Result<(), LogStoreError> {
            let encoded = encode_value(&log_id)?;
            let upper = self.index_upper_bound(log_id.index);
            let mut batch = WriteBatch::default();
            batch.delete_range_cf(
                self.db.column_family(LOG_CF),
                log_key(self.region_id, 0),
                upper,
            );
            batch.put_cf(
                self.db.column_family(META_CF),
                meta_key(self.region_id, META_LAST_PURGED),
                encoded,
            );
            self.db.write_sync(batch)?;
            Ok(())
        })()
        .map_err(write_logs_ctx)
    }
}

/// log CF key：`RAFT_NS | region_id | log_index`，固定宽度大端。
fn log_key(region_id: u64, index: u64) -> [u8; 17] {
    let mut key = [0u8; 17];
    key[0] = RAFT_NS;
    key[1..9].copy_from_slice(&region_id.to_be_bytes());
    key[9..].copy_from_slice(&index.to_be_bytes());
    key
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
/// meta CF key：`RAFT_NS | region_id | meta_type`。
fn meta_key(region_id: u64, meta_type: u8) -> [u8; 10] {
    let mut key = [0u8; 10];
    key[0] = RAFT_NS;
    key[1..9].copy_from_slice(&region_id.to_be_bytes());
    key[9] = meta_type;
    key
}

#[cfg(test)]
#[path = "../../tests/unit/raft/log_store.rs"]
mod tests;
