//! RaftLogStore：Region 命名空间内的 Raft 日志与元数据存储。
//!
//! 持 region_id 与共享 [`RocksDb`]，按 ADR-021 的 meta/log CF 与 Region 优先 key 布局
//! 落盘；value 用 bincode 编码（ADR-024）。openraft 对同一存储实例的调用在内部
//! 单协程定序，本实现直接同步调用 RocksDB，不加执行环境（ADR-025 §6）。
//!
//! 错误分层（ADR-027 §1）：key-space、编解码与底层 DB 失败先收敛为局部
//! [`LogStoreError`]，在 OpenRaft trait 方法边界按 read_vote/write_vote/
//! read_logs/write_logs 操作转换为 `StorageError`。

use std::fmt::Debug;
use std::ops::{Bound, RangeBounds};
use std::sync::Arc;

use bincode::config::standard;
use openraft::storage::{LogFlushed, RaftLogStorage};
use openraft::{LogId, LogState, OptionalSend, RaftLogReader, StorageError, StorageIOError, Vote};
use rust_rocksdb::{Direction, IteratorMode, ReadOptions, WriteBatch};
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::TypeConfig;
use super::rocksdb::{DbError, LOG_CF, META_CF, RocksDb};

/// key 根命名空间（ADR-021 §2，冻结）。
const RAFT_NS: u8 = 0x01;
/// meta_type 编号；RegionMeta 排在其他元数据之前，本轮预留不写。
const META_VOTE: u8 = 0x02;
const META_COMMITTED: u8 = 0x03;
const META_LAST_PURGED: u8 = 0x04;

type Entry = <TypeConfig as openraft::RaftTypeConfig>::Entry;
type NodeId = <TypeConfig as openraft::RaftTypeConfig>::NodeId;

/// log-store 局部错误（ADR-027 §1）：不依赖 ServerError、anyhow 或 OpenRaft
/// 操作上下文；具体操作语义在 trait 边界补齐。
#[derive(Debug, thiserror::Error)]
pub(crate) enum LogStoreError {
    #[error(transparent)]
    Db(#[from] DbError),
    #[error("encode raft record: {0}")]
    Encode(#[source] bincode::error::EncodeError),
    #[error("decode raft record: {0}")]
    Decode(#[source] bincode::error::DecodeError),
    #[error("decoded raft record has trailing bytes")]
    TrailingBytes,
    #[error("region id must have a key-space successor")]
    NoRegionSuccessor,
}

/// 仅承担 RaftLogStorage/RaftLogReader 适配的角色（ADR-023 §6）。
/// 由 [`SharedStorage::log_store`](super::rocksdb::SharedStorage::log_store)
/// 从节点共享 DB 创建，不独立打开数据库。
#[derive(Clone)]
pub(crate) struct RaftLogStore {
    region_id: u64,
    db: Arc<RocksDb>,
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
    pub(super) fn new(region_id: u64, db: Arc<RocksDb>) -> Self {
        Self { region_id, db }
    }

    /// 本 Region 的 key 前缀：`RAFT_NS | region_id`。
    fn region_prefix(&self) -> [u8; 9] {
        let mut prefix = [0u8; 9];
        prefix[0] = RAFT_NS;
        prefix[1..].copy_from_slice(&self.region_id.to_be_bytes());
        prefix
    }

    /// 本 Region 前缀的后继（下一 Region 首前缀），作为范围操作的统一开上界。
    fn region_upper_bound(&self) -> Result<[u8; 9], LogStoreError> {
        let next = self
            .region_id
            .checked_add(1)
            .ok_or(LogStoreError::NoRegionSuccessor)?;
        let mut prefix = [0u8; 9];
        prefix[0] = RAFT_NS;
        prefix[1..].copy_from_slice(&next.to_be_bytes());
        Ok(prefix)
    }

    /// log_index 的后继 key：`index+1`；溢出时用 region 后继（等价删到本 Region 末尾）。
    fn index_upper_bound(&self, index: u64) -> Result<[u8; 17], LogStoreError> {
        let mut key = [0u8; 17];
        match index.checked_add(1) {
            Some(next) => {
                key[..9].copy_from_slice(&self.region_prefix());
                key[9..].copy_from_slice(&next.to_be_bytes());
            }
            None => key[..9].copy_from_slice(&self.region_upper_bound()?),
        }
        Ok(key)
    }

    /// 点查一个 meta CF 元数据并解码；不存在返回 None（ADR-021 §5）。
    fn read_meta<T: DeserializeOwned>(&self, meta_type: u8) -> Result<Option<T>, LogStoreError> {
        let key = meta_key(self.region_id, meta_type);
        let value = self.db.get_pinned_cf(META_CF, &key)?;
        match value {
            Some(bytes) => Some(decode_value(bytes.as_ref())).transpose(),
            None => Ok(None),
        }
    }

    /// 同步写一个 meta CF 元数据；None 表示删除，不是跳过（ADR-021 §5）。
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
                batch.put_cf(self.db.cf(META_CF)?, key, encoded);
            }
            None => {
                batch.delete_cf(self.db.cf(META_CF)?, key);
            }
        }
        self.db.write(batch)?;
        Ok(())
    }

    /// 定位本 Region 在 log CF 的末条 entry；无日志时返回 None。
    /// 反向 seek 从本前缀内最大可能 key 开始，首条结果不在前缀内即视为空。
    fn last_entry(&self) -> Result<Option<Entry>, LogStoreError> {
        let mut seek = [0xffu8; 17];
        seek[..9].copy_from_slice(&self.region_prefix());
        let mut iterator = self.db.iterator_cf(
            LOG_CF,
            ReadOptions::default(),
            IteratorMode::From(&seek, Direction::Reverse),
        )?;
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
                self.db.cf(LOG_CF)?,
                log_key(self.region_id, entry.log_id.index),
                encoded,
            );
        }
        self.db.write(batch)?;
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
            Bound::Excluded(&index) => self.index_upper_bound(index).map_err(read_logs_ctx)?,
            Bound::Unbounded => log_key(self.region_id, 0),
        };
        let upper: [u8; 17] = match range.end_bound() {
            Bound::Included(&index) => self.index_upper_bound(index).map_err(read_logs_ctx)?,
            Bound::Excluded(&index) => log_key(self.region_id, index),
            Bound::Unbounded => {
                let mut bound = [0u8; 17];
                bound[..9].copy_from_slice(&self.region_upper_bound().map_err(read_logs_ctx)?);
                bound
            }
        };

        let mut read = ReadOptions::default();
        read.set_iterate_lower_bound(lower);
        read.set_iterate_upper_bound(upper);
        let iterator = self
            .db
            .iterator_cf(LOG_CF, read, IteratorMode::Start)
            .map_err(LogStoreError::from)
            .map_err(read_logs_ctx)?;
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

        // callback 时已落盘；成功/失败都恰好完成一次（ADR-021 §7）。
        match self.write_entries(&entries) {
            Ok(()) => {
                callback.log_io_completed(Ok(()));
                Ok(())
            }
            Err(error) => {
                // 错误文本复制供回执与返回值共用；回执通道是 openraft 的 io 契约。
                let message = format!("append log entries: {error}");
                callback.log_io_completed(Err(std::io::Error::other(message.clone())));
                Err(write_logs_ctx(error))
            }
        }
    }

    async fn truncate(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        // 删除冲突后缀 [index, +∞)，上界用 region 后继回避 u64::MAX 哨兵问题。
        (|| -> Result<(), LogStoreError> {
            let upper = self.region_upper_bound()?;
            let mut batch = WriteBatch::default();
            batch.delete_range_cf(
                self.db.cf(LOG_CF)?,
                log_key(self.region_id, log_id.index).as_slice(),
                upper.as_slice(),
            );
            self.db.write(batch)?;
            Ok(())
        })()
        .map_err(write_logs_ctx)
    }

    async fn purge(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        // 前缀删除与 LastPurged 更新放同一 batch 原子提交（ADR-021 §6）。
        (|| -> Result<(), LogStoreError> {
            let encoded = encode_value(&log_id)?;
            let upper = self.index_upper_bound(log_id.index)?;
            let mut batch = WriteBatch::default();
            batch.delete_range_cf(self.db.cf(LOG_CF)?, log_key(self.region_id, 0), upper);
            batch.put_cf(
                self.db.cf(META_CF)?,
                meta_key(self.region_id, META_LAST_PURGED),
                encoded,
            );
            self.db.write(batch)?;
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
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU32, Ordering};

    use openraft::{CommittedLeaderId, EntryPayload};

    use super::super::rocksdb::SharedStorage;
    use super::*;

    static DIR_COUNTER: AtomicU32 = AtomicU32::new(0);

    fn unique_dir(tag: &str) -> PathBuf {
        let id = DIR_COUNTER.fetch_add(1, Ordering::SeqCst);
        std::env::temp_dir().join(format!(
            "kubemeta-log-store-{}-{id}-{tag}",
            std::process::id()
        ))
    }

    fn entry(index: u64) -> Entry {
        Entry {
            log_id: LogId::new(CommittedLeaderId::new(1, 1), index),
            payload: EntryPayload::Blank,
        }
    }

    #[tokio::test]
    async fn test_max_region_range_operations_return_storage_error() {
        let path = unique_dir("max-region");
        let storage = SharedStorage::open(&path).unwrap();
        let mut store = storage.log_store(u64::MAX);

        let read_error = store.try_get_log_entries(..).await.unwrap_err();
        assert!(read_error.into_io().is_some());

        let truncate_error = store.truncate(entry(1).log_id).await.unwrap_err();
        assert!(truncate_error.into_io().is_some());

        drop(store);
        drop(storage);
        std::fs::remove_dir_all(path).unwrap();
    }

    /// 同一 SharedStorage 句柄构造两个 Region store：共享同一 DB 且 key-space 隔离；
    /// 一侧 purge 不影响另一侧（ADR-027 检查点 2）。
    #[tokio::test]
    async fn test_shared_storage_regions_isolated() {
        let path = unique_dir("shared");
        let storage = SharedStorage::open(&path).unwrap();
        let mut first = storage.log_store(1);
        let mut adjacent = storage.log_store(2);

        first.write_entries(&[entry(1), entry(2)]).unwrap();
        adjacent.write_entries(&[entry(1)]).unwrap();

        assert_eq!(first.try_get_log_entries(..).await.unwrap().len(), 2);
        assert_eq!(adjacent.try_get_log_entries(..).await.unwrap().len(), 1);

        first.purge(entry(2).log_id).await.unwrap();
        assert!(first.try_get_log_entries(..).await.unwrap().is_empty());
        assert_eq!(adjacent.try_get_log_entries(..).await.unwrap().len(), 1);

        drop(first);
        drop(adjacent);
        drop(storage);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn test_max_log_index_preserves_adjacent_region() {
        let path = unique_dir("max-index");
        let storage = SharedStorage::open(&path).unwrap();
        let mut first = storage.log_store(1);
        let mut adjacent = storage.log_store(2);
        first.write_entries(&[entry(u64::MAX)]).unwrap();
        adjacent.write_entries(&[entry(0)]).unwrap();

        first.purge(entry(u64::MAX).log_id).await.unwrap();

        assert!(first.try_get_log_entries(..).await.unwrap().is_empty());
        let remaining = adjacent.try_get_log_entries(..).await.unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].log_id.index, 0);

        drop(first);
        drop(adjacent);
        drop(storage);
        std::fs::remove_dir_all(path).unwrap();
    }
}
