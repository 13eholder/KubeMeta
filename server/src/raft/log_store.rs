//! RaftLogStore：Region 命名空间内的 Raft 日志与元数据存储。
//!
//! 持 region_id 与共享 [`RocksDb`]，按 ADR-021 的 meta/log CF 与 Region 优先 key 布局
//! 落盘；value 用 bincode 编码（ADR-024）。openraft 对同一存储实例的调用在内部
//! 单协程定序，本实现直接同步调用 RocksDB，不加执行环境（ADR-025 §6）。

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
use super::rocksdb::{LOG_CF, META_CF, RocksDb};

/// key 根命名空间（ADR-021 §2，冻结）。
const RAFT_NS: u8 = 0x01;
/// meta_type 编号；RegionMeta 排在其他元数据之前，本轮预留不写。
const META_VOTE: u8 = 0x02;
const META_COMMITTED: u8 = 0x03;
const META_LAST_PURGED: u8 = 0x04;

type Entry = <TypeConfig as openraft::RaftTypeConfig>::Entry;
type NodeId = <TypeConfig as openraft::RaftTypeConfig>::NodeId;

/// 仅承担 RaftLogStorage/RaftLogReader 适配的角色（ADR-023 §6）。
/// 覆盖日志与元数据的 Region 级访问设施（RegionStorage）随状态机轮确定是否分离。
#[derive(Clone)]
pub(crate) struct RaftLogStore {
    region_id: u64,
    db: Arc<RocksDb>,
}

fn read_vote_ctx(error: std::io::Error) -> StorageError<NodeId> {
    StorageIOError::read_vote(&error).into()
}

fn write_vote_ctx(error: std::io::Error) -> StorageError<NodeId> {
    StorageIOError::write_vote(&error).into()
}

fn read_logs_ctx(error: std::io::Error) -> StorageError<NodeId> {
    StorageIOError::read_logs(&error).into()
}

fn write_logs_ctx(error: std::io::Error) -> StorageError<NodeId> {
    StorageIOError::write_logs(&error).into()
}

impl RaftLogStore {
    pub(crate) fn new(region_id: u64, db: Arc<RocksDb>) -> Self {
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
    fn region_upper_bound(&self) -> Result<[u8; 9], std::io::Error> {
        let next = self.region_id.checked_add(1).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "region id must have a key-space successor",
            )
        })?;
        let mut prefix = [0u8; 9];
        prefix[0] = RAFT_NS;
        prefix[1..].copy_from_slice(&next.to_be_bytes());
        Ok(prefix)
    }

    /// log_index 的后继 key：`index+1`；溢出时用 region 后继（等价删到本 Region 末尾）。
    fn index_upper_bound(&self, index: u64) -> Result<[u8; 17], std::io::Error> {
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
    /// 错误保持 io 语义，由调用方映射到对应的 StorageError 上下文。
    fn read_meta<T: DeserializeOwned>(&self, meta_type: u8) -> Result<Option<T>, std::io::Error> {
        let key = meta_key(self.region_id, meta_type);
        let value = self
            .db
            .get_pinned_cf(META_CF, &key)
            .map_err(std::io::Error::other)?;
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
    ) -> Result<(), std::io::Error> {
        let key = meta_key(self.region_id, meta_type);
        let mut batch = WriteBatch::default();
        match value {
            Some(value) => {
                let encoded = encode_value(value)?;
                batch.put_cf(self.db.cf(META_CF), key, encoded);
            }
            None => batch.delete_cf(self.db.cf(META_CF), key),
        }
        self.db.write(batch).map_err(std::io::Error::other)
    }

    /// 定位本 Region 在 log CF 的末条 entry；无日志时返回 None。
    /// 反向 seek 从本前缀内最大可能 key 开始，首条结果不在前缀内即视为空。
    fn last_entry(&self) -> Result<Option<Entry>, std::io::Error> {
        let mut seek = [0xffu8; 17];
        seek[..9].copy_from_slice(&self.region_prefix());
        let mut iterator = self.db.iterator_cf(
            LOG_CF,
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
            Some(Err(error)) => Err(std::io::Error::other(error)),
            None => Ok(None),
        }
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
        let iterator = self.db.iterator_cf(LOG_CF, read, IteratorMode::Start);

        let mut entries = Vec::new();
        for item in iterator {
            let (_key, value) = item.map_err(std::io::Error::other).map_err(read_logs_ctx)?;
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

        let result = (|| -> Result<(), std::io::Error> {
            let mut batch = WriteBatch::default();
            for entry in &entries {
                let encoded = encode_value(entry)?;
                batch.put_cf(
                    self.db.cf(LOG_CF),
                    log_key(self.region_id, entry.log_id.index),
                    encoded,
                );
            }
            self.db.write(batch).map_err(std::io::Error::other)
        })();

        match result {
            Ok(()) => {
                // callback 时已落盘；成功恰好完成一次（ADR-021 §7）。
                callback.log_io_completed(Ok(()));
                Ok(())
            }
            Err(error) => {
                // 失败也恰好完成一次 callback；错误文本复制供回执与返回值共用。
                let message = format!("append log entries: {error}");
                callback.log_io_completed(Err(std::io::Error::other(message.clone())));
                Err(StorageIOError::write_logs(&std::io::Error::other(message)).into())
            }
        }
    }

    async fn truncate(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        // 删除冲突后缀 [index, +∞)，上界用 region 后继回避 u64::MAX 哨兵问题。
        let upper = self.region_upper_bound().map_err(write_logs_ctx)?;
        let mut batch = WriteBatch::default();
        batch.delete_range_cf(
            self.db.cf(LOG_CF),
            log_key(self.region_id, log_id.index).as_slice(),
            upper.as_slice(),
        );
        self.db
            .write(batch)
            .map_err(std::io::Error::other)
            .map_err(write_logs_ctx)
    }

    async fn purge(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        // 前缀删除与 LastPurged 更新放同一 batch 原子提交（ADR-021 §6）。
        let encoded = encode_value(&log_id).map_err(write_logs_ctx)?;
        let upper = self
            .index_upper_bound(log_id.index)
            .map_err(write_logs_ctx)?;
        let mut batch = WriteBatch::default();
        batch.delete_range_cf(self.db.cf(LOG_CF), log_key(self.region_id, 0), upper);
        batch.put_cf(
            self.db.cf(META_CF),
            meta_key(self.region_id, META_LAST_PURGED),
            encoded,
        );
        self.db
            .write(batch)
            .map_err(std::io::Error::other)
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

/// meta CF key：`RAFT_NS | region_id | meta_type`。
fn meta_key(region_id: u64, meta_type: u8) -> [u8; 10] {
    let mut key = [0u8; 10];
    key[0] = RAFT_NS;
    key[1..9].copy_from_slice(&region_id.to_be_bytes());
    key[9] = meta_type;
    key
}

fn encode_value<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>, std::io::Error> {
    bincode::serde::encode_to_vec(value, standard()).map_err(std::io::Error::other)
}

fn decode_value<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, std::io::Error> {
    let (value, consumed) =
        bincode::serde::decode_from_slice(bytes, standard()).map_err(std::io::Error::other)?;
    if consumed != bytes.len() {
        return Err(std::io::Error::other("encoded value has trailing bytes"));
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU32, Ordering};

    use openraft::{CommittedLeaderId, EntryPayload};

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
        let db = Arc::new(RocksDb::open(&path).unwrap());
        let mut store = RaftLogStore::new(u64::MAX, Arc::clone(&db));

        let read_error = store.try_get_log_entries(..).await.unwrap_err();
        assert!(read_error.into_io().is_some());

        let truncate_error = store.truncate(entry(1).log_id).await.unwrap_err();
        assert!(truncate_error.into_io().is_some());

        drop(store);
        drop(db);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn test_max_log_index_preserves_adjacent_region() {
        let path = unique_dir("max-index");
        let db = Arc::new(RocksDb::open(&path).unwrap());
        let mut first = RaftLogStore::new(1, Arc::clone(&db));
        let mut adjacent = RaftLogStore::new(2, Arc::clone(&db));
        let mut batch = WriteBatch::default();
        batch.put_cf(
            db.cf(LOG_CF),
            log_key(1, u64::MAX),
            encode_value(&entry(u64::MAX)).unwrap(),
        );
        batch.put_cf(
            db.cf(LOG_CF),
            log_key(2, 0),
            encode_value(&entry(0)).unwrap(),
        );
        db.write(batch).unwrap();

        first.purge(entry(u64::MAX).log_id).await.unwrap();

        assert!(first.try_get_log_entries(..).await.unwrap().is_empty());
        let remaining = adjacent.try_get_log_entries(..).await.unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].log_id.index, 0);

        drop(first);
        drop(adjacent);
        drop(db);
        std::fs::remove_dir_all(path).unwrap();
    }
}
