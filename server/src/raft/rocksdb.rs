//! 节点级共享 RocksDB 薄封装与共享句柄（ADR-021 §8、ADR-027 §1）。
//!
//! [`RocksDb`] 只负责打开数据库、持有固定 CF 与统一持久写策略，全部失败以局部
//! [`DbError`] 暴露，不泄漏 rust-rocksdb 错误或迭代器类型；不解释 Vote、
//! Committed、Region 或日志边界，key 编码与 Raft 语义归 RaftLogStore。
//!
//! [`SharedStorage`] 是节点级不透明共享句柄：一节点一个 DB，各 Region 的
//! RaftLogStore 从同一句柄创建（ADR-014/021），不重复打开数据库。

use std::path::Path;
use std::sync::Arc;

use rust_rocksdb::{
    ColumnFamily, ColumnFamilyDescriptor, DB, DBCompressionType, DBIteratorWithThreadMode,
    DBPinnableSlice, IteratorMode, Options, ReadOptions, WriteBatch, WriteOptions,
};

use super::log_store::RaftLogStore;

/// 固定 CF：`default` 保留不承载业务数据，`meta` 存 Raft 元数据，`log` 存日志条目。
pub(crate) const META_CF: &str = "meta";
pub(crate) const LOG_CF: &str = "log";

/// 存储局部错误（ADR-027 §1）：底层引擎错误与封装自身可判定的句柄错误。
/// 不依赖 OpenRaft、ServerError 或 anyhow。
#[derive(Debug, thiserror::Error)]
pub(crate) enum DbError {
    #[error(transparent)]
    Engine(#[from] rust_rocksdb::Error),
    #[error("fixed column family does not exist: {0}")]
    MissingColumnFamily(&'static str),
}

pub(crate) struct RocksDb {
    db: DB,
    /// 持久化写策略：sync=true，所有经本封装的写入统一走它。
    sync_write: WriteOptions,
}

impl RocksDb {
    /// 打开（或创建）数据库与固定 CF；default/meta/log 均显式使用 LZ4，
    /// 避免 rust-rocksdb wrapper 与底层 C++ 默认值差异改变实际磁盘配置。
    pub(super) fn open(path: &Path) -> Result<Self, DbError> {
        let mut options = Options::default();
        options.create_if_missing(true);
        options.create_missing_column_families(true);
        options.set_compression_type(DBCompressionType::Lz4);

        let mut meta = Options::default();
        meta.set_compression_type(DBCompressionType::Lz4);
        let mut log = Options::default();
        log.set_compression_type(DBCompressionType::Lz4);

        let cfs = vec![
            ColumnFamilyDescriptor::new(META_CF, meta),
            ColumnFamilyDescriptor::new(LOG_CF, log),
        ];
        let db = DB::open_cf_descriptors(&options, path, cfs)?;

        let mut sync_write = WriteOptions::default();
        sync_write.set_sync(true);
        Ok(Self { db, sync_write })
    }

    /// 固定 CF 句柄；打开时已创建，缺失返回 DbError 而不是 panic。
    pub(super) fn cf(&self, name: &'static str) -> Result<&ColumnFamily, DbError> {
        self.db
            .cf_handle(name)
            .ok_or(DbError::MissingColumnFamily(name))
    }

    /// 统一持久批量写入：WriteBatch 原子提交且同步落盘（ADR-021 §7）。
    pub(super) fn write(&self, batch: WriteBatch) -> Result<(), DbError> {
        self.db
            .write_opt(batch, &self.sync_write)
            .map_err(DbError::from)
    }

    /// 指定 CF 的 pinned 点查；调用方直接借用 value 解码，避免中间拷贝。
    pub(super) fn get_pinned_cf(
        &self,
        cf: &'static str,
        key: &[u8],
    ) -> Result<Option<DBPinnableSlice<'_>>, DbError> {
        self.db
            .get_pinned_cf(self.cf(cf)?, key)
            .map_err(DbError::from)
    }

    /// 指定 CF 的迭代；错误统一为 DbError，不泄漏 rust-rocksdb 错误类型。
    /// 调用方在同步范围内消费完毕，不跨 await 持有。
    pub(super) fn iterator_cf(
        &self,
        cf: &'static str,
        options: ReadOptions,
        mode: IteratorMode<'_>,
    ) -> Result<DbIterator<'_>, DbError> {
        Ok(DbIterator {
            inner: self.db.iterator_cf_opt(self.cf(cf)?, options, mode),
        })
    }
}

/// RocksDB 迭代器的错误收敛包装；key/value 以 owned 字节返回。
pub(crate) struct DbIterator<'a> {
    inner: DBIteratorWithThreadMode<'a, DB>,
}

impl Iterator for DbIterator<'_> {
    type Item = Result<(Box<[u8]>, Box<[u8]>), DbError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next().map(|item| item.map_err(DbError::Engine))
    }
}

/// 节点级不透明共享存储句柄（ADR-027 §1）：NodeStorage 持有，
/// 各 Region 的 RaftLogStore 均从此句柄创建，复用同一 DB 实例。
#[derive(Clone)]
pub(crate) struct SharedStorage {
    db: Arc<RocksDb>,
}

impl SharedStorage {
    /// 打开（或创建）节点数据库；这是 bootstrap 的 StorageOpened 边界。
    pub(crate) fn open(path: &Path) -> Result<Self, DbError> {
        Ok(Self {
            db: Arc::new(RocksDb::open(path)?),
        })
    }

    /// 从同一 DB 创建 Region 日志存储；不打开第二个数据库实例。
    pub(crate) fn log_store(&self, region_id: u64) -> RaftLogStore {
        RaftLogStore::new(region_id, Arc::clone(&self.db))
    }
}
