//! 节点级共享 RocksDB 薄封装与共享句柄（ADR-021 §8、ADR-028 §7）。
//!
//! [`RocksDb`] 只负责打开数据库、持有固定 CF 与统一持久写策略；不解释 Vote、
//! Committed、Region 或日志边界，key 编码与 Raft 语义归 RaftLogStore。
//! 固定 CF 缺失属于装配不变量破坏，直接 fail-fast。
//!
//! [`SharedStorage`] 是必须保留的节点级共享句柄：一节点一个 DB，各 Region 的
//! RaftLogStore 从同一句柄创建，不重复打开数据库。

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

pub(crate) struct RocksDb {
    db: DB,
    /// 持久化写策略：sync=true，所有经本封装的写入统一走它。
    sync_write: WriteOptions,
}

impl RocksDb {
    /// 打开（或创建）数据库与固定 CF；default/meta/log 均显式使用 LZ4，
    /// 避免 rust-rocksdb wrapper 与底层 C++ 默认值差异改变实际磁盘配置。
    pub(super) fn open(path: &Path) -> Result<Self, rust_rocksdb::Error> {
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

    /// 固定 CF 在 open 时创建；缺失说明内部装配不变量已破坏。
    pub(super) fn cf(&self, name: &'static str) -> &ColumnFamily {
        self.db
            .cf_handle(name)
            .unwrap_or_else(|| panic!("fixed column family must exist: {name}"))
    }

    /// 统一持久批量写入：WriteBatch 原子提交且同步落盘（ADR-021 §7）。
    pub(super) fn write(&self, batch: WriteBatch) -> Result<(), rust_rocksdb::Error> {
        self.db.write_opt(batch, &self.sync_write)
    }

    /// 指定 CF 的 pinned 点查；调用方直接借用 value 解码，避免中间拷贝。
    pub(super) fn get_pinned_cf(
        &self,
        cf: &'static str,
        key: &[u8],
    ) -> Result<Option<DBPinnableSlice<'_>>, rust_rocksdb::Error> {
        self.db.get_pinned_cf(self.cf(cf), key)
    }

    /// 指定 CF 的迭代；调用方在同步范围内消费完毕，不跨 await 持有。
    pub(super) fn iterator_cf(
        &self,
        cf: &'static str,
        options: ReadOptions,
        mode: IteratorMode<'_>,
    ) -> DbIterator<'_> {
        DbIterator {
            inner: self.db.iterator_cf_opt(self.cf(cf), options, mode),
        }
    }
}

/// RocksDB 迭代器包装；key/value 以 owned 字节返回。
pub(crate) struct DbIterator<'a> {
    inner: DBIteratorWithThreadMode<'a, DB>,
}

impl Iterator for DbIterator<'_> {
    type Item = Result<(Box<[u8]>, Box<[u8]>), rust_rocksdb::Error>;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next()
    }
}

/// 节点级不透明共享存储句柄：NodeStorage 必须持有，
/// 近期各 Region 的 RaftLogStore 均从此句柄创建，复用同一 DB 实例。
#[derive(Clone)]
pub(crate) struct SharedStorage {
    db: Arc<RocksDb>,
}

impl SharedStorage {
    /// 节点装配边界擦除具体引擎类型；RocksDb/LogStore 内部仍保留原始 source。
    pub(crate) fn open(path: &Path) -> anyhow::Result<Self> {
        Ok(Self {
            db: Arc::new(RocksDb::open(path)?),
        })
    }

    /// 从同一 DB 创建 Region 日志存储；不打开第二个数据库实例。
    pub(crate) fn log_store(&self, region_id: u64) -> RaftLogStore {
        assert_ne!(
            region_id,
            u64::MAX,
            "region id must have a key-space successor"
        );
        RaftLogStore::new(region_id, Arc::clone(&self.db))
    }
}
