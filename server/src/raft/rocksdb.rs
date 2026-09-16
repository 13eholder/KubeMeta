//! 共享 RocksDB 薄封装（ADR-021 §8）。
//!
//! 只负责打开数据库、持有固定 CF 与统一持久写策略；不解释 Vote、
//! Committed、Region 或日志边界，key 编码与 Raft 语义归 RaftLogStore。

use std::path::Path;

use rust_rocksdb::{
    ColumnFamily, ColumnFamilyDescriptor, DB, DBCompressionType, DBIteratorWithThreadMode,
    DBPinnableSlice, IteratorMode, Options, ReadOptions, WriteBatch, WriteOptions,
};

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
    pub(crate) fn open(path: &Path) -> Result<Self, rust_rocksdb::Error> {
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

    /// 固定 CF 句柄；打开时已创建，缺失属于封装内部错误。
    pub(crate) fn cf(&self, name: &str) -> &ColumnFamily {
        self.db
            .cf_handle(name)
            .unwrap_or_else(|| panic!("fixed column family must exist: {name}"))
    }

    /// 统一持久批量写入：WriteBatch 原子提交且同步落盘（ADR-021 §7）。
    pub(crate) fn write(&self, batch: WriteBatch) -> Result<(), rust_rocksdb::Error> {
        self.db.write_opt(batch, &self.sync_write)
    }

    /// 指定 CF 的 pinned 点查；调用方直接借用 value 解码，避免中间拷贝。
    pub(crate) fn get_pinned_cf(
        &self,
        cf: &str,
        key: &[u8],
    ) -> Result<Option<DBPinnableSlice<'_>>, rust_rocksdb::Error> {
        self.db.get_pinned_cf(self.cf(cf), key)
    }

    /// 指定 CF 的有界迭代；调用方在同步范围内消费完毕，不跨 await 持有。
    pub(crate) fn iterator_cf(
        &self,
        cf: &str,
        options: ReadOptions,
        mode: IteratorMode<'_>,
    ) -> DBIteratorWithThreadMode<'_, DB> {
        self.db.iterator_cf_opt(self.cf(cf), options, mode)
    }
}
