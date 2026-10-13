use std::path::Path;

pub use rust_rocksdb::{
    ColumnFamily, DBPinnableSlice, Direction, Error, IteratorMode, ReadOptions, WriteBatch,
};
use rust_rocksdb::{DB, DBCompressionType, Options, WriteOptions};

pub struct Db {
    db: DB,
    sync_write: WriteOptions,
}

impl Db {
    pub fn open(path: &Path, column_families: &[&'static str]) -> Result<Self, Error> {
        let mut db_options = Options::default();
        db_options.create_if_missing(true);
        db_options.create_missing_column_families(true);
        db_options.set_compression_type(DBCompressionType::None);

        let db = DB::open_cf(&db_options, path, column_families)?;

        let mut sync_write = WriteOptions::default();
        sync_write.set_sync(true);
        Ok(Self { db, sync_write })
    }

    pub fn column_family(&self, name: &'static str) -> &ColumnFamily {
        self.db
            .cf_handle(name)
            .unwrap_or_else(|| panic!("declared column family must exist: {name}"))
    }

    /// 统一持久批量写入：WriteBatch 原子提交且同步落盘。
    pub fn write_sync(&self, batch: WriteBatch) -> Result<(), Error> {
        self.db.write_opt(batch, &self.sync_write)
    }

    /// 指定 CF 的 pinned 点查；value 以借用切片返回，避免中间拷贝。
    pub fn get_pinned_cf<'a>(
        &'a self,
        column_family: &ColumnFamily,
        key: &[u8],
    ) -> Result<Option<DBPinnableSlice<'a>>, Error> {
        self.db.get_pinned_cf(column_family, key)
    }

    /// 指定 CF 的迭代；key/value 以 owned 字节返回，迭代器不跨 await 持有。
    pub fn iterator_cf<'a>(
        &'a self,
        column_family: &ColumnFamily,
        options: ReadOptions,
        mode: IteratorMode<'a>,
    ) -> impl Iterator<Item = Result<(Box<[u8]>, Box<[u8]>), Error>> + 'a {
        self.db.iterator_cf_opt(column_family, options, mode)
    }
}
