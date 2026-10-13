//! `Db` 打开、CF fail-fast 合同与读写迭代行为的真实临时库测试。

use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};

use kubemeta_rocksdb::{ColumnFamily, Db, IteratorMode, ReadOptions, WriteBatch};

static DIR_COUNTER: AtomicU32 = AtomicU32::new(0);

/// 测试临时目录 RAII 守卫：声明须先于 DB，Drop 按声明逆序在 DB 析构后删除
/// 目录；panic 展开同样执行清理。
struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(tag: &str) -> Self {
        let id = DIR_COUNTER.fetch_add(1, Ordering::SeqCst);
        Self {
            path: std::env::temp_dir().join(format!(
                "kubemeta-rocksdb-{}-{id}-{tag}",
                std::process::id()
            )),
        }
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn put(db: &Db, cf: &ColumnFamily, key: &[u8], value: &[u8]) {
    let mut batch = WriteBatch::default();
    batch.put_cf(cf, key, value);
    db.write_sync(batch).unwrap();
}

/// pinned 点查断言；`DBPinnableSlice` 带 Drop，其借用随本函数返回结束，
/// 不越过调用方后续对 `Db` 的使用。
fn assert_pinned(db: &Db, cf: &ColumnFamily, key: &[u8], expected: &[u8]) {
    let value = db.get_pinned_cf(cf, key).unwrap().unwrap();
    assert_eq!(value.as_ref(), expected);
}

fn forward_keys(db: &Db, cf: &ColumnFamily) -> Vec<Vec<u8>> {
    db.iterator_cf(cf, ReadOptions::default(), IteratorMode::Start)
        .map(|item| item.unwrap().0.to_vec())
        .collect()
}

/// 具名 CF 打开后各自可读写迭代且数据隔离。
#[test]
fn test_declared_cfs() {
    let dir = TempDir::new("declared");
    {
        let db = Db::open(&dir.path, &["first", "second"]).unwrap();
        let first = db.column_family("first");
        let second = db.column_family("second");

        put(&db, first, b"a", b"1");
        put(&db, second, b"a", b"2");

        assert_pinned(&db, first, b"a", b"1");
        assert_pinned(&db, second, b"a", b"2");
        assert_eq!(forward_keys(&db, first), [b"a".to_vec()]);
        assert_eq!(forward_keys(&db, second), [b"a".to_vec()]);
    }

    let db = Db::open(&dir.path, &["first", "second"]).unwrap();
    let first = db.column_family("first");
    let second = db.column_family("second");
    assert_pinned(&db, first, b"a", b"1");
    assert_pinned(&db, second, b"a", b"2");
}

/// 未声明 CF 的句柄查询 fail-fast，不返回可恢复错误。
#[test]
#[should_panic(expected = "declared column family must exist: undeclared")]
fn test_undeclared_cf_handle() {
    let dir = TempDir::new("missing-cf");
    let db = Db::open(&dir.path, &["declared"]).unwrap();
    let _ = db.column_family("undeclared");
}
