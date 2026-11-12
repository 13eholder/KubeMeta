use bincode::error::DecodeError;
use kubemeta_rocksdb::WriteBatch;

use crate::bootstrap::load_meta;
use crate::storage::{META_CF, META_STORE_KEY, SharedStorage};

fn storage() -> SharedStorage {
    SharedStorage::open(&crate::node::test_support::unique_dir("raft-log-store")).unwrap()
}

#[test]
fn test_corrupt_metadata_is_not_empty() {
    let storage = storage();
    let mut batch = WriteBatch::default();
    batch.put_cf(storage.db().column_family(META_CF), META_STORE_KEY, [0xfb]);
    storage.db().write_sync(batch).unwrap();
    let error = match load_meta(&storage) {
        Ok(_) => panic!("corrupt metadata must not load"),
        Err(error) => error,
    };
    assert!(
        error.downcast_ref::<DecodeError>().is_some(),
        "unexpected load_meta error: {error:#}"
    );
}
