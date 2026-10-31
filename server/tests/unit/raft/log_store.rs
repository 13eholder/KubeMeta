use openraft::storage::{RaftLogStorage, RaftLogStorageExt};
use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId};

use super::*;
use crate::command::{Interval, Peer, Region, RegionEpoch};

fn storage() -> SharedStorage {
    SharedStorage::open(&crate::node::test_support::unique_dir("raft-log-store")).unwrap()
}

fn meta() -> StoreMeta {
    let mut meta = StoreMeta::new(71, 5);
    meta.add_region(Region {
        region_id: 7,
        range: Interval {
            start_key: bytes::Bytes::from_static(b"/registry/"),
            end_key: bytes::Bytes::from_static(b"/registry0"),
        },
        epoch: RegionEpoch::default(),
        peers: vec![Peer {
            peer_id: 11,
            store_id: 5,
        }],
    });
    meta
}

fn assert_missing_identity(storage: &SharedStorage) {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| storage.load_meta()));
    assert!(
        result.is_err(),
        "persisted data without its required identity must fail fast"
    );
}

#[test]
fn test_region_metadata_requires_store_identity() {
    let storage = storage();
    storage.persist_regions(meta().regions()).unwrap();
    assert_missing_identity(&storage);
}

#[tokio::test]
async fn test_raft_inventory_requires_store_identity() {
    for log_only in [false, true] {
        let storage = storage();
        let mut store = storage.log_store(9);
        if log_only {
            store
                .blocking_append([Entry {
                    log_id: LogId::new(CommittedLeaderId::new(1, 11), 0),
                    payload: EntryPayload::Blank,
                }])
                .await
                .unwrap();
        } else {
            store.save_vote(&Vote::new(1, 11)).await.unwrap();
        }
        assert_missing_identity(&storage);
    }
}

#[tokio::test]
async fn test_raft_inventory_requires_described_regions() {
    let storage = storage();
    storage.persist_identity(71, 5).unwrap();
    storage.persist_regions(meta().regions()).unwrap();
    for region_id in [7, 9] {
        storage
            .log_store(region_id)
            .blocking_append([Entry {
                log_id: LogId::new(CommittedLeaderId::new(1, 11), 0),
                payload: EntryPayload::Blank,
            }])
            .await
            .unwrap();
    }
    assert_missing_identity(&storage);
}

#[test]
fn test_corrupt_metadata_is_not_empty() {
    let storage = storage();
    let mut batch = WriteBatch::default();
    batch.put_cf(storage.db.column_family(META_CF), IDENTITY_KEY, [0xfb]);
    storage.db.write_sync(batch).unwrap();
    assert!(matches!(storage.load_meta(), Err(LogStoreError::Decode(_))));

    let mut bytes = encode_value(&(71u64, 5u64)).unwrap();
    bytes.push(0);
    let mut batch = WriteBatch::default();
    batch.put_cf(storage.db.column_family(META_CF), IDENTITY_KEY, bytes);
    storage.db.write_sync(batch).unwrap();
    assert!(matches!(
        storage.load_meta(),
        Err(LogStoreError::TrailingBytes)
    ));
}
