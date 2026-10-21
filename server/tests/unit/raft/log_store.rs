use openraft::storage::{RaftLogStorage, RaftLogStorageExt};
use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId};

use super::SharedStorage;

fn storage() -> SharedStorage {
    SharedStorage::open(&crate::node::test_support::unique_dir("raft-log-store")).unwrap()
}

#[tokio::test]
async fn test_region_has_state_follows_persisted_log_and_purge() {
    let storage = storage();
    assert!(!storage.region_has_state(7).unwrap());

    let mut store = storage.log_store(7);
    store
        .blocking_append([Entry {
            log_id: LogId::new(CommittedLeaderId::new(1, 1), 0),
            payload: EntryPayload::Blank,
        }])
        .await
        .unwrap();
    assert!(storage.region_has_state(7).unwrap());

    store
        .purge(LogId::new(CommittedLeaderId::new(1, 1), 0))
        .await
        .unwrap();
    assert!(storage.region_has_state(7).unwrap());
}
