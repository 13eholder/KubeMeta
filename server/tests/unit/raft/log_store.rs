use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use openraft::storage::RaftLogStorageExt;
use openraft::{CommittedLeaderId, EntryPayload};

use super::*;

static DIR_COUNTER: AtomicU32 = AtomicU32::new(0);

/// 落盘回调必须完成；用超时把回调缺失变成失败而非挂起。
const APPEND_TIMEOUT: Duration = Duration::from_secs(10);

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

/// 同一 SharedStorage 句柄构造两个 Region store：共享同一 DB 且 key-space 隔离；
/// 一侧 purge 不影响另一侧。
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
async fn test_max_log_index_purge() {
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

/// append 的真实落盘回调路径：非空批次与空 entries 快速分支都完成回调并返回，
/// 返回后批次可读；回调缺失会表现为超时失败。
#[tokio::test]
async fn test_append_completion_paths() {
    let path = unique_dir("append");
    let storage = SharedStorage::open(&path).unwrap();
    let mut store = storage.log_store(1);

    tokio::time::timeout(APPEND_TIMEOUT, store.blocking_append([entry(1)]))
        .await
        .expect("append must complete its log io callback")
        .unwrap();
    assert_eq!(store.try_get_log_entries(..).await.unwrap().len(), 1);

    tokio::time::timeout(APPEND_TIMEOUT, store.blocking_append(Vec::<Entry>::new()))
        .await
        .expect("empty append must complete its log io callback")
        .unwrap();
    assert_eq!(store.try_get_log_entries(..).await.unwrap().len(), 1);

    drop(store);
    drop(storage);
    std::fs::remove_dir_all(path).unwrap();
}
