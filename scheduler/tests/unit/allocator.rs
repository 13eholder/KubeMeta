use std::fs;
use std::future::Future;
use std::num::{NonZeroU32, NonZeroU64};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::task::{Context, Poll, Waker};

use super::*;
use crate::config::Config;
use crate::error::{FatalState, HardStateOperation, MetaStoreError};

const CLUSTER: u64 = 7;
const ADVERTISE: &str = "http://scheduler:2379";

static DIR_COUNTER: AtomicU32 = AtomicU32::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(tag: &str) -> Self {
        let id = DIR_COUNTER.fetch_add(1, Ordering::SeqCst);
        let path = std::env::temp_dir().join(format!(
            "kubemeta-scheduler-allocator-{}-{id}-{tag}",
            std::process::id()
        ));
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn config(dir: &Path) -> Config {
    Config::new(
        CLUSTER,
        "127.0.0.1:0".parse().unwrap(),
        ADVERTISE,
        dir.to_path_buf(),
        1_000,
    )
    .unwrap()
}

fn meta(value: u64) -> MetaId {
    MetaId::try_from(value).unwrap()
}

fn count(value: u32) -> NonZeroU32 {
    NonZeroU32::new(value).unwrap()
}

fn id_window(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).unwrap()
}

async fn open_metadata(dir: &Path, fatal: Arc<FatalState>) -> (Arc<Metadata>, AllocatorRecord) {
    let (metadata, persisted, _tso) = Metadata::open(&config(dir), fatal).await.unwrap();
    (metadata, persisted)
}

async fn open(dir: &Path, window: NonZeroU64) -> (Arc<Metadata>, Arc<Allocator>) {
    let (metadata, persisted) = open_metadata(dir, FatalState::new()).await;
    let allocator = Allocator::new(Arc::clone(&metadata), persisted, window);
    (metadata, allocator.unwrap())
}

async fn open_with_record(
    dir: &Path,
    record: AllocatorRecord,
    window: NonZeroU64,
) -> (Arc<Metadata>, Arc<Allocator>) {
    let (metadata, _initial) = open_metadata(dir, FatalState::new()).await;
    metadata.persist_allocator(record).await.unwrap();
    let allocator = Allocator::new(Arc::clone(&metadata), record, window);
    (metadata, allocator.unwrap())
}

async fn reopen(
    dir: &Path,
    window: NonZeroU64,
) -> (Arc<Metadata>, Arc<Allocator>, AllocatorRecord) {
    let (metadata, persisted) = open_metadata(dir, FatalState::new()).await;
    let allocator = Allocator::new(Arc::clone(&metadata), persisted, window);
    (metadata, allocator.unwrap(), persisted)
}

async fn wait_for_idle(allocator: &Arc<Allocator>) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while Arc::strong_count(allocator) != 1 {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("allocator commit task did not finish");
}

async fn close(metadata: Arc<Metadata>, allocator: Arc<Allocator>) {
    wait_for_idle(&allocator).await;
    drop(allocator);
    drop(metadata);
}

async fn wait_for_issued(allocator: &Allocator, id: u64) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while allocator.require_issued(meta(id)).is_err() {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("metadata id {id} was not issued"));
}

fn poll_once<F: Future>(future: &mut Pin<&mut F>) -> Poll<F::Output> {
    let mut context = Context::from_waker(Waker::noop());
    future.as_mut().poll(&mut context)
}

#[tokio::test]
async fn test_new_recovers_frontier_and_window() {
    let dir = TempDir::new("new-recovers");
    let record = AllocatorRecord {
        issued_end: 5,
        reserved_end: 12,
    };
    let (metadata, allocator) = open_with_record(dir.path(), record, id_window(4)).await;

    let range = allocator.allocate(count(3)).await.unwrap();
    assert_eq!((range.first().get(), range.count().get()), (5, 3));
    let range = allocator.allocate(count(3)).await.unwrap();
    assert_eq!((range.first().get(), range.count().get()), (8, 3));
    let range = allocator.allocate(count(3)).await.unwrap();
    assert_eq!((range.first().get(), range.count().get()), (11, 3));
    close(metadata, allocator).await;

    let (metadata, allocator, persisted) = reopen(dir.path(), id_window(4)).await;
    assert_eq!(
        persisted,
        AllocatorRecord {
            issued_end: 14,
            reserved_end: 15
        }
    );
    let range = allocator.allocate(count(1)).await.unwrap();
    assert_eq!((range.first().get(), range.count().get()), (14, 1));
    assert!(metadata.ensure_serving().is_ok());
}

#[tokio::test]
async fn test_new_rejects_invalid_records() {
    let dir = TempDir::new("new-invalid");
    let (metadata, _initial) = open_metadata(dir.path(), FatalState::new()).await;

    for (issued_end, reserved_end) in [(0, 0), (0, 5), (5, 4)] {
        let record = AllocatorRecord {
            issued_end,
            reserved_end,
        };
        let error = match Allocator::new(Arc::clone(&metadata), record, id_window(4)) {
            Err(error) => error,
            Ok(_) => panic!("expected corrupt state for {record:?}"),
        };
        assert!(
            error
                .to_string()
                .contains("1 <= issued_end <= reserved_end"),
            "{error}"
        );
    }

    let boundary = AllocatorRecord {
        issued_end: 1,
        reserved_end: u64::MAX,
    };
    let allocator = Allocator::new(Arc::clone(&metadata), boundary, id_window(4));
    let range = allocator.unwrap().allocate(count(2)).await.unwrap();
    assert_eq!(range.first().get(), 1);

    let exhausted = AllocatorRecord {
        issued_end: u64::MAX,
        reserved_end: u64::MAX,
    };
    let allocator = Allocator::new(Arc::clone(&metadata), exhausted, id_window(4));
    let error = allocator.unwrap().allocate(count(1)).await.unwrap_err();
    assert!(matches!(
        error,
        OperationError::Request(RequestError::IdExhausted)
    ));
}

#[tokio::test]
async fn test_allocation_persists_every_batch() {
    let dir = TempDir::new("batch-persist");
    let (metadata, allocator) = open(dir.path(), id_window(10)).await;

    let first = allocator.allocate(count(2)).await.unwrap();
    assert_eq!((first.first().get(), first.count().get()), (1, 2));
    close(metadata, allocator).await;

    let (metadata, allocator, persisted) = reopen(dir.path(), id_window(10)).await;
    assert_eq!(
        persisted,
        AllocatorRecord {
            issued_end: 3,
            reserved_end: 11
        }
    );

    let second = allocator.allocate(count(3)).await.unwrap();
    assert_eq!((second.first().get(), second.count().get()), (3, 3));
    close(metadata, allocator).await;

    let (_metadata, _allocator, persisted) = reopen(dir.path(), id_window(10)).await;
    assert_eq!(
        persisted,
        AllocatorRecord {
            issued_end: 6,
            reserved_end: 13
        }
    );
}

#[tokio::test]
async fn test_allocation_expands_and_saturates_reserved_end() {
    let dir = TempDir::new("reserve-window");
    let (metadata, allocator) = open(dir.path(), id_window(4)).await;

    let range = allocator.allocate(count(10)).await.unwrap();
    assert_eq!((range.first().get(), range.count().get()), (1, 10));
    close(metadata, allocator).await;

    let (metadata, allocator, persisted) = reopen(dir.path(), id_window(4)).await;
    assert_eq!(
        persisted,
        AllocatorRecord {
            issued_end: 11,
            reserved_end: 11
        }
    );
    let range = allocator.allocate(count(1)).await.unwrap();
    assert_eq!((range.first().get(), range.count().get()), (11, 1));
    close(metadata, allocator).await;

    let (metadata, _allocator, persisted) = reopen(dir.path(), id_window(4)).await;
    assert_eq!(
        persisted,
        AllocatorRecord {
            issued_end: 12,
            reserved_end: 15
        }
    );
    assert!(metadata.ensure_serving().is_ok());

    let sat = TempDir::new("reserve-saturate");
    let record = AllocatorRecord {
        issued_end: u64::MAX - 2,
        reserved_end: u64::MAX,
    };
    let (metadata, allocator) = open_with_record(sat.path(), record, id_window(4)).await;
    let range = allocator.allocate(count(2)).await.unwrap();
    assert_eq!(
        (range.first().get(), range.count().get()),
        (u64::MAX - 2, 2)
    );
    close(metadata, allocator).await;

    let (_metadata, _allocator, persisted) = reopen(sat.path(), id_window(4)).await;
    assert_eq!(
        persisted,
        AllocatorRecord {
            issued_end: u64::MAX,
            reserved_end: u64::MAX
        }
    );
}

#[tokio::test]
async fn test_allocation_exhaustion_returns_id_exhausted() {
    let dir = TempDir::new("exhausted");
    let record = AllocatorRecord {
        issued_end: u64::MAX - 1,
        reserved_end: u64::MAX,
    };
    let (metadata, allocator) = open_with_record(dir.path(), record, id_window(100)).await;

    let last = allocator.allocate(count(1)).await.unwrap();
    assert_eq!((last.first().get(), last.count().get()), (u64::MAX - 1, 1));

    let error = allocator.allocate(count(1)).await.unwrap_err();
    assert!(matches!(
        error,
        OperationError::Request(RequestError::IdExhausted)
    ));
    let error = allocator.allocate(count(2)).await.unwrap_err();
    assert!(matches!(
        error,
        OperationError::Request(RequestError::IdExhausted)
    ));
    assert!(allocator.require_issued(meta(u64::MAX - 1)).is_ok());
    assert!(metadata.ensure_serving().is_ok());
    close(metadata, allocator).await;

    let (_metadata, allocator, persisted) = reopen(dir.path(), id_window(100)).await;
    assert_eq!(
        persisted,
        AllocatorRecord {
            issued_end: u64::MAX,
            reserved_end: u64::MAX
        }
    );
    let error = allocator.allocate(count(1)).await.unwrap_err();
    assert!(matches!(
        error,
        OperationError::Request(RequestError::IdExhausted)
    ));
}

#[tokio::test]
async fn test_poisoned_allocation_does_not_publish() {
    let dir = TempDir::new("poisoned");
    let fatal = FatalState::new();
    let (metadata, persisted) = open_metadata(dir.path(), Arc::clone(&fatal)).await;
    let allocator = Allocator::new(Arc::clone(&metadata), persisted, id_window(10));
    let allocator = allocator.unwrap();

    let poisoned = fatal.poison(HardStateOperation::Allocate, MetaStoreError::TrailingBytes);
    let error = allocator.allocate(count(2)).await.unwrap_err();
    match error {
        OperationError::Fatal(error) => assert!(Arc::ptr_eq(&error, &poisoned)),
        other => panic!("expected fatal error, got {other:?}"),
    }
    assert!(allocator.require_issued(meta(1)).is_err());
    close(metadata, allocator).await;

    let (_metadata, _allocator, persisted) = reopen(dir.path(), id_window(10)).await;
    assert_eq!(
        persisted,
        AllocatorRecord {
            issued_end: 1,
            reserved_end: 1
        }
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_concurrent_allocations_are_disjoint() {
    let dir = TempDir::new("concurrent");
    let (metadata, allocator) = open(dir.path(), id_window(1_000)).await;

    let mut tasks = Vec::new();
    for index in 0..32u32 {
        let allocator = Arc::clone(&allocator);
        let batch = count(index % 4 + 1);
        tasks.push(tokio::spawn(async move { allocator.allocate(batch).await }));
    }
    let mut ranges = Vec::new();
    for task in tasks {
        ranges.push(task.await.unwrap().unwrap());
    }
    ranges.sort_by_key(|range| range.first().get());
    let mut expected = 1u64;
    for range in &ranges {
        assert_eq!(range.first().get(), expected);
        expected += u64::from(range.count().get());
    }
    assert_eq!(expected, 81);
    close(metadata, allocator).await;

    let (_metadata, _allocator, persisted) = reopen(dir.path(), id_window(1_000)).await;
    assert_eq!(persisted.issued_end, 81);
    assert!(persisted.reserved_end >= persisted.issued_end);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_cancelled_allocation_keeps_ids_unique() {
    let dir = TempDir::new("cancelled");
    let (metadata, allocator) = open(dir.path(), id_window(100)).await;

    let guard = allocator.state.lock().await;
    {
        let future = allocator.allocate(count(10));
        let mut future = std::pin::pin!(future);
        assert!(poll_once(&mut future).is_pending());
        assert!(allocator.require_issued(meta(1)).is_err());
    }
    drop(guard);

    wait_for_issued(&allocator, 10).await;
    let next = allocator.allocate(count(1)).await.unwrap();
    assert_eq!(next.first().get(), 11);
    close(metadata, allocator).await;

    let (metadata, allocator, persisted) = reopen(dir.path(), id_window(100)).await;
    assert_eq!(
        persisted,
        AllocatorRecord {
            issued_end: 12,
            reserved_end: 111
        }
    );
    let after = allocator.allocate(count(1)).await.unwrap();
    assert_eq!(after.first().get(), 12);
    assert!(metadata.ensure_serving().is_ok());
}

#[tokio::test]
async fn test_require_issued_uses_published_frontier() {
    let dir = TempDir::new("require-issued");
    let record = AllocatorRecord {
        issued_end: 2,
        reserved_end: 100,
    };
    let (metadata, allocator) = open_with_record(dir.path(), record, id_window(1_000)).await;

    let proof = allocator.require_issued(meta(1)).unwrap();
    assert_eq!(proof.meta_id(), meta(1));
    match allocator.require_issued(meta(2)) {
        Err(RequestError::InvalidArgument { field, .. }) => assert_eq!(field, "id"),
        other => panic!("expected invalid argument, got {other:?}"),
    }
    assert!(allocator.require_issued(meta(99)).is_err());

    let range = allocator.allocate(count(3)).await.unwrap();
    assert_eq!((range.first().get(), range.count().get()), (2, 3));
    for id in 1..=4u64 {
        assert!(allocator.require_issued(meta(id)).is_ok());
    }
    assert!(allocator.require_issued(meta(5)).is_err());
    assert!(metadata.ensure_serving().is_ok());
}
