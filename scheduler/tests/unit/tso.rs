use std::fs;
use std::future::Future;
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::task::{Context, Poll, Waker};

use super::*;
use crate::config::Config;
use crate::error::{FatalState, OperationError};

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
            "kubemeta-scheduler-tso-{}-{id}-{tag}",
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

fn count(value: u32) -> NonZeroU32 {
    NonZeroU32::new(value).unwrap()
}

async fn open(dir: &Path) -> (Arc<Metadata>, Arc<FatalState>, TsoRecord, Arc<TsoAllocator>) {
    let fatal = FatalState::new();
    let (metadata, _allocator, persisted) = Metadata::open(&config(dir), Arc::clone(&fatal))
        .await
        .unwrap();
    let tso = TsoAllocator::new(Arc::clone(&metadata), persisted).unwrap();
    (metadata, fatal, persisted, tso)
}

fn poll_once<F: Future>(future: &mut Pin<&mut F>) -> Poll<F::Output> {
    let mut context = Context::from_waker(Waker::noop());
    future.as_mut().poll(&mut context)
}

#[tokio::test]
async fn test_allocate_peek_and_window_reuse() {
    let dir = TempDir::new("allocate-peek");
    let (metadata, _fatal, persisted, tso) = open(dir.path()).await;
    assert_eq!(persisted, TsoRecord { reserved_end: 1 });
    assert!(TsoAllocator::new(Arc::clone(&metadata), TsoRecord { reserved_end: 0 }).is_err());

    let allocated = tso.allocate(count(2), 0).await.unwrap();
    assert_eq!(
        allocated,
        TsoAllocation {
            first_revision: 2,
            count: count(2),
            current_revision: 3,
        }
    );
    assert_eq!(tso.peek(10).await.unwrap(), 10);
    assert_eq!(tso.peek(4).await.unwrap(), 10);

    let next = tso.allocate(count(1), 0).await.unwrap();
    assert_eq!(
        next,
        TsoAllocation {
            first_revision: 11,
            count: count(1),
            current_revision: 11,
        }
    );

    drop(tso);
    drop(metadata);
    let (reopened, _allocator, persisted) = Metadata::open(&config(dir.path()), FatalState::new())
        .await
        .unwrap();
    assert_eq!(
        persisted,
        TsoRecord {
            reserved_end: 1_003
        }
    );
    drop(reopened);
}

#[tokio::test]
async fn test_u32_maximum_batch_uses_endpoint_arithmetic() {
    let dir = TempDir::new("u32-maximum");
    let (metadata, _fatal, _persisted, tso) = open(dir.path()).await;
    let allocated = tso.allocate(count(u32::MAX), 0).await.unwrap();
    let expected_end = i64::from(u32::MAX) + 1;
    assert_eq!(allocated.first_revision, 2);
    assert_eq!(allocated.count, count(u32::MAX));
    assert_eq!(allocated.current_revision, expected_end);
    let expected_reserved_end = expected_end + 1_000;

    drop(tso);
    drop(metadata);
    let (_metadata, _allocator, persisted) = Metadata::open(&config(dir.path()), FatalState::new())
        .await
        .unwrap();
    assert_eq!(
        persisted,
        TsoRecord {
            reserved_end: expected_reserved_end,
        }
    );
}

#[tokio::test]
async fn test_restart_discards_unused_reserved_revisions() {
    let dir = TempDir::new("restart");
    let (metadata, _fatal, _persisted, tso) = open(dir.path()).await;
    let allocated = tso.allocate(count(1), 0).await.unwrap();
    assert_eq!(allocated.first_revision, 2);
    assert_eq!(allocated.current_revision, 2);
    drop(tso);
    drop(metadata);

    let (metadata, _fatal, persisted, tso) = open(dir.path()).await;
    assert_eq!(
        persisted,
        TsoRecord {
            reserved_end: 1_002
        }
    );
    let allocated = tso.allocate(count(1), 0).await.unwrap();
    assert_eq!(allocated.first_revision, 1_003);
    assert_eq!(allocated.current_revision, 1_003);
    drop(tso);
    drop(metadata);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_concurrent_allocations_are_disjoint() {
    let dir = TempDir::new("concurrent");
    let (metadata, _fatal, _persisted, tso) = open(dir.path()).await;
    let mut tasks = Vec::new();
    for index in 0..32u32 {
        let tso = Arc::clone(&tso);
        let batch = count(index % 4 + 1);
        tasks.push(tokio::spawn(async move { tso.allocate(batch, 0).await }));
    }

    let mut ranges = Vec::new();
    for task in tasks {
        ranges.push(task.await.unwrap().unwrap());
    }
    ranges.sort_by_key(|range| range.first_revision);
    let mut next_revision = 2;
    for range in ranges {
        assert_eq!(range.first_revision, next_revision);
        let end = range.first_revision + i64::from(range.count.get()) - 1;
        assert_eq!(range.current_revision, end);
        next_revision = end + 1;
    }
    drop(tso);
    drop(metadata);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_cancelled_waiter_does_not_reuse_allocated_revisions() {
    let dir = TempDir::new("cancelled");
    let (metadata, _fatal, _persisted, tso) = open(dir.path()).await;
    {
        let future = tso.allocate(count(10), 0);
        let mut future = std::pin::pin!(future);
        assert!(poll_once(&mut future).is_pending());
    }

    let mut current_revision = 0;
    for _ in 0..100_000 {
        current_revision = tso.peek(0).await.unwrap();
        if current_revision == 11 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(current_revision, 11);

    let next = tso.allocate(count(1), 0).await.unwrap();
    assert_eq!(next.first_revision, 12);
    assert_eq!(next.current_revision, 12);
    drop(tso);
    drop(metadata);
}

#[tokio::test]
async fn test_maximum_peek_and_allocation_overflow_fail_fast() {
    let dir = TempDir::new("maximum");
    let (metadata, fatal, _persisted, tso) = open(dir.path()).await;
    metadata
        .persist_tso(TsoRecord {
            reserved_end: i64::MAX - 1,
        })
        .await
        .unwrap();
    drop(tso);
    let tso = TsoAllocator::new(
        Arc::clone(&metadata),
        TsoRecord {
            reserved_end: i64::MAX - 1,
        },
    )
    .unwrap();

    let last = tso.allocate(count(1), i64::MAX - 1).await.unwrap();
    assert_eq!(last.first_revision, i64::MAX);
    assert_eq!(last.current_revision, i64::MAX);
    assert_eq!(tso.peek(i64::MAX).await.unwrap(), i64::MAX);

    let error = tso.allocate(count(1), 0).await.unwrap_err();
    match error {
        OperationError::Fatal(error) => {
            assert!(error.to_string().contains("Tso"));
            assert!(
                std::error::Error::source(error.as_ref())
                    .unwrap()
                    .to_string()
                    .contains("blocking storage task failed")
            );
        }
        other => panic!("expected supervised fatal error, got {other:?}"),
    }
    assert!(fatal.ensure_serving().is_err());
    assert!(*metadata.subscribe_fatal().borrow());

    drop(tso);
    drop(metadata);
    let (_metadata, _allocator, persisted) = Metadata::open(&config(dir.path()), FatalState::new())
        .await
        .unwrap();
    assert_eq!(
        persisted,
        TsoRecord {
            reserved_end: i64::MAX
        }
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_cancelled_waiter_still_reports_tso_task_panic() {
    let dir = TempDir::new("cancelled-overflow");
    let (metadata, fatal, _persisted, tso) = open(dir.path()).await;
    metadata
        .persist_tso(TsoRecord {
            reserved_end: i64::MAX,
        })
        .await
        .unwrap();
    drop(tso);
    let tso = TsoAllocator::new(
        Arc::clone(&metadata),
        TsoRecord {
            reserved_end: i64::MAX,
        },
    )
    .unwrap();
    {
        let future = tso.allocate(count(1), 0);
        let mut future = std::pin::pin!(future);
        assert!(poll_once(&mut future).is_pending());
    }

    let mut fatal_error = None;
    for _ in 0..100_000 {
        if let Some(error) = fatal.error() {
            fatal_error = Some(error);
            break;
        }
        tokio::task::yield_now().await;
    }
    let fatal_error = fatal_error.expect("TSO panic was not reported after waiter cancellation");
    assert!(fatal_error.to_string().contains("Tso"));
    assert!(
        std::error::Error::source(fatal_error.as_ref())
            .unwrap()
            .to_string()
            .contains("blocking storage task failed")
    );
    assert!(*metadata.subscribe_fatal().borrow());

    drop(tso);
    drop(metadata);
    let (_metadata, _allocator, persisted) = Metadata::open(&config(dir.path()), FatalState::new())
        .await
        .unwrap();
    assert_eq!(
        persisted,
        TsoRecord {
            reserved_end: i64::MAX
        }
    );
}
