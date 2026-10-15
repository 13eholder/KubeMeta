use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::task::{Context, Poll, Waker};

use super::*;

const CLUSTER: u64 = 7;
const ADVERTISE: &str = "http://scheduler:2379";
const ISSUED_END: u64 = 16;

static DIR_COUNTER: AtomicU32 = AtomicU32::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(tag: &str) -> Self {
        let id = DIR_COUNTER.fetch_add(1, Ordering::SeqCst);
        let path = std::env::temp_dir().join(format!(
            "kubemeta-scheduler-metadata-{}-{id}-{tag}",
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

fn meta(value: u64) -> MetaId {
    MetaId::try_from(value).unwrap()
}

fn store_id(value: u64) -> StoreId {
    StoreId::from(meta(value))
}

fn region_id(value: u64) -> RegionId {
    RegionId::from(meta(value))
}

fn peer_id(value: u64) -> PeerId {
    PeerId::from(meta(value))
}

fn issued(value: u64) -> IssuedId {
    IssuedId::new(meta(value))
}

fn url(value: &str) -> CanonicalUrl {
    CanonicalUrl::parse(value).unwrap()
}

fn client(id: u64) -> CanonicalUrl {
    url(&format!("http://store-{id}:2379"))
}

fn peer(id: u64) -> CanonicalUrl {
    url(&format!("http://store-{id}:2380"))
}

fn store_record(id: u64) -> StoreRecord {
    StoreRecord {
        id: store_id(id),
        client_url: client(id),
        peer_url: peer(id),
    }
}

fn region_record(region: u64, peer_value: u64, store: u64) -> RegionRecord {
    RegionRecord {
        id: region_id(region),
        start_key: Bytes::from_static(b"/registry/"),
        end_key: Bytes::from_static(b"/registry0"),
        epoch: RegionEpoch {
            version: 1,
            conf_ver: 1,
        },
        peers: vec![PeerRecord {
            id: peer_id(peer_value),
            store_id: store_id(store),
        }],
    }
}

fn bootstrap_input(store: u64, region: u64, peer_value: u64) -> BootstrapInput {
    BootstrapInput {
        store_id: store_id(store),
        region: region_record(region, peer_value, store),
        region_id: issued(region),
        peer_id: issued(peer_value),
    }
}

fn config(dir: &Path, cluster_id: u64, advertise: &str) -> Config {
    Config::new(
        cluster_id,
        "127.0.0.1:0".parse().unwrap(),
        advertise,
        dir.to_path_buf(),
        1_000,
    )
    .unwrap()
}

async fn open_config(config: &Config) -> (Arc<Metadata>, Arc<FatalState>, AllocatorRecord) {
    let fatal = FatalState::new();
    let (metadata, allocator) = Metadata::open(config, Arc::clone(&fatal)).await.unwrap();
    (metadata, fatal, allocator)
}

async fn open(dir: &Path) -> (Arc<Metadata>, Arc<FatalState>, AllocatorRecord) {
    open_config(&config(dir, CLUSTER, ADVERTISE)).await
}

async fn open_issued(dir: &Path) -> (Arc<Metadata>, Arc<FatalState>, AllocatorRecord) {
    let (metadata, fatal, _initial) = open(dir).await;
    metadata
        .persist_allocator(AllocatorRecord {
            issued_end: ISSUED_END,
            reserved_end: ISSUED_END,
        })
        .await
        .unwrap();
    let allocator = AllocatorRecord {
        issued_end: ISSUED_END,
        reserved_end: ISSUED_END,
    };
    (metadata, fatal, allocator)
}

async fn reopen(dir: &Path) -> (Arc<Metadata>, AllocatorRecord) {
    let (metadata, _fatal, allocator) = open(dir).await;
    (metadata, allocator)
}

async fn open_error(dir: &Path, cluster_id: u64) -> StartupError {
    match Metadata::open(&config(dir, cluster_id, ADVERTISE), FatalState::new()).await {
        Err(error) => error,
        Ok(_) => panic!("expected startup rejection"),
    }
}

async fn bootstrap_error(metadata: &Arc<Metadata>, input: BootstrapInput) -> OperationError {
    match metadata.bootstrap(input).await {
        Err(error) => error,
        Ok(record) => panic!("expected bootstrap rejection, got {record:?}"),
    }
}

fn occupied(result: Result<StoreRecord, OperationError>) -> (CanonicalUrl, StoreId) {
    match result {
        Err(OperationError::Request(RequestError::AddressOccupied { url, owner })) => (url, owner),
        other => panic!("expected address conflict, got {other:?}"),
    }
}

fn poll_once<F: Future>(future: &mut Pin<&mut F>) -> Poll<F::Output> {
    let mut context = Context::from_waker(Waker::noop());
    future.as_mut().poll(&mut context)
}

async fn wait_for_store(metadata: &Metadata, id: StoreId) {
    for _ in 0..10_000 {
        if metadata.get_store(id).is_ok() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("store {id:?} was not published");
}

async fn wait_for_bootstrap(metadata: &Metadata) {
    for _ in 0..10_000 {
        if metadata.is_bootstrapped() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("bootstrap was not published");
}

#[tokio::test]
async fn test_open_initializes_empty_hard_state() {
    let dir = TempDir::new("open-empty");
    let (metadata, _fatal, allocator) = open(dir.path()).await;
    assert_eq!(
        allocator,
        AllocatorRecord {
            issued_end: 1,
            reserved_end: 1
        }
    );
    assert_eq!(metadata.cluster_id(), ClusterId::try_from(CLUSTER).unwrap());
    assert_eq!(metadata.member().id, SCHEDULER_MEMBER_ID);
    assert_eq!(metadata.member().url.as_str(), ADVERTISE);
    assert!(!metadata.is_bootstrapped());
    assert!(metadata.all_stores().is_empty());
    assert!(metadata.get_store(store_id(2)).is_err());
    assert!(metadata.ensure_serving().is_ok());
    assert!(!*metadata.subscribe_fatal().borrow());
    {
        let published = metadata.published.read().unwrap();
        assert!(published.bootstrap.is_none());
        assert!(published.claims.is_empty());
        assert!(published.stores.by_id.is_empty());
        assert!(published.stores.url_owner.is_empty());
        assert!(published.regions.by_id.is_empty());
        assert!(published.regions.by_start.is_empty());
    }
    drop(metadata);

    let (metadata, allocator) = reopen(dir.path()).await;
    assert_eq!(
        allocator,
        AllocatorRecord {
            issued_end: 1,
            reserved_end: 1
        }
    );
    assert!(!metadata.is_bootstrapped());
}

#[tokio::test]
async fn test_open_restores_hard_state_and_current_member() {
    let dir = TempDir::new("open-restore");
    let (metadata, _fatal, _allocator) = open_issued(dir.path()).await;
    let store = metadata
        .put_store(issued(2), client(2), peer(2))
        .await
        .unwrap();
    let bootstrap = metadata.bootstrap(bootstrap_input(2, 3, 4)).await.unwrap();
    assert_eq!(store, store_record(2));
    assert_eq!(bootstrap.region, region_record(3, 4, 2));
    drop(metadata);

    let (metadata, _fatal, allocator) =
        open_config(&config(dir.path(), CLUSTER, "http://scheduler:2380")).await;
    assert_eq!(
        allocator,
        AllocatorRecord {
            issued_end: ISSUED_END,
            reserved_end: ISSUED_END
        }
    );
    assert_eq!(metadata.member().url.as_str(), "http://scheduler:2380");
    assert!(metadata.is_bootstrapped());
    assert_eq!(metadata.get_store(store_id(2)).unwrap(), store);
    assert_eq!(metadata.all_stores(), vec![store]);
    {
        let published = metadata.published.read().unwrap();
        assert_eq!(published.bootstrap.as_ref(), Some(&bootstrap));
        let entry = published.regions.by_id.get(&region_id(3)).unwrap();
        assert_eq!(entry.record, region_record(3, 4, 2));
        assert!(entry.runtime.is_none());
        assert_eq!(
            published.regions.by_start.get(b"/registry/".as_slice()),
            Some(&region_id(3))
        );
        assert_eq!(published.claims.len(), 3);
        assert_eq!(published.claims.get(&meta(2)), Some(&IdKind::Store));
        assert_eq!(published.claims.get(&meta(3)), Some(&IdKind::Region));
        assert_eq!(published.claims.get(&meta(4)), Some(&IdKind::Peer));
        assert_eq!(
            published.stores.url_owner.get(&client(2)),
            Some(&store_id(2))
        );
        assert_eq!(published.stores.url_owner.get(&peer(2)), Some(&store_id(2)));
    }
    assert_eq!(
        metadata.bootstrap(bootstrap_input(2, 3, 4)).await.unwrap(),
        bootstrap
    );
    assert!(matches!(
        metadata.put_store(issued(3), client(3), peer(3)).await,
        Err(OperationError::Request(
            RequestError::InvalidArgument { .. }
        ))
    ));
    match bootstrap_error(&metadata, bootstrap_input(2, 3, 5)).await {
        OperationError::Request(RequestError::AlreadyBootstrapped(record)) => {
            assert_eq!(record, bootstrap);
            assert_eq!(record.store_id, store_id(2));
            assert_eq!(record.region.id, region_id(3));
            assert_eq!(record.region.peers[0].id, peer_id(4));
        }
        other => panic!("expected the winning bootstrap record, got {other:?}"),
    }
    assert!(metadata.get_store(store_id(5)).is_err());
}

#[tokio::test]
async fn test_open_rejects_cluster_mismatch() {
    let dir = TempDir::new("open-cluster-mismatch");
    drop(open(dir.path()).await);

    let error = open_error(dir.path(), CLUSTER + 1).await;
    assert!(matches!(error, StartupError::CorruptState(_)), "{error:?}");
}

#[tokio::test]
async fn test_put_store_registers_and_is_idempotent() {
    let dir = TempDir::new("put-store-register");
    let (metadata, _fatal, _allocator) = open_issued(dir.path()).await;
    let expected = store_record(2);
    assert_eq!(
        metadata
            .put_store(issued(2), client(2), peer(2))
            .await
            .unwrap(),
        expected
    );
    assert_eq!(metadata.get_store(store_id(2)).unwrap(), expected);
    assert_eq!(metadata.all_stores(), vec![expected.clone()]);
    assert_eq!(
        metadata
            .put_store(
                issued(2),
                expected.client_url.clone(),
                expected.peer_url.clone()
            )
            .await
            .unwrap(),
        expected
    );
    {
        let published = metadata.published.read().unwrap();
        assert_eq!(published.claims.get(&meta(2)), Some(&IdKind::Store));
        assert_eq!(
            published.stores.url_owner.get(&client(2)),
            Some(&store_id(2))
        );
        assert_eq!(published.stores.url_owner.get(&peer(2)), Some(&store_id(2)));
    }
    drop(metadata);

    let (metadata, allocator) = reopen(dir.path()).await;
    assert_eq!(
        allocator,
        AllocatorRecord {
            issued_end: ISSUED_END,
            reserved_end: ISSUED_END
        }
    );
    assert_eq!(metadata.get_store(store_id(2)).unwrap(), expected);
    assert_eq!(metadata.all_stores(), vec![expected]);
}

#[tokio::test]
async fn test_put_store_relocates_same_id() {
    let dir = TempDir::new("put-store-relocate");
    let (metadata, _fatal, _allocator) = open_issued(dir.path()).await;
    metadata
        .put_store(issued(2), client(2), peer(2))
        .await
        .unwrap();
    let moved = StoreRecord {
        id: store_id(2),
        client_url: url("http://moved:2379"),
        peer_url: url("http://moved:2380"),
    };
    assert_eq!(
        metadata
            .put_store(issued(2), moved.client_url.clone(), moved.peer_url.clone())
            .await
            .unwrap(),
        moved
    );
    assert_eq!(metadata.all_stores(), vec![moved.clone()]);
    {
        let published = metadata.published.read().unwrap();
        assert_eq!(published.stores.url_owner.get(&client(2)), None);
        assert_eq!(published.stores.url_owner.get(&peer(2)), None);
        assert_eq!(
            published.stores.url_owner.get(&moved.client_url),
            Some(&store_id(2))
        );
        assert_eq!(
            published.stores.url_owner.get(&moved.peer_url),
            Some(&store_id(2))
        );
        assert_eq!(published.claims.len(), 1);
    }
    let swapped = StoreRecord {
        id: store_id(2),
        client_url: moved.peer_url.clone(),
        peer_url: moved.client_url.clone(),
    };
    assert_eq!(
        metadata
            .put_store(
                issued(2),
                swapped.client_url.clone(),
                swapped.peer_url.clone()
            )
            .await
            .unwrap(),
        swapped
    );
    assert_eq!(
        metadata
            .put_store(issued(2), client(2), peer(2))
            .await
            .unwrap(),
        store_record(2)
    );
    drop(metadata);

    let (metadata, _allocator) = reopen(dir.path()).await;
    assert_eq!(metadata.all_stores(), vec![store_record(2)]);
    assert_eq!(
        metadata.get_store(store_id(2)).unwrap().client_url,
        client(2)
    );
}

#[tokio::test]
async fn test_put_store_reports_url_conflicts() {
    let dir = TempDir::new("put-store-conflicts");
    let (metadata, _fatal, _allocator) = open_issued(dir.path()).await;
    metadata
        .put_store(issued(2), client(2), peer(2))
        .await
        .unwrap();
    metadata
        .put_store(issued(3), client(3), peer(3))
        .await
        .unwrap();

    assert_eq!(
        occupied(metadata.put_store(issued(4), client(2), peer(4)).await),
        (client(2), store_id(2))
    );
    assert_eq!(
        occupied(metadata.put_store(issued(4), client(4), peer(2)).await),
        (peer(2), store_id(2))
    );
    assert_eq!(
        occupied(metadata.put_store(issued(4), peer(2), peer(4)).await),
        (peer(2), store_id(2))
    );
    assert_eq!(
        occupied(metadata.put_store(issued(4), client(2), peer(2)).await),
        (client(2), store_id(2))
    );
    assert_eq!(
        occupied(metadata.put_store(issued(2), client(3), peer(3)).await),
        (client(3), store_id(3))
    );
    assert_eq!(
        occupied(metadata.put_store(issued(2), client(3), peer(9)).await),
        (client(3), store_id(3))
    );
    assert!(matches!(
        metadata.put_store(issued(4), client(4), client(4)).await,
        Err(OperationError::Request(
            RequestError::InvalidArgument { .. }
        ))
    ));
    assert_eq!(
        metadata.all_stores(),
        vec![store_record(2), store_record(3)]
    );
    drop(metadata);

    let (metadata, _allocator) = reopen(dir.path()).await;
    assert_eq!(
        metadata.all_stores(),
        vec![store_record(2), store_record(3)]
    );
}

#[tokio::test]
async fn test_put_store_rejects_id_claimed_by_region() {
    let dir = TempDir::new("put-store-claimed-id");
    let (metadata, _fatal, _allocator) = open_issued(dir.path()).await;
    metadata
        .put_store(issued(2), client(2), peer(2))
        .await
        .unwrap();
    metadata.bootstrap(bootstrap_input(2, 3, 4)).await.unwrap();

    for id in [3u64, 4] {
        assert!(matches!(
            metadata.put_store(issued(id), client(id), peer(id)).await,
            Err(OperationError::Request(
                RequestError::InvalidArgument { .. }
            ))
        ));
    }
    assert_eq!(metadata.all_stores(), vec![store_record(2)]);
    drop(metadata);

    let (metadata, _allocator) = reopen(dir.path()).await;
    assert_eq!(metadata.all_stores(), vec![store_record(2)]);
    assert!(metadata.is_bootstrapped());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_put_store_concurrent_url_claim_has_single_winner() {
    let dir = TempDir::new("put-store-concurrent-claim");
    let (metadata, _fatal, _allocator) = open_issued(dir.path()).await;
    let contested = url("http://contested:2379");
    let mut tasks = Vec::new();
    for id in 2..10u64 {
        let metadata = Arc::clone(&metadata);
        let contested = contested.clone();
        tasks.push(tokio::spawn(async move {
            metadata.put_store(issued(id), contested, peer(id)).await
        }));
    }
    let mut results = Vec::new();
    for task in tasks {
        results.push(task.await.unwrap());
    }
    let winners = results.iter().filter(|result| result.is_ok()).count();
    assert_eq!(winners, 1);
    let winner = results
        .iter()
        .find_map(|result| result.as_ref().ok().cloned())
        .unwrap();
    assert_eq!(winner.client_url, contested);
    for result in &results {
        if let Err(error) = result {
            assert!(
                matches!(
                    error,
                    OperationError::Request(RequestError::AddressOccupied { .. })
                ),
                "{error:?}"
            );
        }
    }
    assert_eq!(metadata.all_stores(), vec![winner.clone()]);
    drop(metadata);

    let (metadata, allocator) = reopen(dir.path()).await;
    assert_eq!(
        allocator,
        AllocatorRecord {
            issued_end: ISSUED_END,
            reserved_end: ISSUED_END
        }
    );
    assert_eq!(metadata.all_stores(), vec![winner]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_put_store_concurrent_same_record() {
    let dir = TempDir::new("put-store-concurrent-same");
    let (metadata, _fatal, _allocator) = open_issued(dir.path()).await;
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let metadata = Arc::clone(&metadata);
        tasks.push(tokio::spawn(async move {
            metadata.put_store(issued(2), client(2), peer(2)).await
        }));
    }
    for task in tasks {
        assert_eq!(task.await.unwrap().unwrap(), store_record(2));
    }
    assert_eq!(metadata.all_stores(), vec![store_record(2)]);
    {
        let published = metadata.published.read().unwrap();
        assert_eq!(published.claims.len(), 1);
        assert_eq!(published.stores.by_id.len(), 1);
        assert_eq!(published.stores.url_owner.len(), 2);
    }
    drop(metadata);

    let (metadata, _allocator) = reopen(dir.path()).await;
    assert_eq!(metadata.all_stores(), vec![store_record(2)]);
}

#[tokio::test]
async fn test_bootstrap_publishes_region_and_claims() {
    let dir = TempDir::new("bootstrap-commit");
    let (metadata, _fatal, _allocator) = open_issued(dir.path()).await;
    metadata
        .put_store(issued(2), client(2), peer(2))
        .await
        .unwrap();
    let input = bootstrap_input(2, 3, 4);
    let record = metadata.bootstrap(input.clone()).await.unwrap();
    assert_eq!(
        record,
        BootstrapRecord {
            store_id: store_id(2),
            region: region_record(3, 4, 2)
        }
    );
    assert!(metadata.is_bootstrapped());
    assert_eq!(metadata.bootstrap(input.clone()).await.unwrap(), record);
    assert_eq!(metadata.get_store(store_id(2)).unwrap(), store_record(2));
    {
        let published = metadata.published.read().unwrap();
        assert_eq!(published.bootstrap.as_ref(), Some(&record));
        let entry = published.regions.by_id.get(&region_id(3)).unwrap();
        assert_eq!(entry.record, region_record(3, 4, 2));
        assert!(entry.runtime.is_none());
        assert_eq!(
            published.regions.by_start.get(b"/registry/".as_slice()),
            Some(&region_id(3))
        );
        assert_eq!(published.claims.len(), 3);
        assert_eq!(published.claims.get(&meta(3)), Some(&IdKind::Region));
        assert_eq!(published.claims.get(&meta(4)), Some(&IdKind::Peer));
    }
    drop(metadata);

    let (metadata, allocator) = reopen(dir.path()).await;
    assert_eq!(
        allocator,
        AllocatorRecord {
            issued_end: ISSUED_END,
            reserved_end: ISSUED_END
        }
    );
    assert!(metadata.is_bootstrapped());
    assert_eq!(metadata.bootstrap(input).await.unwrap(), record);
    {
        let published = metadata.published.read().unwrap();
        assert_eq!(published.claims.len(), 3);
        assert_eq!(published.regions.by_id.len(), 1);
        assert_eq!(published.bootstrap.as_ref(), Some(&record));
    }
}

#[tokio::test]
async fn test_bootstrap_rejects_invalid_input() {
    let dir = TempDir::new("bootstrap-invalid");
    let (metadata, _fatal, _allocator) = open_issued(dir.path()).await;
    metadata
        .put_store(issued(2), client(2), peer(2))
        .await
        .unwrap();
    metadata
        .put_store(issued(5), client(5), peer(5))
        .await
        .unwrap();

    assert!(matches!(
        bootstrap_error(&metadata, bootstrap_input(3, 6, 7)).await,
        OperationError::Request(RequestError::StoreNotFound(_))
    ));

    let mut cases = Vec::new();
    let mut input = bootstrap_input(2, 3, 4);
    input.region_id = issued(6);
    cases.push(input);
    let mut input = bootstrap_input(2, 3, 4);
    input.peer_id = issued(7);
    cases.push(input);
    let mut input = bootstrap_input(2, 3, 4);
    input.region.peers[0].store_id = store_id(5);
    cases.push(input);
    let mut input = bootstrap_input(2, 3, 4);
    input.region.peers.push(PeerRecord {
        id: peer_id(8),
        store_id: store_id(2),
    });
    cases.push(input);
    let mut input = bootstrap_input(2, 3, 4);
    input.region.peers.clear();
    cases.push(input);
    let mut input = bootstrap_input(2, 3, 4);
    input.region.start_key = Bytes::from_static(b"/registry0");
    cases.push(input);
    let mut input = bootstrap_input(2, 3, 4);
    input.region.end_key = Bytes::from_static(b"/registry1");
    cases.push(input);
    let mut input = bootstrap_input(2, 3, 4);
    input.region.epoch.conf_ver = 2;
    cases.push(input);
    cases.push(bootstrap_input(2, 3, 3));
    cases.push(bootstrap_input(2, 2, 4));
    cases.push(bootstrap_input(2, 5, 7));

    for case in cases {
        let error = bootstrap_error(&metadata, case.clone()).await;
        assert!(
            matches!(
                error,
                OperationError::Request(RequestError::InvalidArgument { .. })
            ),
            "{case:?}: {error:?}"
        );
    }
    assert!(!metadata.is_bootstrapped());
    {
        let published = metadata.published.read().unwrap();
        assert_eq!(published.claims.len(), 2);
        assert!(published.regions.by_id.is_empty());
        assert!(published.regions.by_start.is_empty());
    }
    drop(metadata);

    let (metadata, _allocator) = reopen(dir.path()).await;
    assert!(!metadata.is_bootstrapped());
    assert_eq!(
        metadata.all_stores(),
        vec![store_record(2), store_record(5)]
    );
    assert_eq!(metadata.published.read().unwrap().claims.len(), 2);
}

#[tokio::test]
async fn test_bootstrap_conflicts_with_winner() {
    let dir = TempDir::new("bootstrap-conflict");
    let (metadata, _fatal, _allocator) = open_issued(dir.path()).await;
    metadata
        .put_store(issued(2), client(2), peer(2))
        .await
        .unwrap();
    metadata
        .put_store(issued(3), client(3), peer(3))
        .await
        .unwrap();
    let winner = metadata.bootstrap(bootstrap_input(2, 4, 5)).await.unwrap();

    let cases = [
        bootstrap_input(2, 6, 7),
        bootstrap_input(3, 8, 9),
        bootstrap_input(2, 4, 10),
        bootstrap_input(3, 4, 5),
    ];
    for case in cases {
        match bootstrap_error(&metadata, case.clone()).await {
            OperationError::Request(RequestError::AlreadyBootstrapped(record)) => {
                assert_eq!(record, winner)
            }
            other => panic!("expected the winning record for {case:?}, got {other:?}"),
        }
    }
    assert_eq!(
        metadata.bootstrap(bootstrap_input(2, 4, 5)).await.unwrap(),
        winner
    );
    {
        let published = metadata.published.read().unwrap();
        assert_eq!(published.claims.len(), 4);
        assert_eq!(published.claims.get(&meta(2)), Some(&IdKind::Store));
        assert_eq!(published.claims.get(&meta(3)), Some(&IdKind::Store));
        assert_eq!(published.claims.get(&meta(4)), Some(&IdKind::Region));
        assert_eq!(published.claims.get(&meta(5)), Some(&IdKind::Peer));
        assert!(!published.claims.contains_key(&meta(6)));
        assert!(!published.claims.contains_key(&meta(8)));
        assert!(!published.claims.contains_key(&meta(10)));
    }
    drop(metadata);

    let (metadata, _allocator) = reopen(dir.path()).await;
    assert!(metadata.is_bootstrapped());
    assert_eq!(
        metadata.bootstrap(bootstrap_input(2, 4, 5)).await.unwrap(),
        winner
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_bootstrap_concurrent_unique_winner() {
    let dir = TempDir::new("bootstrap-concurrent");
    let (metadata, _fatal, _allocator) = open_issued(dir.path()).await;
    metadata
        .put_store(issued(2), client(2), peer(2))
        .await
        .unwrap();
    let mut tasks = Vec::new();
    for (region, peer_value) in [(3u64, 4u64), (5, 6), (7, 8), (9, 10)] {
        let metadata = Arc::clone(&metadata);
        tasks.push(tokio::spawn(async move {
            metadata
                .bootstrap(bootstrap_input(2, region, peer_value))
                .await
        }));
    }
    let mut results = Vec::new();
    for task in tasks {
        results.push(task.await.unwrap());
    }
    let winners: Vec<BootstrapRecord> = results
        .iter()
        .filter_map(|result| result.as_ref().ok().cloned())
        .collect();
    assert_eq!(winners.len(), 1);
    let winner = winners[0].clone();
    for result in &results {
        if let Err(error) = result {
            match error {
                OperationError::Request(RequestError::AlreadyBootstrapped(record)) => {
                    assert_eq!(*record, winner)
                }
                other => panic!("unexpected bootstrap error: {other:?}"),
            }
        }
    }
    {
        let published = metadata.published.read().unwrap();
        assert_eq!(published.bootstrap.as_ref(), Some(&winner));
        assert_eq!(published.claims.len(), 3);
        assert_eq!(
            published.claims.get(&winner.store_id.meta_id()),
            Some(&IdKind::Store)
        );
        assert_eq!(
            published.claims.get(&winner.region.id.meta_id()),
            Some(&IdKind::Region)
        );
        assert_eq!(
            published.claims.get(&winner.region.peers[0].id.meta_id()),
            Some(&IdKind::Peer)
        );
        assert_eq!(published.regions.by_id.len(), 1);
    }
    drop(metadata);

    let (metadata, allocator) = reopen(dir.path()).await;
    assert_eq!(
        allocator,
        AllocatorRecord {
            issued_end: ISSUED_END,
            reserved_end: ISSUED_END
        }
    );
    assert!(metadata.is_bootstrapped());
    let retry = BootstrapInput {
        store_id: winner.store_id,
        region: winner.region.clone(),
        region_id: issued(winner.region.id.get()),
        peer_id: issued(winner.region.peers[0].id.get()),
    };
    assert_eq!(metadata.bootstrap(retry).await.unwrap(), winner);
    assert_eq!(metadata.published.read().unwrap().claims.len(), 3);
}

#[tokio::test]
async fn test_put_store_survives_outer_cancellation() {
    let dir = TempDir::new("put-store-cancelled");
    let (metadata, _fatal, _allocator) = open_issued(dir.path()).await;
    let guard = metadata.commit.lock().await;
    {
        let future = metadata.put_store(issued(2), client(2), peer(2));
        let mut future = std::pin::pin!(future);
        assert!(poll_once(&mut future).is_pending());
        assert!(metadata.get_store(store_id(2)).is_err());
    }
    drop(guard);
    wait_for_store(&metadata, store_id(2)).await;
    assert_eq!(metadata.get_store(store_id(2)).unwrap(), store_record(2));
    drop(metadata);

    let (metadata, allocator) = reopen(dir.path()).await;
    assert_eq!(
        allocator,
        AllocatorRecord {
            issued_end: ISSUED_END,
            reserved_end: ISSUED_END
        }
    );
    assert_eq!(metadata.all_stores(), vec![store_record(2)]);
}

#[tokio::test]
async fn test_bootstrap_survives_outer_cancellation() {
    let dir = TempDir::new("bootstrap-cancelled");
    let (metadata, _fatal, _allocator) = open_issued(dir.path()).await;
    metadata
        .put_store(issued(2), client(2), peer(2))
        .await
        .unwrap();
    let guard = metadata.commit.lock().await;
    {
        let future = metadata.bootstrap(bootstrap_input(2, 3, 4));
        let mut future = std::pin::pin!(future);
        assert!(poll_once(&mut future).is_pending());
        assert!(!metadata.is_bootstrapped());
    }
    drop(guard);
    wait_for_bootstrap(&metadata).await;
    drop(metadata);

    let (metadata, _allocator) = reopen(dir.path()).await;
    assert!(metadata.is_bootstrapped());
    assert_eq!(
        metadata.bootstrap(bootstrap_input(2, 3, 4)).await.unwrap(),
        BootstrapRecord {
            store_id: store_id(2),
            region: region_record(3, 4, 2)
        }
    );
}

#[tokio::test]
async fn test_poison_stops_hard_writes_without_publishing() {
    let dir = TempDir::new("poison");
    let (metadata, fatal, _allocator) = open_issued(dir.path()).await;
    metadata
        .put_store(issued(2), client(2), peer(2))
        .await
        .unwrap();

    let first = fatal.poison(HardStateOperation::PutStore, MetaStoreError::TrailingBytes);
    assert!(Arc::ptr_eq(&metadata.ensure_serving().unwrap_err(), &first));

    let error = metadata
        .put_store(issued(3), client(3), peer(3))
        .await
        .unwrap_err();
    assert!(matches!(error, OperationError::Fatal(_)));
    assert!(metadata.get_store(store_id(3)).is_err());

    let error = metadata
        .bootstrap(bootstrap_input(2, 4, 5))
        .await
        .unwrap_err();
    assert!(matches!(error, OperationError::Fatal(_)));
    assert!(!metadata.is_bootstrapped());

    let error = metadata
        .persist_allocator(AllocatorRecord {
            issued_end: ISSUED_END * 2,
            reserved_end: ISSUED_END * 2,
        })
        .await
        .unwrap_err();
    assert!(Arc::ptr_eq(&error, &first));

    let second = fatal.poison(HardStateOperation::Bootstrap, MetaStoreError::TrailingBytes);
    assert!(Arc::ptr_eq(&first, &second));
    assert!(Arc::ptr_eq(&metadata.ensure_serving().unwrap_err(), &first));
    assert!(*metadata.subscribe_fatal().borrow());

    {
        let published = metadata.published.read().unwrap();
        assert!(published.bootstrap.is_none());
        assert!(!published.claims.contains_key(&meta(3)));
        assert!(!published.claims.contains_key(&meta(4)));
        assert_eq!(published.stores.by_id.len(), 1);
    }
    drop(metadata);

    let (metadata, allocator) = reopen(dir.path()).await;
    assert_eq!(
        allocator,
        AllocatorRecord {
            issued_end: ISSUED_END,
            reserved_end: ISSUED_END
        }
    );
    assert_eq!(metadata.all_stores(), vec![store_record(2)]);
    assert!(!metadata.is_bootstrapped());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_persist_allocator_serializes_with_put_store() {
    let dir = TempDir::new("persist-allocator");
    let (metadata, _fatal, _allocator) = open(dir.path()).await;
    let allocator = tokio::spawn({
        let metadata = Arc::clone(&metadata);
        async move {
            metadata
                .persist_allocator(AllocatorRecord {
                    issued_end: 9,
                    reserved_end: 12,
                })
                .await
        }
    });
    let store = tokio::spawn({
        let metadata = Arc::clone(&metadata);
        async move { metadata.put_store(issued(2), client(2), peer(2)).await }
    });
    allocator.await.unwrap().unwrap();
    let record = store.await.unwrap().unwrap();
    assert_eq!(metadata.get_store(record.id).unwrap(), record);
    drop(metadata);

    let (metadata, allocator) = reopen(dir.path()).await;
    assert_eq!(
        allocator,
        AllocatorRecord {
            issued_end: 9,
            reserved_end: 12
        }
    );
    assert_eq!(metadata.all_stores(), vec![record]);
}
