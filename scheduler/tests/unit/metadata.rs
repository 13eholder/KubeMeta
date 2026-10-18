use std::fs;
use std::future::Future;
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::task::{Context, Poll, Waker};
use std::time::Instant;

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
    region_record_peers(region, &[(peer_value, store)])
}

fn region_record_peers(region: u64, peers: &[(u64, u64)]) -> RegionRecord {
    RegionRecord {
        id: region_id(region),
        start_key: Bytes::from_static(b"/registry/"),
        end_key: Bytes::from_static(b"/registry0"),
        epoch: RegionEpoch {
            version: 1,
            conf_ver: 1,
        },
        peers: peers
            .iter()
            .map(|&(peer_value, store)| PeerRecord {
                id: peer_id(peer_value),
                store_id: store_id(store),
            })
            .collect(),
    }
}

fn bootstrap_input(store: u64, region: u64, peer_value: u64) -> BootstrapInput {
    bootstrap_input_peers(store, region, &[(peer_value, store)])
}

fn bootstrap_input_peers(store: u64, region: u64, peers: &[(u64, u64)]) -> BootstrapInput {
    BootstrapInput {
        store_id: store_id(store),
        region: region_record_peers(region, peers),
        region_id: issued(region),
        peer_ids: peers
            .iter()
            .map(|&(peer_value, _)| issued(peer_value))
            .collect(),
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
    let (metadata, allocator, _tso) = Metadata::open(config, Arc::clone(&fatal)).await.unwrap();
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
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while metadata.get_store(id).is_err() {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("store {id:?} was not published"));
}

async fn wait_for_bootstrap(metadata: &Metadata) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !metadata.is_bootstrapped() {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("bootstrap was not published");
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
async fn test_bootstrap_n3_publishes_and_restores() {
    let dir = TempDir::new("bootstrap-n3");
    let (metadata, _fatal, _allocator) = open_issued(dir.path()).await;
    for store in [2u64, 3, 4] {
        metadata
            .put_store(issued(store), client(store), peer(store))
            .await
            .unwrap();
    }
    let input = bootstrap_input_peers(2, 5, &[(6, 2), (7, 3), (8, 4)]);
    let record = metadata.bootstrap(input.clone()).await.unwrap();
    assert_eq!(
        record,
        BootstrapRecord {
            store_id: store_id(2),
            region: region_record_peers(5, &[(6, 2), (7, 3), (8, 4)]),
        }
    );
    assert!(metadata.is_bootstrapped());
    {
        let published = metadata.published.read().unwrap();
        assert_eq!(published.claims.len(), 7);
        assert_eq!(published.claims.get(&meta(5)), Some(&IdKind::Region));
        assert_eq!(published.claims.get(&meta(6)), Some(&IdKind::Peer));
        assert_eq!(published.claims.get(&meta(7)), Some(&IdKind::Peer));
        assert_eq!(published.claims.get(&meta(8)), Some(&IdKind::Peer));
        let entry = published.regions.by_id.get(&region_id(5)).unwrap();
        assert_eq!(entry.record.peers.len(), 3);
    }
    assert_eq!(
        metadata
            .get_region_by_id(region_id(5))
            .unwrap()
            .region
            .peers,
        region_record_peers(5, &[(6, 2), (7, 3), (8, 4)]).peers
    );
    drop(metadata);

    let (metadata, _allocator) = reopen(dir.path()).await;
    assert!(metadata.is_bootstrapped());
    assert_eq!(metadata.all_stores().len(), 3);
    let restored = metadata.get_region_by_id(region_id(5)).unwrap();
    assert_eq!(
        restored.region.peers,
        region_record_peers(5, &[(6, 2), (7, 3), (8, 4)]).peers
    );
    assert!(restored.leader.is_none());
    {
        let published = metadata.published.read().unwrap();
        assert_eq!(published.claims.len(), 7);
    }
    assert_eq!(metadata.bootstrap(input).await.unwrap(), record);
}

#[tokio::test]
async fn test_bootstrap_normalizes_peer_order() {
    let dir = TempDir::new("bootstrap-order");
    let (metadata, _fatal, _allocator) = open_issued(dir.path()).await;
    for store in [2u64, 3, 4] {
        metadata
            .put_store(issued(store), client(store), peer(store))
            .await
            .unwrap();
    }
    let mut input = bootstrap_input_peers(2, 5, &[(8, 4), (6, 2), (7, 3)]);
    input.peer_ids = vec![issued(8), issued(7), issued(6)];
    let record = metadata.bootstrap(input).await.unwrap();
    assert_eq!(
        record.region.peers,
        region_record_peers(5, &[(6, 2), (7, 3), (8, 4)]).peers
    );
    drop(metadata);

    let (metadata, _allocator) = reopen(dir.path()).await;
    assert_eq!(
        metadata
            .get_region_by_id(region_id(5))
            .unwrap()
            .region
            .peers,
        region_record_peers(5, &[(6, 2), (7, 3), (8, 4)]).peers
    );
    let retry = bootstrap_input_peers(2, 5, &[(6, 2), (7, 3), (8, 4)]);
    assert_eq!(metadata.bootstrap(retry).await.unwrap(), record);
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
    input.peer_ids = vec![issued(7)];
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
    input.peer_ids.clear();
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
    cases.push(bootstrap_input_peers(2, 3, &[(4, 2), (4, 5)]));
    cases.push(bootstrap_input_peers(2, 3, &[(4, 2), (7, 2)]));
    cases.push(bootstrap_input_peers(2, 3, &[(4, 2), (7, 2), (8, 5)]));
    {
        let mut input = bootstrap_input_peers(2, 3, &[(4, 2), (7, 5)]);
        input.peer_ids = vec![issued(4), issued(8)];
        cases.push(input);
    }
    {
        let mut input = bootstrap_input_peers(2, 3, &[(4, 2), (7, 5)]);
        input.peer_ids = vec![issued(4)];
        cases.push(input);
    }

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
    match bootstrap_error(&metadata, bootstrap_input_peers(2, 3, &[(4, 2), (7, 9)])).await {
        OperationError::Request(RequestError::StoreNotFound(id)) => assert_eq!(id, store_id(9)),
        other => panic!("expected store not found, got {other:?}"),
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
async fn test_bootstrap_rejects_non_adjacent_duplicate_peer_store() {
    let dir = TempDir::new("bootstrap-store-not-adjacent");
    let (metadata, _fatal, _allocator) = open_issued(dir.path()).await;
    for store in [2u64, 5] {
        metadata
            .put_store(issued(store), client(store), peer(store))
            .await
            .unwrap();
    }
    let error = bootstrap_error(
        &metadata,
        bootstrap_input_peers(2, 3, &[(6, 2), (7, 5), (8, 2)]),
    )
    .await;
    assert!(
        matches!(
            error,
            OperationError::Request(RequestError::InvalidArgument { .. })
        ),
        "{error:?}"
    );
    assert!(!metadata.is_bootstrapped());
    {
        let published = metadata.published.read().unwrap();
        assert!(published.bootstrap.is_none());
        assert!(published.regions.by_id.is_empty());
        assert_eq!(published.claims.len(), 2);
    }
    drop(metadata);

    let (metadata, _allocator) = reopen(dir.path()).await;
    assert!(!metadata.is_bootstrapped());
    assert_eq!(metadata.all_stores().len(), 2);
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
        peer_ids: winner
            .region
            .peers
            .iter()
            .map(|peer| issued(peer.id.get()))
            .collect(),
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

    let error = metadata
        .persist_tso(TsoRecord { reserved_end: 9 })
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

    let (metadata, allocator, tso) =
        Metadata::open(&config(dir.path(), CLUSTER, ADVERTISE), FatalState::new())
            .await
            .unwrap();
    assert_eq!(
        allocator,
        AllocatorRecord {
            issued_end: ISSUED_END,
            reserved_end: ISSUED_END
        }
    );
    assert_eq!(tso, TsoRecord { reserved_end: 1 });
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

fn store_stats(capacity: u64, available: u64) -> StoreStats {
    StoreStats {
        capacity_bytes: capacity,
        available_bytes: available,
        replica_count: 1,
        observed_at: Instant::now(),
    }
}

fn epoch(version: u64, conf_ver: u64) -> RegionEpoch {
    RegionEpoch { version, conf_ver }
}

fn heartbeat_input(region: u64, peer_value: u64, store: u64) -> RegionHeartbeat {
    RegionHeartbeat {
        region: region_record(region, peer_value, store),
        leader: PeerRecord {
            id: peer_id(peer_value),
            store_id: store_id(store),
        },
        leader_term: 1,
        watermark: 1,
        compact_revision: 0,
        leader_last_log_index: Some(1),
        progress: vec![PeerProgressRecord {
            peer_id: peer_id(peer_value),
            matched_index: Some(1),
        }],
    }
}

fn scan_query(start: Option<&[u8]>, end: Option<&[u8]>, limit: u32) -> ScanQuery {
    ScanQuery {
        start: start.map(Bytes::copy_from_slice),
        end: end.map(Bytes::copy_from_slice),
        limit: NonZeroU32::new(limit).unwrap(),
    }
}

fn request_error<T: std::fmt::Debug>(result: Result<T, RequestError>) -> RequestError {
    match result {
        Ok(value) => panic!("expected a request error, got {value:?}"),
        Err(error) => error,
    }
}

fn assert_invalid_argument(error: RequestError, field: &str) {
    match error {
        RequestError::InvalidArgument { field: actual, .. } => assert_eq!(actual, field),
        other => panic!("expected invalid argument for {field}, got {other:?}"),
    }
}

fn route_ids(result: &ScanResult) -> Vec<RegionId> {
    let mut ids = Vec::new();
    for route in &result.routes {
        ids.push(route.region.id);
    }
    ids
}

fn add_region_fixture(metadata: &Metadata, record: RegionRecord) {
    let mut published = metadata.published.write().unwrap();
    let region_claim = record.id.meta_id();
    published.claims.insert(region_claim, IdKind::Region);
    for peer in &record.peers {
        let peer_claim = peer.id.meta_id();
        published.claims.insert(peer_claim, IdKind::Peer);
    }
    published.regions.insert(record).unwrap();
}

async fn open_bootstrapped(dir: &Path) -> Arc<Metadata> {
    let (metadata, _fatal, _allocator) = open_issued(dir).await;
    metadata
        .put_store(issued(2), client(2), peer(2))
        .await
        .unwrap();
    metadata.bootstrap(bootstrap_input(2, 3, 4)).await.unwrap();
    metadata
}

#[tokio::test]
async fn test_store_heartbeat_updates_statistics_only() {
    let dir = TempDir::new("store-heartbeat");
    let (metadata, _fatal, _allocator) = open_issued(dir.path()).await;
    metadata
        .put_store(issued(2), client(2), peer(2))
        .await
        .unwrap();

    let stats = store_stats(10, 5);
    let error = request_error(metadata.store_heartbeat(store_id(9), stats));
    match error {
        RequestError::StoreNotFound(id) => assert_eq!(id, store_id(9)),
        other => panic!("expected store not found, got {other:?}"),
    }
    assert_eq!(metadata.all_stores(), vec![store_record(2)]);

    let stats = store_stats(100, 101);
    let error = request_error(metadata.store_heartbeat(store_id(2), stats));
    assert_invalid_argument(error, "available_bytes");
    {
        let published = metadata.published.read().unwrap();
        let entry = published.stores.by_id.get(&store_id(2)).unwrap();
        assert!(entry.heartbeat.is_none());
    }

    let stats = store_stats(1_000, 400);
    let result = metadata.store_heartbeat(store_id(2), stats);
    assert!(result.is_ok());
    {
        let published = metadata.published.read().unwrap();
        let entry = published.stores.by_id.get(&store_id(2)).unwrap();
        assert_eq!(entry.heartbeat, Some(stats));
        assert_eq!(published.claims.len(), 1);
        assert!(published.regions.by_id.is_empty());
    }

    let updated = store_stats(2_000, 1_500);
    let result = metadata.store_heartbeat(store_id(2), updated);
    assert!(result.is_ok());
    assert_eq!(metadata.get_store(store_id(2)).unwrap(), store_record(2));
    assert_eq!(metadata.all_stores(), vec![store_record(2)]);
    {
        let published = metadata.published.read().unwrap();
        let entry = published.stores.by_id.get(&store_id(2)).unwrap();
        assert_eq!(entry.heartbeat, Some(updated));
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
    assert_eq!(metadata.get_store(store_id(2)).unwrap(), store_record(2));
    {
        let published = metadata.published.read().unwrap();
        let entry = published.stores.by_id.get(&store_id(2)).unwrap();
        assert!(entry.heartbeat.is_none());
        assert_eq!(published.claims.len(), 1);
        assert!(published.regions.by_id.is_empty());
    }
}

#[tokio::test]
async fn test_region_heartbeat_updates_runtime() {
    let dir = TempDir::new("region-heartbeat-apply");
    let metadata = open_bootstrapped(dir.path()).await;

    let route = metadata.get_region_by_id(region_id(3)).unwrap();
    assert_eq!(route.region, region_record(3, 4, 2));
    assert!(route.leader.is_none());
    assert!(route.leader_term.is_none());

    let unknown = heartbeat_input(9, 5, 2);
    match metadata.region_heartbeat(unknown) {
        Err(RequestError::RegionNotFound(Some(id))) => assert_eq!(id, region_id(9)),
        other => panic!("expected region not found, got {other:?}"),
    }

    let heartbeat = heartbeat_input(3, 4, 2);
    let outcome = metadata.region_heartbeat(heartbeat).unwrap();
    assert_eq!(outcome, HeartbeatOutcome::Applied);

    let route = metadata.get_region_by_id(region_id(3)).unwrap();
    let leader = route.leader.unwrap();
    assert_eq!(leader.id, peer_id(4));
    assert_eq!(leader.store_id, store_id(2));
    assert_eq!(route.leader_term, Some(1));
    {
        let published = metadata.published.read().unwrap();
        let entry = published.regions.by_id.get(&region_id(3)).unwrap();
        let runtime = entry.runtime.as_ref().unwrap();
        assert_eq!(runtime.watermark, 1);
        assert_eq!(runtime.compact_revision, 0);
        assert_eq!(runtime.leader_last_log_index, Some(1));
        assert_eq!(runtime.progress.len(), 1);
    }

    let mut refreshed = heartbeat_input(3, 4, 2);
    refreshed.leader_term = 2;
    refreshed.watermark = 9;
    refreshed.compact_revision = 3;
    refreshed.leader_last_log_index = None;
    refreshed.progress = Vec::new();
    let outcome = metadata.region_heartbeat(refreshed).unwrap();
    assert_eq!(outcome, HeartbeatOutcome::Applied);
    {
        let published = metadata.published.read().unwrap();
        let entry = published.regions.by_id.get(&region_id(3)).unwrap();
        assert_eq!(entry.record, region_record(3, 4, 2));
        let runtime = entry.runtime.as_ref().unwrap();
        assert_eq!(runtime.leader_term, 2);
        assert_eq!(runtime.watermark, 9);
        assert_eq!(runtime.compact_revision, 3);
        assert!(runtime.leader_last_log_index.is_none());
        assert!(runtime.progress.is_empty());
    }
    let route = metadata.get_region(b"/registry/a").unwrap();
    assert_eq!(route.leader_term, Some(2));
}

#[tokio::test]
async fn test_region_heartbeat_rejects_mismatched_region() {
    let dir = TempDir::new("region-heartbeat-mismatch");
    let metadata = open_bootstrapped(dir.path()).await;

    let mut cases: Vec<(RegionHeartbeat, &str)> = Vec::new();
    let mut case = heartbeat_input(3, 4, 2);
    case.region.start_key = Bytes::from_static(b"/registry0");
    cases.push((case, "region"));
    let mut case = heartbeat_input(3, 4, 2);
    case.region.end_key = Bytes::from_static(b"/registry1");
    cases.push((case, "region"));
    let mut case = heartbeat_input(3, 4, 2);
    case.region.peers = Vec::new();
    cases.push((case, "region"));
    let mut case = heartbeat_input(3, 4, 2);
    case.leader = PeerRecord {
        id: peer_id(9),
        store_id: store_id(2),
    };
    cases.push((case, "region.leader"));
    let mut case = heartbeat_input(3, 4, 2);
    case.leader_term = 0;
    cases.push((case, "leader_term"));
    let mut case = heartbeat_input(3, 4, 2);
    case.watermark = -1;
    cases.push((case, "watermark"));
    let mut case = heartbeat_input(3, 4, 2);
    case.compact_revision = -1;
    cases.push((case, "compact_revision"));
    let mut case = heartbeat_input(3, 4, 2);
    case.progress = vec![PeerProgressRecord {
        peer_id: peer_id(9),
        matched_index: None,
    }];
    cases.push((case, "progress"));
    let mut case = heartbeat_input(3, 4, 2);
    case.progress.push(PeerProgressRecord {
        peer_id: peer_id(4),
        matched_index: Some(2),
    });
    cases.push((case, "progress"));

    for (case, field) in cases {
        let error = request_error(metadata.region_heartbeat(case));
        assert_invalid_argument(error, field);
    }
    {
        let published = metadata.published.read().unwrap();
        let entry = published.regions.by_id.get(&region_id(3)).unwrap();
        assert_eq!(entry.record, region_record(3, 4, 2));
        assert!(entry.runtime.is_none());
    }
    drop(metadata);

    let (metadata, _allocator) = reopen(dir.path()).await;
    let published = metadata.published.read().unwrap();
    let entry = published.regions.by_id.get(&region_id(3)).unwrap();
    assert_eq!(entry.record, region_record(3, 4, 2));
    assert!(entry.runtime.is_none());
}

#[tokio::test]
async fn test_region_heartbeat_n3_peers() {
    let dir = TempDir::new("region-heartbeat-n3");
    let (metadata, _fatal, _allocator) = open_issued(dir.path()).await;
    for store in [2u64, 3, 4] {
        metadata
            .put_store(issued(store), client(store), peer(store))
            .await
            .unwrap();
    }
    metadata
        .bootstrap(bootstrap_input_peers(2, 5, &[(6, 2), (7, 3), (8, 4)]))
        .await
        .unwrap();

    let mut reordered = RegionHeartbeat {
        region: region_record_peers(5, &[(8, 4), (6, 2), (7, 3)]),
        leader: PeerRecord {
            id: peer_id(6),
            store_id: store_id(2),
        },
        leader_term: 2,
        watermark: 9,
        compact_revision: 0,
        leader_last_log_index: Some(4),
        progress: vec![
            PeerProgressRecord {
                peer_id: peer_id(8),
                matched_index: Some(3),
            },
            PeerProgressRecord {
                peer_id: peer_id(7),
                matched_index: Some(2),
            },
        ],
    };
    let outcome = metadata.region_heartbeat(reordered.clone()).unwrap();
    assert_eq!(outcome, HeartbeatOutcome::Applied);
    let route = metadata.get_region_by_id(region_id(5)).unwrap();
    assert_eq!(route.leader.unwrap().id, peer_id(6));
    assert_eq!(route.leader_term, Some(2));

    reordered.leader_term = 3;
    reordered.region.peers = vec![
        PeerRecord {
            id: peer_id(6),
            store_id: store_id(2),
        },
        PeerRecord {
            id: peer_id(7),
            store_id: store_id(3),
        },
        PeerRecord {
            id: peer_id(7),
            store_id: store_id(3),
        },
    ];
    let error = request_error(metadata.region_heartbeat(reordered.clone()));
    assert_invalid_argument(error, "region");

    reordered.region.peers = region_record_peers(5, &[(6, 2), (7, 3), (9, 4)]).peers;
    let error = request_error(metadata.region_heartbeat(reordered.clone()));
    assert_invalid_argument(error, "region");

    reordered.region.peers = region_record_peers(5, &[(6, 2), (7, 3), (8, 4)]).peers;
    reordered.progress = vec![PeerProgressRecord {
        peer_id: peer_id(9),
        matched_index: Some(1),
    }];
    let error = request_error(metadata.region_heartbeat(reordered.clone()));
    assert_invalid_argument(error, "progress");

    reordered.progress = Vec::new();
    let outcome = metadata.region_heartbeat(reordered).unwrap();
    assert_eq!(outcome, HeartbeatOutcome::Applied);
    {
        let published = metadata.published.read().unwrap();
        let entry = published.regions.by_id.get(&region_id(5)).unwrap();
        assert_eq!(entry.runtime.as_ref().unwrap().leader_term, 3);
        assert_eq!(entry.record.peers.len(), 3);
    }
}

#[tokio::test]
async fn test_region_heartbeat_epoch_and_term_monotonicity() {
    let dir = TempDir::new("region-heartbeat-epoch");
    let metadata = open_bootstrapped(dir.path()).await;

    let mut applied = heartbeat_input(3, 4, 2);
    applied.leader_term = 5;
    applied.watermark = 40;
    let outcome = metadata.region_heartbeat(applied).unwrap();
    assert_eq!(outcome, HeartbeatOutcome::Applied);

    for (version, conf_ver) in [(2u64, 1u64), (1, 2), (2, 2)] {
        let mut case = heartbeat_input(3, 4, 2);
        case.region.epoch = epoch(version, conf_ver);
        match metadata.region_heartbeat(case) {
            Err(RequestError::EpochMismatch { requested, current }) => {
                assert_eq!(requested, epoch(version, conf_ver));
                assert_eq!(current, epoch(1, 1));
            }
            other => panic!("expected epoch mismatch, got {other:?}"),
        }
    }

    for (version, conf_ver) in [(0u64, 0u64), (1, 0), (0, 1)] {
        let mut case = heartbeat_input(3, 4, 2);
        case.region.epoch = epoch(version, conf_ver);
        case.leader_term = 9;
        let outcome = metadata.region_heartbeat(case).unwrap();
        assert_eq!(outcome, HeartbeatOutcome::StaleDropped);
    }

    let mut regressed = heartbeat_input(3, 4, 2);
    regressed.leader_term = 4;
    regressed.watermark = 99;
    let outcome = metadata.region_heartbeat(regressed).unwrap();
    assert_eq!(outcome, HeartbeatOutcome::StaleDropped);
    {
        let published = metadata.published.read().unwrap();
        let entry = published.regions.by_id.get(&region_id(3)).unwrap();
        let runtime = entry.runtime.as_ref().unwrap();
        assert_eq!(runtime.leader_term, 5);
        assert_eq!(runtime.watermark, 40);
    }

    let mut equal = heartbeat_input(3, 4, 2);
    equal.leader_term = 5;
    equal.watermark = 41;
    let outcome = metadata.region_heartbeat(equal).unwrap();
    assert_eq!(outcome, HeartbeatOutcome::Applied);

    let mut advanced = heartbeat_input(3, 4, 2);
    advanced.leader_term = 6;
    let outcome = metadata.region_heartbeat(advanced).unwrap();
    assert_eq!(outcome, HeartbeatOutcome::Applied);
    {
        let published = metadata.published.read().unwrap();
        let entry = published.regions.by_id.get(&region_id(3)).unwrap();
        let runtime = entry.runtime.as_ref().unwrap();
        assert_eq!(runtime.leader_term, 6);
        assert_eq!(runtime.watermark, 1);
    }
    drop(metadata);

    let (metadata, _allocator) = reopen(dir.path()).await;
    let published = metadata.published.read().unwrap();
    let entry = published.regions.by_id.get(&region_id(3)).unwrap();
    assert!(entry.runtime.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_region_heartbeat_concurrent_terms_never_regress() {
    let dir = TempDir::new("region-heartbeat-concurrent");
    let metadata = open_bootstrapped(dir.path()).await;
    let mut tasks = Vec::new();
    for term in 1..=8u64 {
        let metadata = Arc::clone(&metadata);
        tasks.push(tokio::spawn(async move {
            let mut heartbeat = heartbeat_input(3, 4, 2);
            heartbeat.leader_term = term;
            metadata.region_heartbeat(heartbeat)
        }));
    }
    for task in tasks {
        task.await.unwrap().unwrap();
    }
    let published = metadata.published.read().unwrap();
    let entry = published.regions.by_id.get(&region_id(3)).unwrap();
    let runtime = entry.runtime.as_ref().unwrap();
    assert_eq!(runtime.leader_term, 8);
}

#[tokio::test]
async fn test_get_region_routes_finite_intervals() {
    let dir = TempDir::new("get-region");
    let metadata = open_bootstrapped(dir.path()).await;

    let error = request_error(metadata.get_region(b""));
    assert_invalid_argument(error, "key");

    let misses: [&[u8]; 5] = [b"/", b"/r", b"/registry0", b"/registry0a", b"/s"];
    for key in misses {
        let error = request_error(metadata.get_region(key));
        match error {
            RequestError::RegionNotFound(None) => {}
            other => panic!("expected a region miss for {key:?}, got {other:?}"),
        }
    }

    let route = metadata.get_region(b"/registry/").unwrap();
    assert_eq!(route.region, region_record(3, 4, 2));
    assert!(route.leader.is_none());
    assert!(route.leader_term.is_none());

    let route = metadata.get_region(b"/registry/z").unwrap();
    assert_eq!(route.region, region_record(3, 4, 2));

    let heartbeat = heartbeat_input(3, 4, 2);
    let outcome = metadata.region_heartbeat(heartbeat).unwrap();
    assert_eq!(outcome, HeartbeatOutcome::Applied);
    let route = metadata.get_region(b"/registry/z").unwrap();
    let leader = route.leader.unwrap();
    assert_eq!(leader.id, peer_id(4));
    assert_eq!(route.leader_term, Some(1));
}

#[tokio::test]
async fn test_get_region_by_id_routes_static_region() {
    let dir = TempDir::new("get-region-by-id");
    let metadata = open_bootstrapped(dir.path()).await;

    let error = request_error(metadata.get_region_by_id(region_id(9)));
    match error {
        RequestError::RegionNotFound(Some(id)) => assert_eq!(id, region_id(9)),
        other => panic!("expected region not found, got {other:?}"),
    }

    let route = metadata.get_region_by_id(region_id(3)).unwrap();
    assert_eq!(route.region, region_record(3, 4, 2));
    assert!(route.leader.is_none());
    assert!(route.leader_term.is_none());
}

#[tokio::test]
async fn test_scan_regions_filters_sorts_limits_and_more() {
    let dir = TempDir::new("scan-regions");
    let metadata = open_bootstrapped(dir.path()).await;
    let second = RegionRecord {
        id: region_id(5),
        start_key: Bytes::from_static(b"/registry0"),
        end_key: Bytes::from_static(b"/registry1"),
        epoch: epoch(1, 1),
        peers: vec![PeerRecord {
            id: peer_id(6),
            store_id: store_id(2),
        }],
    };
    let third = RegionRecord {
        id: region_id(7),
        start_key: Bytes::from_static(b"/registry1"),
        end_key: Bytes::from_static(b"/registry2"),
        epoch: epoch(1, 1),
        peers: vec![PeerRecord {
            id: peer_id(8),
            store_id: store_id(2),
        }],
    };
    add_region_fixture(&metadata, second);
    add_region_fixture(&metadata, third);

    let everything = vec![region_id(3), region_id(5), region_id(7)];
    let head = vec![region_id(3)];
    let tail = vec![region_id(5), region_id(7)];

    let query = scan_query(None, None, 10);
    let result = metadata.scan_regions(query).unwrap();
    assert_eq!(route_ids(&result), everything);
    assert!(!result.more);
    let static_route = &result.routes[0];
    assert!(static_route.leader.is_none());
    assert!(static_route.leader_term.is_none());

    let first_two = vec![region_id(3), region_id(5)];
    let query = scan_query(None, None, 2);
    let result = metadata.scan_regions(query).unwrap();
    assert_eq!(route_ids(&result), first_two);
    assert!(result.more);

    let first = vec![region_id(3)];
    let query = scan_query(None, None, 1);
    let result = metadata.scan_regions(query).unwrap();
    assert_eq!(route_ids(&result), first);
    assert!(result.more);

    let query = scan_query(None, None, 3);
    let result = metadata.scan_regions(query).unwrap();
    assert_eq!(route_ids(&result), everything);
    assert!(!result.more);

    let first_tail = vec![region_id(5)];
    let query = scan_query(Some(b"/registry0"), Some(b"/registry2"), 1);
    let result = metadata.scan_regions(query).unwrap();
    assert_eq!(route_ids(&result), first_tail);
    assert!(result.more);

    let query = scan_query(Some(b"/registry0"), None, 1);
    let result = metadata.scan_regions(query).unwrap();
    assert_eq!(route_ids(&result), first_tail);
    assert!(result.more);

    let query = scan_query(Some(b"/registry0"), Some(b"/registry2"), 2);
    let result = metadata.scan_regions(query).unwrap();
    assert_eq!(route_ids(&result), tail);
    assert!(!result.more);

    let query = scan_query(None, None, 10_000);
    let result = metadata.scan_regions(query).unwrap();
    assert_eq!(route_ids(&result), everything);

    let query = scan_query(Some(b"/registry0"), Some(b"/registry2"), 10);
    let result = metadata.scan_regions(query).unwrap();
    assert_eq!(route_ids(&result), tail);
    assert!(!result.more);

    let query = scan_query(Some(b"/registry/"), Some(b"/registry0"), 10);
    let result = metadata.scan_regions(query).unwrap();
    assert_eq!(route_ids(&result), head);
    assert!(!result.more);

    let query = scan_query(Some(b"/a"), Some(b"/b"), 10);
    let result = metadata.scan_regions(query).unwrap();
    assert!(result.routes.is_empty());
    assert!(!result.more);

    let last = vec![region_id(7)];
    let query = scan_query(Some(b"/registry1"), None, 10);
    let result = metadata.scan_regions(query).unwrap();
    assert_eq!(route_ids(&result), last);
    assert!(!result.more);

    let query = scan_query(None, Some(b"/registry0"), 10);
    let result = metadata.scan_regions(query).unwrap();
    assert_eq!(route_ids(&result), head);
    assert!(!result.more);

    let query = scan_query(None, None, 10_001);
    let error = request_error(metadata.scan_regions(query));
    assert_invalid_argument(error, "limit");

    let query = scan_query(Some(b"/registry1"), Some(b"/registry1"), 10);
    let error = request_error(metadata.scan_regions(query));
    assert_invalid_argument(error, "end");

    let query = scan_query(Some(b"/registry2"), Some(b"/registry1"), 10);
    let error = request_error(metadata.scan_regions(query));
    assert_invalid_argument(error, "end");
}

#[tokio::test]
async fn test_soft_state_clears_on_reopen() {
    let dir = TempDir::new("soft-state-reopen");
    let metadata = open_bootstrapped(dir.path()).await;

    let stats = store_stats(1_000, 200);
    let result = metadata.store_heartbeat(store_id(2), stats);
    assert!(result.is_ok());
    let mut heartbeat = heartbeat_input(3, 4, 2);
    heartbeat.leader_term = 3;
    heartbeat.watermark = 12;
    let outcome = metadata.region_heartbeat(heartbeat).unwrap();
    assert_eq!(outcome, HeartbeatOutcome::Applied);
    {
        let published = metadata.published.read().unwrap();
        let store = published.stores.by_id.get(&store_id(2)).unwrap();
        assert_eq!(store.heartbeat, Some(stats));
        let entry = published.regions.by_id.get(&region_id(3)).unwrap();
        assert!(entry.runtime.is_some());
    }
    drop(metadata);

    let (metadata, _allocator) = reopen(dir.path()).await;
    assert!(metadata.is_bootstrapped());
    assert_eq!(metadata.get_store(store_id(2)).unwrap(), store_record(2));
    {
        let published = metadata.published.read().unwrap();
        let store = published.stores.by_id.get(&store_id(2)).unwrap();
        assert!(store.heartbeat.is_none());
        let entry = published.regions.by_id.get(&region_id(3)).unwrap();
        assert_eq!(entry.record, region_record(3, 4, 2));
        assert!(entry.runtime.is_none());
    }
    let route = metadata.get_region(b"/registry/a").unwrap();
    assert!(route.leader.is_none());
    assert!(route.leader_term.is_none());
}
