use std::fs;
use std::future::Future;
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::task::{Context, Poll, Waker};

use super::*;
use crate::allocator::Allocator;
const CLUSTER: u64 = 7;
const ADVERTISE: &str = "127.0.0.1:2379";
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

fn address(value: &str) -> CanonicalAddress {
    CanonicalAddress::parse(value).unwrap()
}

fn client(id: u64) -> CanonicalAddress {
    address(&format!("10.0.0.{id}:2379"))
}

fn peer(id: u64) -> CanonicalAddress {
    address(&format!("10.0.0.{id}:2380"))
}

fn store_record(id: u64) -> StoreRecord {
    StoreRecord {
        id: store_id(id),
        client_address: client(id),
        peer_address: peer(id),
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

fn config(dir: &Path, cluster_id: u64, advertise: &str) -> Config {
    Config::new(
        cluster_id,
        "127.0.0.1:0".parse().unwrap(),
        advertise,
        dir.to_path_buf(),
    )
    .unwrap()
    .with_bootstrap_peers(1)
    .unwrap()
}

fn config_n3(dir: &Path, cluster_id: u64, advertise: &str) -> Config {
    Config::new(
        cluster_id,
        "127.0.0.1:0".parse().unwrap(),
        advertise,
        dir.to_path_buf(),
    )
    .unwrap()
}

async fn open_config(
    config: &Config,
) -> (
    Arc<Metadata>,
    Arc<Allocator>,
    Arc<FatalState>,
    AllocatorRecord,
) {
    let fatal = FatalState::new();
    let (metadata, initial, _tso) = Metadata::open(config, Arc::clone(&fatal)).await.unwrap();
    let allocator = Allocator::new(Arc::clone(&metadata), initial);
    (metadata, allocator, fatal, initial)
}

async fn open(
    dir: &Path,
) -> (
    Arc<Metadata>,
    Arc<Allocator>,
    Arc<FatalState>,
    AllocatorRecord,
) {
    open_config(&config(dir, CLUSTER, ADVERTISE)).await
}

async fn open_issued(
    dir: &Path,
) -> (
    Arc<Metadata>,
    Arc<Allocator>,
    Arc<FatalState>,
    AllocatorRecord,
) {
    let (metadata, _initial_alloc, fatal, _initial) = open(dir).await;
    let record = AllocatorRecord {
        issued_end: ISSUED_END,
    };
    metadata.persist_allocator(record).await.unwrap();
    let allocator = Allocator::new(Arc::clone(&metadata), record);
    (metadata, allocator, fatal, record)
}

async fn reopen(dir: &Path) -> (Arc<Metadata>, Arc<Allocator>, AllocatorRecord) {
    let (metadata, allocator, _fatal, record) = open(dir).await;
    (metadata, allocator, record)
}

async fn open_error(dir: &Path, cluster_id: u64) -> StartupError {
    match Metadata::open(&config(dir, cluster_id, ADVERTISE), FatalState::new()).await {
        Err(error) => error,
        Ok(_) => panic!("expected startup rejection"),
    }
}

async fn bootstrap_error(
    metadata: &Arc<Metadata>,
    allocator: &Arc<Allocator>,
    store: StoreId,
) -> OperationError {
    match metadata.bootstrap(allocator, store).await {
        Err(error) => error,
        Ok(outcome) => panic!("expected bootstrap rejection, got {outcome:?}"),
    }
}

async fn bootstrap_ready(
    metadata: &Arc<Metadata>,
    allocator: &Arc<Allocator>,
    store: StoreId,
) -> RegionRecord {
    match metadata.bootstrap(allocator, store).await.unwrap() {
        BootstrapOutcome::Ready(region) => region,
        BootstrapOutcome::Pending => panic!("expected bootstrap ready"),
    }
}

fn occupied(result: Result<StoreRecord, OperationError>) -> (CanonicalAddress, StoreId) {
    match result {
        Err(OperationError::Request(RequestError::AddressOccupied { address, owner })) => {
            (address, owner)
        }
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
    let (metadata, alloc, _fatal, allocator) = open(dir.path()).await;
    assert_eq!(allocator, AllocatorRecord { issued_end: 1 });
    assert_eq!(metadata.cluster_id(), ClusterId::try_from(CLUSTER).unwrap());
    assert_eq!(metadata.member().id, SCHEDULER_MEMBER_ID);
    assert_eq!(metadata.member().address.to_string(), ADVERTISE);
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
        assert!(published.stores.address_owner.is_empty());
        assert!(published.regions.by_id.is_empty());
        assert!(published.regions.by_start.is_empty());
    }
    drop((metadata, alloc));

    let (metadata, _alloc, allocator) = reopen(dir.path()).await;
    assert_eq!(allocator, AllocatorRecord { issued_end: 1 });
    assert!(!metadata.is_bootstrapped());
}

#[tokio::test]
async fn test_open_restores_hard_state_and_current_member() {
    let dir = TempDir::new("open-restore");
    let (metadata, allocator, _fatal, _record) = open_issued(dir.path()).await;
    let store = metadata
        .put_store(issued(2), client(2), peer(2))
        .await
        .unwrap();
    let region = bootstrap_ready(&metadata, &allocator, store_id(2)).await;
    let bootstrap = BootstrapRecord {
        region: region.clone(),
    };
    assert_eq!(store, store_record(2));
    assert_eq!(
        region.peers,
        vec![PeerRecord {
            id: peer_id(17),
            store_id: store_id(2)
        }]
    );
    drop((metadata, allocator));

    let (metadata, allocator, _fatal, record) =
        open_config(&config(dir.path(), CLUSTER, "127.0.0.1:2380")).await;
    assert_eq!(
        record,
        AllocatorRecord {
            issued_end: ISSUED_END + 2
        }
    );
    assert_eq!(metadata.member().address.to_string(), "127.0.0.1:2380");
    assert!(metadata.is_bootstrapped());
    assert!(matches!(
        metadata.get_store(store_id(2)),
        Err(RequestError::StoreNotFound(_))
    ));
    assert!(metadata.all_stores().is_empty());
    {
        let published = metadata.published.read().unwrap();
        assert_eq!(published.bootstrap.as_ref(), Some(&bootstrap));
        let entry = published.regions.by_id.get(&region.id).unwrap();
        assert_eq!(entry.record, region);
        assert!(entry.runtime.is_none());
        assert_eq!(
            published.regions.by_start.get(b"/registry/".as_slice()),
            Some(&region.id)
        );
        assert_eq!(published.claims.len(), 3);
        assert_eq!(published.claims.get(&meta(2)), Some(&IdKind::Store));
        assert_eq!(
            published.claims.get(&region.id.meta_id()),
            Some(&IdKind::Region)
        );
        assert_eq!(
            published.claims.get(&peer_id(17).meta_id()),
            Some(&IdKind::Peer)
        );
        assert!(published.stores.address_owner.is_empty());
    }
    assert_eq!(
        bootstrap_ready(&metadata, &allocator, store_id(2)).await,
        region
    );
    assert!(matches!(
        metadata
            .put_store(issued(region.id.get()), client(3), peer(3))
            .await,
        Err(OperationError::Request(
            RequestError::InvalidArgument { .. }
        ))
    ));
    match bootstrap_error(&metadata, &allocator, store_id(5)).await {
        OperationError::Request(RequestError::AlreadyBootstrapped(record)) => {
            assert_eq!(record, bootstrap);
            assert_eq!(record.region.id, region.id);
            assert_eq!(record.region.peers[0].id, peer_id(17));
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
    let (metadata, alloc, _fatal, _allocator) = open_issued(dir.path()).await;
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
            .put_store(issued(2), expected.client_address, expected.peer_address)
            .await
            .unwrap(),
        expected
    );
    {
        let published = metadata.published.read().unwrap();
        assert_eq!(published.claims.get(&meta(2)), Some(&IdKind::Store));
        assert_eq!(
            published.stores.address_owner.get(&client(2)),
            Some(&store_id(2))
        );
        assert_eq!(
            published.stores.address_owner.get(&peer(2)),
            Some(&store_id(2))
        );
    }
    drop((metadata, alloc));

    let (metadata, _alloc, allocator) = reopen(dir.path()).await;
    assert_eq!(
        allocator,
        AllocatorRecord {
            issued_end: ISSUED_END
        }
    );
    assert!(metadata.all_stores().is_empty());
    assert!(matches!(
        metadata.get_store(store_id(2)),
        Err(RequestError::StoreNotFound(_))
    ));
    assert_eq!(
        metadata
            .put_store(issued(2), expected.client_address, expected.peer_address)
            .await
            .unwrap(),
        expected
    );
    assert_eq!(metadata.get_store(store_id(2)).unwrap(), expected);
}

#[tokio::test]
async fn test_put_store_relocates_same_id() {
    let dir = TempDir::new("put-store-relocate");
    let (metadata, alloc, _fatal, _allocator) = open_issued(dir.path()).await;
    metadata
        .put_store(issued(2), client(2), peer(2))
        .await
        .unwrap();
    let moved = StoreRecord {
        id: store_id(2),
        client_address: address("127.0.0.2:2379"),
        peer_address: address("127.0.0.2:2380"),
    };
    assert_eq!(
        metadata
            .put_store(issued(2), moved.client_address, moved.peer_address)
            .await
            .unwrap(),
        moved
    );
    assert_eq!(metadata.all_stores(), vec![moved.clone()]);
    {
        let published = metadata.published.read().unwrap();
        assert_eq!(published.stores.address_owner.get(&client(2)), None);
        assert_eq!(published.stores.address_owner.get(&peer(2)), None);
        assert_eq!(
            published.stores.address_owner.get(&moved.client_address),
            Some(&store_id(2))
        );
        assert_eq!(
            published.stores.address_owner.get(&moved.peer_address),
            Some(&store_id(2))
        );
        assert_eq!(published.claims.len(), 1);
    }
    let swapped = StoreRecord {
        id: store_id(2),
        client_address: moved.peer_address,
        peer_address: moved.client_address,
    };
    assert_eq!(
        metadata
            .put_store(issued(2), swapped.client_address, swapped.peer_address)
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
    drop((metadata, alloc));

    let (metadata, _alloc, _allocator) = reopen(dir.path()).await;
    assert!(metadata.all_stores().is_empty());
    metadata
        .put_store(issued(2), client(2), peer(2))
        .await
        .unwrap();
    assert_eq!(metadata.get_store(store_id(2)).unwrap(), store_record(2));
}

#[tokio::test]
async fn test_put_store_reports_url_conflicts() {
    let dir = TempDir::new("put-store-conflicts");
    let (metadata, alloc, _fatal, _allocator) = open_issued(dir.path()).await;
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
    drop((metadata, alloc));

    let (metadata, _alloc, _allocator) = reopen(dir.path()).await;
    assert!(metadata.all_stores().is_empty());
    metadata
        .put_store(issued(2), client(2), peer(2))
        .await
        .unwrap();
    metadata
        .put_store(issued(3), client(3), peer(3))
        .await
        .unwrap();
    assert_eq!(
        metadata.all_stores(),
        vec![store_record(2), store_record(3)]
    );
}

#[tokio::test]
async fn test_put_store_rejects_id_claimed_by_region() {
    let dir = TempDir::new("put-store-claimed-id");
    let (metadata, allocator, _fatal, _record) = open_issued(dir.path()).await;
    metadata
        .put_store(issued(2), client(2), peer(2))
        .await
        .unwrap();
    let region = bootstrap_ready(&metadata, &allocator, store_id(2)).await;

    for id in [region.id.get(), region.peers[0].id.get()] {
        assert!(matches!(
            metadata.put_store(issued(id), client(id), peer(id)).await,
            Err(OperationError::Request(
                RequestError::InvalidArgument { .. }
            ))
        ));
    }
    assert_eq!(metadata.all_stores(), vec![store_record(2)]);
    drop((metadata, allocator));

    let (metadata, _allocator, _record) = reopen(dir.path()).await;
    assert_eq!(
        metadata.published.read().unwrap().claims.get(&meta(2)),
        Some(&IdKind::Store)
    );
    assert!(metadata.is_bootstrapped());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_put_store_concurrent_url_claim_has_single_winner() {
    let dir = TempDir::new("put-store-concurrent-claim");
    let (metadata, alloc, _fatal, _allocator) = open_issued(dir.path()).await;
    let contested = address("127.0.0.3:2379");
    let mut tasks = Vec::new();
    for id in 2..10u64 {
        let metadata = Arc::clone(&metadata);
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
    assert_eq!(winner.client_address, contested);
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
    drop((metadata, alloc));

    let (metadata, _alloc, allocator) = reopen(dir.path()).await;
    assert_eq!(
        allocator,
        AllocatorRecord {
            issued_end: ISSUED_END
        }
    );
    assert_eq!(
        store_claims(&metadata),
        std::collections::BTreeSet::from([winner.id.meta_id()])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_put_store_concurrent_same_record() {
    let dir = TempDir::new("put-store-concurrent-same");
    let (metadata, alloc, _fatal, _allocator) = open_issued(dir.path()).await;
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
        assert_eq!(published.stores.address_owner.len(), 2);
    }
    drop((metadata, alloc));

    let (metadata, _alloc, _allocator) = reopen(dir.path()).await;
    assert_eq!(
        store_claims(&metadata),
        std::collections::BTreeSet::from([meta(2)])
    );
}

#[tokio::test]
async fn test_bootstrap_publishes_region_and_claims() {
    let dir = TempDir::new("bootstrap-commit");
    let (metadata, allocator, _fatal, _record) = open_issued(dir.path()).await;
    metadata
        .put_store(issued(2), client(2), peer(2))
        .await
        .unwrap();
    let region = bootstrap_ready(&metadata, &allocator, store_id(2)).await;
    let record = BootstrapRecord {
        region: region.clone(),
    };
    assert!(metadata.is_bootstrapped());
    assert_eq!(
        bootstrap_ready(&metadata, &allocator, store_id(2)).await,
        region
    );
    assert_eq!(metadata.get_store(store_id(2)).unwrap(), store_record(2));
    {
        let published = metadata.published.read().unwrap();
        assert_eq!(published.bootstrap.as_ref(), Some(&record));
        let entry = published.regions.by_id.get(&region.id).unwrap();
        assert_eq!(entry.record, region);
        assert!(entry.runtime.is_none());
        assert_eq!(
            published.regions.by_start.get(b"/registry/".as_slice()),
            Some(&region.id)
        );
        assert_eq!(published.claims.len(), 3);
        assert_eq!(
            published.claims.get(&region.id.meta_id()),
            Some(&IdKind::Region)
        );
        assert_eq!(
            published.claims.get(&region.peers[0].id.meta_id()),
            Some(&IdKind::Peer)
        );
    }
    drop((metadata, allocator));

    let (metadata, allocator, alloc_record) = reopen(dir.path()).await;
    assert_eq!(
        alloc_record,
        AllocatorRecord {
            issued_end: ISSUED_END + 2
        }
    );
    assert!(metadata.is_bootstrapped());
    assert_eq!(
        bootstrap_ready(&metadata, &allocator, store_id(2)).await,
        region
    );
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
    let (metadata, init_alloc, _fatal, _record) =
        open_config(&config_n3(dir.path(), CLUSTER, ADVERTISE)).await;
    drop(init_alloc);
    let alloc_record = AllocatorRecord {
        issued_end: ISSUED_END,
    };
    metadata.persist_allocator(alloc_record).await.unwrap();
    let allocator = Allocator::new(Arc::clone(&metadata), alloc_record);

    metadata
        .put_store(issued(2), client(2), peer(2))
        .await
        .unwrap();
    assert_eq!(
        metadata.bootstrap(&allocator, store_id(2)).await.unwrap(),
        BootstrapOutcome::Pending
    );
    metadata
        .put_store(issued(3), client(3), peer(3))
        .await
        .unwrap();
    assert_eq!(
        metadata.bootstrap(&allocator, store_id(3)).await.unwrap(),
        BootstrapOutcome::Pending
    );
    metadata
        .put_store(issued(4), client(4), peer(4))
        .await
        .unwrap();
    let region = bootstrap_ready(&metadata, &allocator, store_id(4)).await;
    assert_eq!(
        bootstrap_ready(&metadata, &allocator, store_id(2)).await,
        region
    );
    assert_eq!(
        bootstrap_ready(&metadata, &allocator, store_id(3)).await,
        region
    );
    assert!(metadata.is_bootstrapped());
    assert_eq!(region.peers.len(), 3);
    assert_eq!(
        region.peers.iter().map(|p| p.store_id).collect::<Vec<_>>(),
        vec![store_id(2), store_id(3), store_id(4)]
    );
    {
        let published = metadata.published.read().unwrap();
        assert_eq!(published.claims.len(), 7);
        assert_eq!(
            published.claims.get(&region.id.meta_id()),
            Some(&IdKind::Region)
        );
        for p in &region.peers {
            assert_eq!(published.claims.get(&p.id.meta_id()), Some(&IdKind::Peer));
        }
        let entry = published.regions.by_id.get(&region.id).unwrap();
        assert_eq!(entry.record.peers.len(), 3);
    }
    assert_eq!(
        metadata.get_region_by_id(region.id).unwrap().region.peers,
        region.peers
    );
    drop((metadata, allocator));

    let (metadata, allocator, _fatal, _rec) =
        open_config(&config_n3(dir.path(), CLUSTER, ADVERTISE)).await;
    assert!(metadata.is_bootstrapped());
    assert!(metadata.all_stores().is_empty());
    assert_eq!(
        store_claims(&metadata),
        std::collections::BTreeSet::from([meta(2), meta(3), meta(4)])
    );
    let restored = metadata.get_region_by_id(region.id).unwrap();
    assert_eq!(restored.region.peers, region.peers);
    assert!(restored.leader.is_none());
    {
        let published = metadata.published.read().unwrap();
        assert_eq!(published.claims.len(), 7);
    }
    assert_eq!(
        bootstrap_ready(&metadata, &allocator, store_id(2)).await,
        region
    );
}

#[tokio::test]
async fn test_bootstrap_rejects_unregistered_stores() {
    let dir = TempDir::new("bootstrap-invalid");
    let (metadata, allocator, _fatal, _record) = open_issued(dir.path()).await;
    metadata
        .put_store(issued(2), client(2), peer(2))
        .await
        .unwrap();
    metadata
        .put_store(issued(5), client(5), peer(5))
        .await
        .unwrap();

    assert!(matches!(
        bootstrap_error(&metadata, &allocator, store_id(3)).await,
        OperationError::Request(RequestError::StoreNotFound(_))
    ));
    assert!(!metadata.is_bootstrapped());
    {
        let published = metadata.published.read().unwrap();
        assert_eq!(published.claims.len(), 2);
        assert!(published.regions.by_id.is_empty());
        assert!(published.regions.by_start.is_empty());
    }
    drop((metadata, allocator));

    let (metadata, _allocator, _record) = reopen(dir.path()).await;
    assert!(!metadata.is_bootstrapped());
    assert!(metadata.all_stores().is_empty());
    assert_eq!(
        store_claims(&metadata),
        std::collections::BTreeSet::from([meta(2), meta(5)])
    );
    assert_eq!(metadata.published.read().unwrap().claims.len(), 2);
}

#[tokio::test]
async fn test_bootstrap_conflicts_with_winner() {
    let dir = TempDir::new("bootstrap-conflict");
    let (metadata, allocator, _fatal, _record) = open_issued(dir.path()).await;
    metadata
        .put_store(issued(2), client(2), peer(2))
        .await
        .unwrap();
    metadata
        .put_store(issued(3), client(3), peer(3))
        .await
        .unwrap();
    let winner = bootstrap_ready(&metadata, &allocator, store_id(2)).await;
    let winner_record = BootstrapRecord {
        region: winner.clone(),
    };

    match bootstrap_error(&metadata, &allocator, store_id(3)).await {
        OperationError::Request(RequestError::AlreadyBootstrapped(record)) => {
            assert_eq!(record, winner_record)
        }
        other => panic!("expected the winning record, got {other:?}"),
    }
    assert_eq!(
        bootstrap_ready(&metadata, &allocator, store_id(2)).await,
        winner
    );
    {
        let published = metadata.published.read().unwrap();
        assert_eq!(published.claims.len(), 4);
        assert_eq!(published.claims.get(&meta(2)), Some(&IdKind::Store));
        assert_eq!(published.claims.get(&meta(3)), Some(&IdKind::Store));
        assert_eq!(
            published.claims.get(&winner.id.meta_id()),
            Some(&IdKind::Region)
        );
        assert_eq!(
            published.claims.get(&winner.peers[0].id.meta_id()),
            Some(&IdKind::Peer)
        );
    }
    drop((metadata, allocator));

    let (metadata, allocator, _record) = reopen(dir.path()).await;
    assert!(metadata.is_bootstrapped());
    assert_eq!(
        bootstrap_ready(&metadata, &allocator, store_id(2)).await,
        winner
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_bootstrap_concurrent_unique_winner() {
    let dir = TempDir::new("bootstrap-concurrent");
    let (metadata, init_alloc, _fatal, _record) =
        open_config(&config_n3(dir.path(), CLUSTER, ADVERTISE)).await;
    drop(init_alloc);
    let alloc_record = AllocatorRecord {
        issued_end: ISSUED_END,
    };
    metadata.persist_allocator(alloc_record).await.unwrap();
    let allocator = Allocator::new(Arc::clone(&metadata), alloc_record);
    for store in [2u64, 3, 4] {
        metadata
            .put_store(issued(store), client(store), peer(store))
            .await
            .unwrap();
    }
    let mut tasks = Vec::new();
    for store in [2u64, 3, 4, 2, 3, 4] {
        let metadata = Arc::clone(&metadata);
        let allocator = Arc::clone(&allocator);
        tasks.push(tokio::spawn(async move {
            metadata.bootstrap(&allocator, store_id(store)).await
        }));
    }
    let mut regions = Vec::new();
    for task in tasks {
        match task.await.unwrap().unwrap() {
            BootstrapOutcome::Ready(region) => regions.push(region),
            BootstrapOutcome::Pending => panic!("all 3 stores are registered"),
        }
    }
    let winner = regions[0].clone();
    for region in &regions {
        assert_eq!(region, &winner);
    }
    {
        let published = metadata.published.read().unwrap();
        assert_eq!(
            published.bootstrap.as_ref(),
            Some(&BootstrapRecord {
                region: winner.clone()
            })
        );
        assert_eq!(published.claims.len(), 7);
        assert_eq!(published.regions.by_id.len(), 1);
    }
    drop((metadata, allocator));

    let (metadata, allocator, _fatal, alloc_record) =
        open_config(&config_n3(dir.path(), CLUSTER, ADVERTISE)).await;
    assert_eq!(
        alloc_record,
        AllocatorRecord {
            issued_end: ISSUED_END + 4
        }
    );
    assert!(metadata.is_bootstrapped());
    assert_eq!(
        bootstrap_ready(&metadata, &allocator, store_id(3)).await,
        winner
    );
    assert_eq!(metadata.published.read().unwrap().claims.len(), 7);
}

#[tokio::test]
async fn test_put_store_survives_outer_cancellation() {
    let dir = TempDir::new("put-store-cancelled");
    let (metadata, _allocator, _fatal, _record) = open_issued(dir.path()).await;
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
    drop((metadata, _allocator));

    let (metadata, _allocator, allocator) = reopen(dir.path()).await;
    assert_eq!(
        allocator,
        AllocatorRecord {
            issued_end: ISSUED_END
        }
    );
    assert_eq!(
        store_claims(&metadata),
        std::collections::BTreeSet::from([meta(2)])
    );
}

#[tokio::test]
async fn test_bootstrap_survives_outer_cancellation() {
    let dir = TempDir::new("bootstrap-cancelled");
    let (metadata, allocator, _fatal, _record) = open_issued(dir.path()).await;
    metadata
        .put_store(issued(2), client(2), peer(2))
        .await
        .unwrap();
    let guard = metadata.commit.lock().await;
    {
        let future = metadata.bootstrap(&allocator, store_id(2));
        let mut future = std::pin::pin!(future);
        assert!(poll_once(&mut future).is_pending());
        assert!(!metadata.is_bootstrapped());
    }
    drop(guard);
    wait_for_bootstrap(&metadata).await;
    drop((metadata, allocator));

    let (metadata, allocator, _record) = reopen(dir.path()).await;
    assert!(metadata.is_bootstrapped());
    let region = bootstrap_ready(&metadata, &allocator, store_id(2)).await;
    assert_eq!(region.peers[0].store_id, store_id(2));
}

#[tokio::test]
async fn test_poison_stops_hard_writes_without_publishing() {
    let dir = TempDir::new("poison");
    let (metadata, allocator, fatal, _record) = open_issued(dir.path()).await;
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
        .bootstrap(&allocator, store_id(2))
        .await
        .unwrap_err();
    assert!(matches!(error, OperationError::Fatal(_)));
    assert!(!metadata.is_bootstrapped());

    let error = metadata
        .persist_allocator(AllocatorRecord {
            issued_end: ISSUED_END * 2,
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
    drop((metadata, allocator, fatal));

    let (metadata, allocator, tso) =
        Metadata::open(&config(dir.path(), CLUSTER, ADVERTISE), FatalState::new())
            .await
            .unwrap();
    assert_eq!(
        allocator,
        AllocatorRecord {
            issued_end: ISSUED_END
        }
    );
    assert_eq!(tso, TsoRecord { reserved_end: 1 });
    assert_eq!(
        store_claims(&metadata),
        std::collections::BTreeSet::from([meta(2)])
    );
    assert!(!metadata.is_bootstrapped());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_persist_allocator_serializes_with_put_store() {
    let dir = TempDir::new("persist-allocator");
    let (metadata, _allocator, _fatal, _record) = open(dir.path()).await;
    let allocator = tokio::spawn({
        let metadata = Arc::clone(&metadata);
        async move {
            metadata
                .persist_allocator(AllocatorRecord { issued_end: 9 })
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
    drop((metadata, _allocator));

    let (metadata, _allocator, allocator) = reopen(dir.path()).await;
    assert_eq!(allocator, AllocatorRecord { issued_end: 9 });
    assert_eq!(
        store_claims(&metadata),
        std::collections::BTreeSet::from([record.id.meta_id()])
    );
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
    let (metadata, _init_alloc, _fatal, _record) = open(dir).await;
    let record = AllocatorRecord { issued_end: 3 };
    metadata.persist_allocator(record).await.unwrap();
    let allocator = Allocator::new(Arc::clone(&metadata), record);
    metadata
        .put_store(issued(2), client(2), peer(2))
        .await
        .unwrap();
    let region = bootstrap_ready(&metadata, &allocator, store_id(2)).await;
    assert_eq!(region.id, region_id(3));
    assert_eq!(region.peers[0].id, peer_id(4));
    metadata
}

#[tokio::test]
async fn test_store_heartbeat_updates_statistics_only() {
    let dir = TempDir::new("store-heartbeat");
    let (metadata, _allocator, _fatal, _record) = open_issued(dir.path()).await;
    metadata
        .put_store(issued(2), client(2), peer(2))
        .await
        .unwrap();

    let error = request_error(metadata.store_heartbeat(store_id(9)));
    match error {
        RequestError::StoreNotFound(id) => assert_eq!(id, store_id(9)),
        other => panic!("expected store not found, got {other:?}"),
    }
    assert_eq!(metadata.all_stores(), vec![store_record(2)]);

    assert!(metadata.store_heartbeat(store_id(2)).is_ok());
    assert!(metadata.store_heartbeat(store_id(2)).is_ok());
    assert_eq!(metadata.get_store(store_id(2)).unwrap(), store_record(2));
    assert_eq!(metadata.all_stores(), vec![store_record(2)]);
    {
        let published = metadata.published.read().unwrap();
        assert_eq!(published.claims.len(), 1);
        assert!(published.regions.by_id.is_empty());
    }
    drop((metadata, _allocator));

    let (metadata, _allocator, allocator) = reopen(dir.path()).await;
    assert_eq!(
        allocator,
        AllocatorRecord {
            issued_end: ISSUED_END
        }
    );
    assert!(matches!(
        metadata.get_store(store_id(2)),
        Err(RequestError::StoreNotFound(_))
    ));
    assert!(matches!(
        metadata.store_heartbeat(store_id(2)),
        Err(RequestError::StoreNotFound(_))
    ));
    metadata
        .put_store(issued(2), client(2), peer(2))
        .await
        .unwrap();
    {
        let published = metadata.published.read().unwrap();
        let entry = published.stores.by_id.get(&store_id(2)).unwrap();
        assert_eq!(entry.record, store_record(2));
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
    let leader = heartbeat.leader.clone();
    let outcome = metadata.region_heartbeat(heartbeat.clone()).unwrap();
    assert_eq!(outcome, HeartbeatOutcome::Applied);

    let route = metadata.get_region_by_id(region_id(3)).unwrap();
    assert_eq!(route.leader.unwrap(), leader);
    assert_eq!(route.leader_term, Some(1));
    {
        let published = metadata.published.read().unwrap();
        let entry = published.regions.by_id.get(&region_id(3)).unwrap();
        let runtime = entry.runtime.as_ref().unwrap();
        assert_eq!(runtime.leader_term, 1);
        assert_eq!(runtime.leader, leader);
    }

    let mut refreshed = heartbeat_input(3, 4, 2);
    refreshed.leader_term = 2;
    let outcome = metadata.region_heartbeat(refreshed).unwrap();
    assert_eq!(outcome, HeartbeatOutcome::Applied);
    {
        let published = metadata.published.read().unwrap();
        let entry = published.regions.by_id.get(&region_id(3)).unwrap();
        assert_eq!(entry.record, region_record(3, 4, 2));
        let runtime = entry.runtime.as_ref().unwrap();
        assert_eq!(runtime.leader_term, 2);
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

    let (metadata, _alloc, _allocator) = reopen(dir.path()).await;
    let published = metadata.published.read().unwrap();
    let entry = published.regions.by_id.get(&region_id(3)).unwrap();
    assert_eq!(entry.record, region_record(3, 4, 2));
    assert!(entry.runtime.is_none());
}

#[tokio::test]
async fn test_region_heartbeat_n3_peers() {
    let dir = TempDir::new("region-heartbeat-n3");
    let (metadata, init_alloc, _fatal, _record) =
        open_config(&config_n3(dir.path(), CLUSTER, ADVERTISE)).await;
    drop(init_alloc);
    let alloc_record = AllocatorRecord {
        issued_end: ISSUED_END,
    };
    metadata.persist_allocator(alloc_record).await.unwrap();
    let allocator = Allocator::new(Arc::clone(&metadata), alloc_record);
    for store in [2u64, 3, 4] {
        metadata
            .put_store(issued(store), client(store), peer(store))
            .await
            .unwrap();
    }
    let region = bootstrap_ready(&metadata, &allocator, store_id(2)).await;
    let first_peer = region.peers[0].clone();

    let mut reordered = RegionHeartbeat {
        region: region.clone(),
        leader: first_peer.clone(),
        leader_term: 2,
    };
    let outcome = metadata.region_heartbeat(reordered.clone()).unwrap();
    assert_eq!(outcome, HeartbeatOutcome::Applied);
    let route = metadata.get_region_by_id(region.id).unwrap();
    assert_eq!(route.leader.as_ref().map(|p| p.id), Some(first_peer.id));
    assert_eq!(route.leader_term, Some(2));

    let mut bad = reordered.clone();
    bad.leader_term = 3;
    bad.region.peers.reverse();
    assert!(matches!(
        metadata.region_heartbeat(bad),
        Err(RequestError::InvalidArgument {
            field: "region",
            ..
        })
    ));

    reordered.leader_term = 3;
    reordered.leader = region.peers[1].clone();
    assert_eq!(
        metadata.region_heartbeat(reordered).unwrap(),
        HeartbeatOutcome::Applied
    );
    let route = metadata.get_region_by_id(region.id).unwrap();
    assert_eq!(
        route.leader.as_ref().map(|p| p.id),
        Some(region.peers[1].id)
    );
    assert_eq!(route.leader_term, Some(3));
}

#[tokio::test]
async fn test_region_heartbeat_epoch_and_term_monotonicity() {
    let dir = TempDir::new("region-heartbeat-epoch");
    let metadata = open_bootstrapped(dir.path()).await;

    let mut applied = heartbeat_input(3, 4, 2);
    applied.leader_term = 5;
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
    let outcome = metadata.region_heartbeat(regressed).unwrap();
    assert_eq!(outcome, HeartbeatOutcome::StaleDropped);
    {
        let published = metadata.published.read().unwrap();
        let entry = published.regions.by_id.get(&region_id(3)).unwrap();
        let runtime = entry.runtime.as_ref().unwrap();
        assert_eq!(runtime.leader_term, 5);
    }

    let mut equal = heartbeat_input(3, 4, 2);
    equal.leader_term = 5;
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
    }
    drop(metadata);

    let (metadata, _alloc, _allocator) = reopen(dir.path()).await;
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

    assert!(metadata.store_heartbeat(store_id(2)).is_ok());
    let mut heartbeat = heartbeat_input(3, 4, 2);
    heartbeat.leader_term = 3;
    let outcome = metadata.region_heartbeat(heartbeat).unwrap();
    assert_eq!(outcome, HeartbeatOutcome::Applied);
    {
        let published = metadata.published.read().unwrap();
        let entry = published.regions.by_id.get(&region_id(3)).unwrap();
        assert!(entry.runtime.is_some());
    }
    drop(metadata);

    let (metadata, _alloc, _allocator) = reopen(dir.path()).await;
    assert!(metadata.is_bootstrapped());
    assert!(matches!(
        metadata.get_store(store_id(2)),
        Err(RequestError::StoreNotFound(_))
    ));
    {
        let published = metadata.published.read().unwrap();
        assert!(published.stores.by_id.is_empty());
        let entry = published.regions.by_id.get(&region_id(3)).unwrap();
        assert_eq!(entry.record, region_record(3, 4, 2));
        assert!(entry.runtime.is_none());
    }
    let route = metadata.get_region(b"/registry/a").unwrap();
    assert!(route.leader.is_none());
    assert!(route.leader_term.is_none());
    assert_eq!(
        metadata.region_heartbeat(heartbeat_input(3, 4, 2)).unwrap(),
        HeartbeatOutcome::Applied
    );
    let route = metadata.get_region(b"/registry/a").unwrap();
    assert_eq!(
        route.leader,
        Some(PeerRecord {
            id: peer_id(4),
            store_id: store_id(2)
        })
    );
}

fn store_claims(metadata: &Metadata) -> std::collections::BTreeSet<MetaId> {
    metadata
        .published
        .read()
        .unwrap()
        .claims
        .iter()
        .filter_map(|(&id, kind)| (*kind == IdKind::Store).then_some(id))
        .collect()
}
