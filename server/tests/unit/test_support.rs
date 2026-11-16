use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use tokio::time::Instant;

use crate::command::Store;
use crate::config::Config;
use crate::context::{NodeContext, StoreMeta};
use crate::raft::{AddressBook, RaftGroup, SnapshotManager, SnapshotStore, create_raft};
use crate::scheduler::Client;
use crate::scheduler::test_support::SchedulerHarness;
use crate::storage::SharedStorage;

static TEST_DIR_COUNTER: AtomicU32 = AtomicU32::new(0);

pub(crate) fn unique_dir(tag: &str) -> PathBuf {
    let id = TEST_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    std::env::temp_dir().join(format!("kubemeta-server-test-{pid}-{id}-{tag}"))
}

pub(crate) fn configs() -> Config {
    let mut config = Config::new(
        "127.0.0.1:0".parse().unwrap(),
        "127.0.0.1:0".parse().unwrap(),
        "127.0.0.1:2379".parse().unwrap(),
        unique_dir("data"),
        unique_dir("snap"),
    );
    config.raft.region_start_timeout_ms = 5_000;
    config
}

pub(crate) fn store(store_id: u64, peer_address: String) -> Store {
    Store {
        store_id,
        client_address: format!("127.0.0.1:{}", 30_000 + store_id),
        peer_address,
    }
}

pub(crate) async fn snapshot_store(region_id: u64) -> SnapshotStore {
    SnapshotManager::new(unique_dir("snap"))
        .create_store(region_id)
        .await
        .unwrap()
}

pub(crate) struct SchedulerFixture {
    harness: SchedulerHarness,
    client: Client,
    addresses: AddressBook,
}

impl SchedulerFixture {
    pub(crate) async fn start(cluster_id: u64) -> Self {
        Self::start_with_peers(cluster_id, 1).await
    }

    pub(crate) async fn start_with_peers(cluster_id: u64, bootstrap_peers: u32) -> Self {
        let mut harness = SchedulerHarness::reserve_with_peers(cluster_id, bootstrap_peers).await;
        harness.serve().await;
        let client = Client::connect(harness.endpoint()).await.unwrap();
        let addresses = AddressBook::new(client.clone());
        Self {
            harness,
            client,
            addresses,
        }
    }

    pub(crate) fn client(&self) -> Client {
        self.client.clone()
    }

    pub(crate) fn addresses(&self) -> AddressBook {
        self.addresses.clone()
    }

    pub(crate) async fn register(&self, store: &Store) {
        let mut client = self.client.clone();
        client.put_store(store).await.unwrap();
    }

    pub(crate) async fn alloc_id(&self, count: u32) -> u64 {
        let mut client = self.client.clone();
        client.alloc_id(count).await.unwrap().first_id
    }

    pub(crate) fn context(&self, config: Config, store_meta: StoreMeta) -> Arc<NodeContext> {
        Arc::new(NodeContext {
            config,
            store_meta,
            scheduler: self.client.clone(),
            addresses: self.addresses.clone(),
        })
    }

    pub(crate) async fn close(mut self) {
        self.harness.stop().await;
    }
}

pub(crate) async fn raft_group_with(addresses: &AddressBook) -> RaftGroup {
    let config = configs();
    let storage = SharedStorage::open(&config.storage.data_dir).unwrap();
    let snapshots = SnapshotManager::new(config.storage.snap_dir.clone());
    create_raft(1, 1, 1, &snapshots, &config.raft, &storage, addresses)
        .await
        .unwrap()
}

pub(crate) async fn raft_group() -> (RaftGroup, SchedulerFixture) {
    let fixture = SchedulerFixture::start(1).await;
    let group = raft_group_with(&fixture.addresses()).await;
    (group, fixture)
}

pub(crate) fn far_deadline() -> Instant {
    Instant::now() + Duration::from_secs(60)
}
