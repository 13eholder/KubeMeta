//! NodeStorage：节点级存储入口。
//!
//! 持节点共享上下文与 Router；节点身份与 Region 描述集中在唯一
//! [`StoreMeta`]，与唯一 [`Config`](crate::config::Config) 一起经 [`GlobalCtx`] 共享，发布后
//! 不再修改。

mod global_ctx;
mod router;

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

pub(crate) use global_ctx::{GlobalCtx, RegionMeta, StoreMeta};
use router::Router;

use crate::command::{
    CommandMeta, RangeCommand, RangeOutcome, RegionEpoch, TxnCommand, TxnOutcome,
};
use crate::peer::Peer;
use crate::raft::{RaftGroup, RaftStartError, SharedStorage, SnapshotManager, create_raft};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HeartbeatPeer {
    pub(crate) peer_id: u64,
    pub(crate) store_id: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HeartbeatProgress {
    pub(crate) peer_id: u64,
    pub(crate) matched_index: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HeartbeatSnapshot {
    pub(crate) region_id: u64,
    pub(crate) peer_id: u64,
    pub(crate) store_id: u64,
    pub(crate) epoch: RegionEpoch,
    pub(crate) peers: Vec<HeartbeatPeer>,
    pub(crate) leader_id: Option<u64>,
    pub(crate) leader_store_id: Option<u64>,
    pub(crate) leader_term: u64,
    pub(crate) watermark: i64,
    pub(crate) leader_last_log_index: Option<u64>,
    pub(crate) progress: Vec<HeartbeatProgress>,
}

pub(crate) struct NodeStorage {
    storage: SharedStorage,
    ctx: Arc<GlobalCtx>,
    router: Arc<Router>,
    raft_groups: RwLock<BTreeMap<u64, RaftGroup>>,
    snapshot_manager: SnapshotManager,
    tso: crate::scheduler::TsoClient,
}

impl NodeStorage {
    pub(crate) fn new(
        ctx: Arc<GlobalCtx>,
        storage: SharedStorage,
        tso: crate::scheduler::TsoClient,
    ) -> Self {
        let snapshot_manager = SnapshotManager::new(ctx.config.storage.snap_dir.clone());
        let router = Arc::new(Router::new(Arc::clone(&ctx)));
        Self {
            storage,
            ctx,
            router,
            raft_groups: RwLock::new(BTreeMap::new()),
            snapshot_manager,
            tso,
        }
    }

    pub(crate) async fn create_peer(&self, region_id: u64) -> Result<Peer, RaftStartError> {
        let Some(region) = self.ctx.store_meta.regions().get(&region_id) else {
            panic!("region {region_id} is not described in shared store meta");
        };
        let peer_id = region.peer_id;
        let raft_group = create_raft(
            peer_id,
            region_id,
            self.ctx.store_meta.cluster_id,
            &self.snapshot_manager,
            &self.ctx.config.raft,
            &self.storage,
        )
        .await?;
        {
            let mut groups = self.raft_groups.write().unwrap();
            assert!(
                !groups.contains_key(&region_id),
                "region {region_id} already registered an inbound raft instance"
            );
            groups.insert(region_id, raft_group.clone());
        }
        Ok(Peer::new(
            peer_id,
            region_id,
            Arc::clone(&self.ctx),
            raft_group,
            self.tso.clone(),
        ))
    }

    pub(crate) fn raft_group(&self, region_id: u64) -> Option<RaftGroup> {
        self.raft_groups.read().unwrap().get(&region_id).cloned()
    }

    pub(crate) fn add_peer(&self, peer: &Peer) {
        peer.assert_identity(&self.ctx.store_meta);
        self.router.register(peer.clone())
    }

    pub(crate) fn heartbeat_snapshot(&self, region_id: u64) -> HeartbeatSnapshot {
        let Some(peer) = self.router.peer(region_id) else {
            panic!("region {region_id} is not registered");
        };
        peer.heartbeat_snapshot()
    }

    pub(crate) fn store_meta(&self) -> &StoreMeta {
        &self.ctx.store_meta
    }

    pub(crate) async fn txn(
        &self,
        meta: CommandMeta,
        command: TxnCommand,
    ) -> Result<TxnOutcome, crate::peer::PeerError> {
        self.router.txn(meta, command).await
    }

    pub(crate) async fn range(
        &self,
        meta: CommandMeta,
        command: RangeCommand,
    ) -> Result<RangeOutcome, crate::peer::PeerError> {
        self.router.range(meta, command).await
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Duration;

    use crate::config::Config;
    use crate::scheduler::TsoClient;

    static DIR_COUNTER: AtomicU32 = AtomicU32::new(0);

    /// 每次调用返回唯一的临时目录路径；目录由打开该路径的存储创建。
    pub(crate) fn unique_dir(tag: &str) -> PathBuf {
        let id = DIR_COUNTER.fetch_add(1, Ordering::SeqCst);
        std::env::temp_dir().join(format!("kubemeta-unit-{}-{id}-{tag}", std::process::id()))
    }

    /// 同 crate 测试共享的完整配置：唯一临时目录与默认等待期限/容量。
    pub(crate) fn configs() -> Config {
        Config::new(
            String::from("127.0.0.1:2379"),
            String::from("127.0.0.1:2381"),
            String::from("127.0.0.1:2380"),
            unique_dir("data"),
            unique_dir("snap"),
        )
    }

    /// 独立真实 RaftGroup。
    pub(crate) async fn raft_group() -> crate::raft::RaftGroup {
        let config = configs();
        let storage = crate::raft::SharedStorage::open(&unique_dir("raft")).unwrap();
        let snapshot_manager = crate::raft::SnapshotManager::new(config.storage.snap_dir.clone());
        super::create_raft(1, 1, 1, &snapshot_manager, &config.raft, &storage)
            .await
            .unwrap()
    }

    pub(crate) fn snapshot_store(region_id: u64) -> crate::raft::SnapshotStore {
        crate::raft::SnapshotManager::new(unique_dir("snap"))
            .create_store(region_id)
            .unwrap()
    }

    pub(crate) struct TsoFixture {
        client: TsoClient,
        shutdown: Option<tokio::sync::oneshot::Sender<()>>,
        task: Option<tokio::task::JoinHandle<Result<(), ::scheduler::ServeError>>>,
        directory: PathBuf,
    }

    impl TsoFixture {
        pub(crate) fn client(&self) -> TsoClient {
            self.client.clone()
        }

        pub(crate) async fn close(mut self) {
            if let Some(shutdown) = self.shutdown.take() {
                let _ = shutdown.send(());
            }
            if let Some(mut task) = self.task.take()
                && tokio::time::timeout(Duration::from_secs(10), &mut task)
                    .await
                    .is_err()
            {
                task.abort();
                let _ = task.await;
            }
            let _ = std::fs::remove_dir_all(&self.directory);
        }
    }

    impl Drop for TsoFixture {
        fn drop(&mut self) {
            if let Some(shutdown) = self.shutdown.take() {
                let _ = shutdown.send(());
            }
            if let Some(task) = self.task.take() {
                task.abort();
            }
            let _ = std::fs::remove_dir_all(&self.directory);
        }
    }

    pub(crate) async fn tso_fixture(cluster_id: u64) -> TsoFixture {
        let directory = unique_dir("scheduler");
        let config = ::scheduler::Config::new(
            cluster_id,
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            "127.0.0.1:2380",
            directory.clone(),
            1_000,
        )
        .expect("scheduler config must be valid");
        let server = ::scheduler::start(config)
            .await
            .expect("scheduler must reserve its endpoint");
        let address = server.local_addr();
        let (shutdown, receiver) = tokio::sync::oneshot::channel();
        let cleanup_dir = directory.clone();
        let task = tokio::spawn(async move {
            let result = server
                .serve(async move {
                    let _ = receiver.await;
                })
                .await;
            let _ = std::fs::remove_dir_all(cleanup_dir);
            result
        });

        let endpoint = format!("{address}");
        let mut client =
            crate::scheduler::Client::connect(&endpoint).expect("scheduler endpoint must be valid");
        client
            .get_members()
            .await
            .expect("scheduler discovery must succeed");

        TsoFixture {
            client: client.tso_client(),
            shutdown: Some(shutdown),
            task: Some(task),
            directory,
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/node.rs"]
mod tests;
