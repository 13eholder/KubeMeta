//! NodeStorage：节点级存储入口。
//!
//! 持节点共享上下文与 Router；节点身份与 Region 描述集中在唯一
//! [`StoreMeta`]，与唯一 [`Config`](crate::config::Config) 一起经 [`NodeContext`] 共享，发布后
//! 不再修改。

mod router;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use router::Router;
use tokio::time::Instant;

use crate::command::{CommandMeta, RangeCommand, RangeOutcome, TxnCommand, TxnOutcome};
use crate::context::{NodeContext, StoreMeta};
use crate::peer::{HeartbeatSnapshot, Peer, PeerError, PeerStartMode, RaftStopError};
use crate::raft::{RaftStartError, SharedStorage, SnapshotManager, create_raft};
use crate::tasks::{TaskSet, TaskSetError};

#[derive(Debug, thiserror::Error)]
pub(crate) enum NodeStartError {
    #[error("start plan does not match described regions (missing: {missing:?}, extra: {extra:?})")]
    PlanMismatch { missing: Vec<u64>, extra: Vec<u64> },
    #[error("start region {region_id}")]
    Region {
        region_id: u64,
        #[source]
        source: RaftStartError,
    },
}

#[derive(Debug, thiserror::Error)]
#[allow(clippy::large_enum_variant)]
pub(crate) enum NodeStopError {
    #[error("stop region {region_id}")]
    Region {
        region_id: u64,
        #[source]
        source: RaftStopError,
    },
    #[error("managed data tasks did not drain cleanly")]
    Tasks {
        #[from]
        source: TaskSetError,
    },
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum NodeRuntimeError {
    #[error("raft group for region {region_id} reached a fatal state")]
    GroupFatal {
        region_id: u64,
        #[source]
        source: openraft::error::Fatal<u64>,
    },
}

pub(crate) struct NodeStorage {
    storage: SharedStorage,
    ctx: Arc<NodeContext>,
    router: Arc<Router>,
    snapshot_manager: SnapshotManager,
    tso: crate::scheduler::TsoClient,
    tasks: Arc<TaskSet>,
    stopping: AtomicBool,
}

impl NodeStorage {
    pub(crate) fn new(
        ctx: Arc<NodeContext>,
        storage: SharedStorage,
        tso: crate::scheduler::TsoClient,
    ) -> Self {
        let snapshot_manager = SnapshotManager::new(ctx.config.storage.snap_dir.clone());
        let router = Arc::new(Router::new(Arc::clone(&ctx)));
        Self {
            storage,
            ctx,
            router,
            snapshot_manager,
            tso,
            tasks: Arc::new(TaskSet::new()),
            stopping: AtomicBool::new(false),
        }
    }

    pub(crate) async fn start(
        &self,
        plan: BTreeMap<u64, PeerStartMode>,
    ) -> Result<(), NodeStartError> {
        let regions = self.ctx.store_meta.regions();
        let missing = regions
            .keys()
            .filter(|region_id| !plan.contains_key(region_id))
            .copied()
            .collect::<Vec<_>>();
        let extra = plan
            .keys()
            .filter(|region_id| !regions.contains_key(region_id))
            .copied()
            .collect::<Vec<_>>();
        if !missing.is_empty() || !extra.is_empty() {
            return Err(NodeStartError::PlanMismatch { missing, extra });
        }
        let mut staged = Vec::with_capacity(plan.len());
        for (&region_id, mode) in &plan {
            let peer = self
                .assemble_peer(region_id)
                .await
                .map_err(|source| NodeStartError::Region { region_id, source })?;
            self.router.stage(peer.clone());
            staged.push((region_id, peer, *mode));
        }
        for (region_id, peer, mode) in staged {
            let deadline = Instant::now()
                + Duration::from_millis(self.ctx.config.raft.region_start_timeout_ms);
            peer.start(mode, deadline)
                .await
                .map_err(|source| NodeStartError::Region { region_id, source })?;
            self.router.register(peer);
        }
        Ok(())
    }

    pub(crate) async fn stop(&self) -> Result<(), NodeStopError> {
        if self.stopping.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let peers = self.router.peers();
        for peer in &peers {
            peer.close();
        }
        self.tasks.close_external_producers();
        let mut first: Option<NodeStopError> = None;
        for peer in &peers {
            if let Err(source) = peer.stop().await {
                let error = NodeStopError::Region {
                    region_id: peer.region_id(),
                    source,
                };
                if first.is_none() {
                    first = Some(error);
                }
            }
        }
        let tasks = self
            .tasks
            .wait()
            .await
            .err()
            .map(|source| NodeStopError::Tasks { source });
        first.or(tasks).map_or(Ok(()), Err)
    }

    pub(crate) fn finish_stop(&self) {
        self.stopping.store(false, Ordering::Release);
        self.router.clear();
    }

    pub(crate) async fn check_raft_groups(&self) -> Result<(), NodeRuntimeError> {
        let stopping = self.stopping.load(Ordering::Acquire);
        for peer in self.router.peers() {
            if let Some(source) = peer.core_stop_reason().await {
                if stopping && source == openraft::error::Fatal::Stopped {
                    continue;
                }
                return Err(NodeRuntimeError::GroupFatal {
                    region_id: peer.region_id(),
                    source,
                });
            }
        }
        Ok(())
    }

    pub(crate) fn tasks(&self) -> Arc<TaskSet> {
        Arc::clone(&self.tasks)
    }

    pub(crate) fn replication_peer(&self, region_id: u64) -> Option<Peer> {
        self.router.peer(region_id)
    }

    pub(crate) async fn vote(
        &self,
        region_id: u64,
        rpc: openraft::raft::VoteRequest<u64>,
    ) -> Result<openraft::raft::VoteResponse<u64>, openraft::error::RaftError<u64>> {
        self.replication_peer(region_id)
            .expect("replication peer must stay registered while the peer listener serves it")
            .vote(rpc)
            .await
    }

    pub(crate) async fn append_entries(
        &self,
        region_id: u64,
        rpc: openraft::raft::AppendEntriesRequest<crate::raft::TypeConfig>,
    ) -> Result<openraft::raft::AppendEntriesResponse<u64>, openraft::error::RaftError<u64>> {
        self.replication_peer(region_id)
            .expect("replication peer must stay registered while the peer listener serves it")
            .append_entries(rpc)
            .await
    }

    pub(crate) async fn install_snapshot(
        &self,
        region_id: u64,
        rpc: openraft::raft::InstallSnapshotRequest<crate::raft::TypeConfig>,
    ) -> Result<
        openraft::raft::InstallSnapshotResponse<u64>,
        openraft::error::RaftError<u64, openraft::error::InstallSnapshotError>,
    > {
        self.replication_peer(region_id)
            .expect("replication peer must stay registered while the peer listener serves it")
            .install_snapshot(rpc)
            .await
    }

    async fn assemble_peer(&self, region_id: u64) -> Result<Peer, RaftStartError> {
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
        Ok(Peer::new(
            peer_id,
            region_id,
            Arc::clone(&self.ctx),
            raft_group,
            self.tso.clone(),
            Arc::clone(&self.tasks),
        ))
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
    ) -> Result<TxnOutcome, PeerError> {
        if self.stopping.load(Ordering::Acquire) {
            return Err(PeerError::Unavailable { diagnostic: None });
        }
        self.router.txn(meta, command).await
    }

    pub(crate) async fn range(
        &self,
        meta: CommandMeta,
        command: RangeCommand,
    ) -> Result<RangeOutcome, PeerError> {
        if self.stopping.load(Ordering::Acquire) {
            return Err(PeerError::Unavailable { diagnostic: None });
        }
        self.router.range(meta, command).await
    }

    #[cfg(test)]
    pub(crate) fn registered_raft_group_for_test(
        &self,
        region_id: u64,
    ) -> Option<crate::raft::RaftGroup> {
        self.router
            .peer(region_id)
            .map(|peer| peer.raft_group_for_test().clone())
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
