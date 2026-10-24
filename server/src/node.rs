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
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, sleep_until};

use crate::command::{
    ExecutionError, HeartbeatState, Peer as CommandPeer, RangeCommand, RangeOutcome, RegionContext,
    RegionHeartbeat, RegionObservation, RevisionRequest, StoreHeartbeat, TxnCommand, TxnOutcome,
};
use crate::context::{NodeContext, StoreMeta};
use crate::peer::{Peer, PeerStartMode, RaftStopError};
use crate::raft::{RaftStartError, SharedStorage, SnapshotManager, create_raft};
use crate::tasks::{CleanupError, TaskSet, TaskSetError, display_cleanup, push_cleanup};

#[derive(Debug, thiserror::Error)]
pub(crate) enum NodeStartError {
    #[error("start plan does not match described regions (missing: {missing:?}, extra: {extra:?})")]
    PlanMismatch { missing: Vec<u64>, extra: Vec<u64> },
    #[error("node start was canceled")]
    Canceled,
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
    #[error("node cleanup failed after {primary}; cleanup: {}", display_cleanup(.cleanup))]
    Cleanup {
        #[source]
        primary: Box<NodeStopError>,
        cleanup: Vec<NodeStopError>,
    },
}

impl CleanupError for NodeStopError {
    fn append_cleanup(self, cleanup: Self) -> Self {
        match self {
            Self::Cleanup {
                primary,
                cleanup: mut cleanups,
            } => {
                cleanups.push(cleanup);
                Self::Cleanup {
                    primary,
                    cleanup: cleanups,
                }
            }
            primary => Self::Cleanup {
                primary: Box::new(primary),
                cleanup: vec![cleanup],
            },
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum NodeRuntimeError {
    #[error("raft group for region {region_id} reached a fatal state")]
    GroupFatal {
        region_id: u64,
        #[source]
        source: Box<openraft::error::Fatal<u64>>,
    },
    #[error("node stop signal closed")]
    StopClosed,
}

pub(crate) struct NodeStorage {
    storage: SharedStorage,
    ctx: Arc<NodeContext>,
    router: Arc<Router>,
    snapshot_manager: SnapshotManager,
    heartbeats: watch::Sender<Arc<HeartbeatState>>,
    tasks: Arc<TaskSet>,
    stopping: AtomicBool,
    started: AtomicBool,
    stop_complete: AtomicBool,
}

impl NodeStorage {
    pub(crate) fn new(
        ctx: Arc<NodeContext>,
        storage: SharedStorage,
        heartbeats: watch::Sender<Arc<HeartbeatState>>,
    ) -> Self {
        let snapshot_manager = SnapshotManager::new(ctx.config.storage.snap_dir.clone());
        let router = Arc::new(Router::new(Arc::clone(&ctx)));
        heartbeats.send_replace(Arc::new(HeartbeatState::Pending));
        Self {
            storage,
            ctx,
            router,
            snapshot_manager,
            heartbeats,
            tasks: Arc::new(TaskSet::new()),
            stopping: AtomicBool::new(false),
            started: AtomicBool::new(false),
            stop_complete: AtomicBool::new(false),
        }
    }

    pub(crate) async fn start(
        &self,
        plan: BTreeMap<u64, PeerStartMode>,
        revision_tx: mpsc::Sender<RevisionRequest>,
        mut stop: watch::Receiver<bool>,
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
        if *stop.borrow_and_update() {
            return Err(NodeStartError::Canceled);
        }
        let mut staged = Vec::with_capacity(plan.len());
        for (&region_id, mode) in &plan {
            if *stop.borrow_and_update() {
                return Err(NodeStartError::Canceled);
            }
            let peer = self
                .assemble_peer(region_id, revision_tx.clone())
                .await
                .map_err(|source| NodeStartError::Region { region_id, source })?;
            self.router.stage(peer.clone());
            staged.push((region_id, peer, *mode));
            if *stop.borrow_and_update() {
                return Err(NodeStartError::Canceled);
            }
        }
        for (region_id, peer, mode) in staged {
            if *stop.borrow_and_update() {
                return Err(NodeStartError::Canceled);
            }
            let deadline = Instant::now()
                + Duration::from_millis(self.ctx.config.raft.region_start_timeout_ms);
            peer.start(mode, deadline)
                .await
                .map_err(|source| NodeStartError::Region { region_id, source })?;
            self.router.register(peer);
            if *stop.borrow_and_update() {
                return Err(NodeStartError::Canceled);
            }
        }
        self.started.store(true, Ordering::Release);
        Ok(())
    }

    pub(crate) fn begin_stop(&self) {
        if self.stopping.swap(true, Ordering::AcqRel) {
            return;
        }
        for peer in self.router.peers() {
            peer.close();
        }
        self.tasks.close_external_producers();
    }

    pub(crate) async fn stop(&self) -> Result<(), NodeStopError> {
        if self.stop_complete.load(Ordering::Acquire) {
            return Ok(());
        }
        self.begin_stop();
        let peers = self.router.peers();
        let mut failure = self
            .tasks
            .wait()
            .await
            .err()
            .map(|source| NodeStopError::Tasks { source });
        for peer in &peers {
            if let Err(source) = peer.stop().await {
                let error = NodeStopError::Region {
                    region_id: peer.region_id(),
                    source,
                };
                push_cleanup(&mut failure, error);
            }
        }
        self.stop_complete.store(true, Ordering::Release);
        failure.map_or(Ok(()), Err)
    }

    pub(crate) fn finish_stop(&self) {
        self.stopping.store(false, Ordering::Release);
        self.started.store(false, Ordering::Release);
        self.router.clear();
        self.heartbeats
            .send_replace(Arc::new(HeartbeatState::Pending));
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
                    source: Box::new(source),
                });
            }
        }
        Ok(())
    }

    pub(crate) async fn observe(
        self: Arc<Self>,
        interval: Duration,
        mut stop: watch::Receiver<bool>,
    ) -> Result<(), NodeRuntimeError> {
        let mut generations: BTreeMap<u64, (u64, RegionHeartbeatIdentity)> = BTreeMap::new();
        loop {
            if *stop.borrow_and_update() {
                return Ok(());
            }
            let health = tokio::select! {
                biased;
                changed = stop.changed() => {
                    if changed.is_err() {
                        return Err(NodeRuntimeError::StopClosed);
                    }
                    if *stop.borrow_and_update() {
                        return Ok(());
                    }
                    continue;
                }
                result = self.check_raft_groups() => result,
            };
            health?;

            let state = if !self.started.load(Ordering::Acquire)
                || self.stopping.load(Ordering::Acquire)
            {
                HeartbeatState::Pending
            } else {
                let mut regions = BTreeMap::new();
                let mut complete = true;
                for &region_id in self.ctx.store_meta.regions().keys() {
                    let Some(peer) = self.router.peer(region_id) else {
                        complete = false;
                        break;
                    };
                    let heartbeat = peer.heartbeat_snapshot();
                    let generation = observe_generation(&mut generations, region_id, &heartbeat);
                    regions.insert(
                        region_id,
                        RegionObservation {
                            generation,
                            heartbeat,
                        },
                    );
                }
                if complete {
                    generations.retain(|region_id, _| regions.contains_key(region_id));
                    HeartbeatState::Active {
                        store: StoreHeartbeat {
                            store_id: self.ctx.store_meta.store_id,
                            capacity_bytes: 0,
                            available_bytes: 0,
                            replica_count: regions.len() as u32,
                        },
                        regions,
                    }
                } else {
                    generations.clear();
                    HeartbeatState::Pending
                }
            };
            let changed = {
                let current = self.heartbeats.borrow();
                **current != state
            };
            if changed {
                self.heartbeats.send_replace(Arc::new(state));
            }

            tokio::select! {
                biased;
                changed = stop.changed() => {
                    if changed.is_err() {
                        return Err(NodeRuntimeError::StopClosed);
                    }
                    if *stop.borrow_and_update() {
                        return Ok(());
                    }
                }
                _ = sleep_until(Instant::now() + interval) => {}
            }
        }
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

    async fn assemble_peer(
        &self,
        region_id: u64,
        revision_tx: mpsc::Sender<RevisionRequest>,
    ) -> Result<Peer, RaftStartError> {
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
            revision_tx,
            Arc::clone(&self.tasks),
        ))
    }

    #[cfg(test)]
    pub(crate) fn heartbeat_snapshot(&self, region_id: u64) -> RegionHeartbeat {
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
        meta: RegionContext,
        command: TxnCommand,
    ) -> Result<TxnOutcome, ExecutionError> {
        if self.stopping.load(Ordering::Acquire) {
            return Err(ExecutionError::NotAdmitted { diagnostic: None });
        }
        self.router.txn(meta, command).await
    }

    pub(crate) async fn range(
        &self,
        meta: RegionContext,
        command: RangeCommand,
    ) -> Result<RangeOutcome, ExecutionError> {
        if self.stopping.load(Ordering::Acquire) {
            return Err(ExecutionError::ReadUnavailable { diagnostic: None });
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

#[derive(PartialEq, Eq)]
struct RegionHeartbeatIdentity {
    peer_id: u64,
    leader_id: Option<u64>,
    leader_term: u64,
    peers: Vec<CommandPeer>,
}

fn observe_generation(
    generations: &mut BTreeMap<u64, (u64, RegionHeartbeatIdentity)>,
    region_id: u64,
    heartbeat: &RegionHeartbeat,
) -> u64 {
    let identity = RegionHeartbeatIdentity {
        peer_id: heartbeat.peer_id,
        leader_id: heartbeat.leader_id,
        leader_term: heartbeat.leader_term,
        peers: heartbeat.peers.clone(),
    };
    let generation = match generations.get(&region_id) {
        None => 1,
        Some((generation, previous)) if previous == &identity => *generation,
        Some((generation, _)) => generation
            .checked_add(1)
            .expect("heartbeat observation generation exhausted"),
    };
    generations.insert(region_id, (generation, identity));
    generation
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Duration;

    use tokio::sync::{mpsc, oneshot, watch};

    use crate::command::{HeartbeatState, RevisionRequest};
    use crate::config::Config;
    use crate::scheduler::{ClientRunError, ControlPlaneReadiness, HeartbeatConfig};
    static DIR_COUNTER: AtomicU32 = AtomicU32::new(0);

    /// 每次调用返回唯一的临时目录路径；目录由打开该路径的存储创建。
    pub(crate) fn unique_dir(tag: &str) -> PathBuf {
        let id = DIR_COUNTER.fetch_add(1, Ordering::SeqCst);
        std::env::temp_dir().join(format!("kubemeta-unit-{}-{id}-{tag}", std::process::id()))
    }

    /// 同 crate 测试共享的完整配置：唯一临时目录与默认等待期限/容量。
    pub(crate) fn configs() -> Config {
        Config::new(
            "127.0.0.1:2379".parse().unwrap(),
            "127.0.0.1:2381".parse().unwrap(),
            "127.0.0.1:2380".parse().unwrap(),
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

    pub(crate) async fn snapshot_store(region_id: u64) -> crate::raft::SnapshotStore {
        crate::raft::SnapshotManager::new(unique_dir("snap"))
            .create_store(region_id)
            .await
            .unwrap()
    }

    pub(crate) struct TsoFixture {
        revision_tx: mpsc::Sender<RevisionRequest>,
        heartbeats: watch::Sender<Arc<HeartbeatState>>,
        stop: watch::Sender<bool>,
        _ready: watch::Receiver<ControlPlaneReadiness>,
        client_task: Option<tokio::task::JoinHandle<Result<(), ClientRunError>>>,
        shutdown: Option<oneshot::Sender<()>>,
        task: Option<tokio::task::JoinHandle<Result<(), ::scheduler::ServeError>>>,
    }

    impl TsoFixture {
        pub(crate) fn client(&self) -> mpsc::Sender<RevisionRequest> {
            self.revision_tx.clone()
        }

        pub(crate) fn heartbeats(&self) -> watch::Sender<Arc<HeartbeatState>> {
            self.heartbeats.clone()
        }

        pub(crate) fn stop_receiver(&self) -> watch::Receiver<bool> {
            self.stop.subscribe()
        }

        pub(crate) async fn stop_scheduler(&mut self) {
            if let Some(shutdown) = self.shutdown.take() {
                let _ = shutdown.send(());
            }
            if let Some(task) = self.task.take() {
                task.await
                    .expect("scheduler serve task must join")
                    .expect("scheduler must stop cleanly");
            }
        }

        pub(crate) async fn close(mut self) {
            self.stop.send_replace(true);
            if let Some(client_task) = self.client_task.take() {
                client_task
                    .await
                    .expect("client driver must join")
                    .expect("client driver must stop cleanly");
            }
            self.stop_scheduler().await;
        }
    }

    impl Drop for TsoFixture {
        fn drop(&mut self) {
            self.stop.send_replace(true);
            if let Some(shutdown) = self.shutdown.take() {
                let _ = shutdown.send(());
            }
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
        let (shutdown, receiver) = oneshot::channel();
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

        let client = crate::scheduler::Client::connect_with(
            &format!("{address}"),
            crate::scheduler::ClientPolicy::default(),
        )
        .await
        .expect("scheduler discovery must succeed");
        let permit_capacity = configs().node.admission_permits.get() * 3;
        let (revision_tx, revision_rx) = mpsc::channel(permit_capacity);
        let (stop, stop_rx) = watch::channel(false);
        let (ready_tx, ready_rx) = watch::channel(ControlPlaneReadiness::Pending);
        let (heartbeats, heartbeat_rx) = watch::channel(Arc::new(HeartbeatState::Pending));
        let heartbeat_config =
            HeartbeatConfig::new(Duration::from_secs(60), Duration::from_secs(60));
        let client_task = tokio::spawn(client.run(
            heartbeat_rx,
            revision_rx,
            ready_tx,
            heartbeat_config,
            stop_rx,
        ));

        TsoFixture {
            revision_tx,
            heartbeats,
            stop,
            _ready: ready_rx,
            client_task: Some(client_task),
            shutdown: Some(shutdown),
            task: Some(task),
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/node.rs"]
mod tests;
