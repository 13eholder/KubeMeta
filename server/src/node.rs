//! NodeStorage：节点级存储入口。
//!
//! 持节点共享上下文与 Router；节点身份与 Region 描述集中在唯一
//! [`StoreMeta`]，与唯一 [`Config`](crate::config::Config) 一起经 [`NodeContext`] 共享，发布后
//! 不再修改。

mod router;

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use router::Router;
use tokio::sync::{Mutex, Notify, mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep_until};

use crate::command::{
    ExecutionError, PeerAddressRequest, RangeCommand, RangeOutcome, RegionContext, RevisionRequest,
    Store, TxnCommand, TxnOutcome,
};
use crate::context::{NodeContext, StoreMeta};
use crate::peer::Peer;
use crate::raft::{RaftStartError, SharedStorage, SnapshotManager, create_raft};
use crate::scheduler::{
    AddressWorker, Client, ClientRunError, HeartbeatState, RegionHeartbeat,
    RegionHeartbeatScheduler, RegionHeartbeatWorker, RegionRetry, StoreHeartbeat,
    StoreHeartbeatWorker, TsoWorker,
};
use crate::tasks::{TaskSet, TaskSetError, drain_workers};

#[derive(Debug, thiserror::Error)]
pub(crate) enum NodeStartError {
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
pub(crate) enum NodeRuntimeError {
    #[error("managed data tasks did not drain cleanly")]
    DataTasks(#[source] TaskSetError),
    #[error("raft group for region {region_id} reached a fatal state")]
    GroupFatal {
        region_id: u64,
        #[source]
        source: Box<openraft::error::Fatal<u64>>,
    },
}

pub(crate) enum SchedulerExit {
    Failed(ClientRunError),
    Panicked(Box<dyn Any + Send>),
}

pub(crate) struct SchedulerStop {
    pub(crate) failure: Option<ClientRunError>,
    pub(crate) panic: Option<Box<dyn Any + Send>>,
}

pub(crate) struct SchedulerPorts {
    pub(crate) revisions: mpsc::Receiver<RevisionRequest>,
    pub(crate) addresses: mpsc::Receiver<PeerAddressRequest>,
}

pub(crate) struct NodeStorage {
    storage: SharedStorage,
    ctx: Arc<NodeContext>,
    router: Arc<Router>,
    snapshot_manager: SnapshotManager,
    heartbeats: watch::Sender<Arc<HeartbeatState>>,
    scheduler: Client,
    store: Store,
    scheduler_workers: Mutex<JoinSet<(&'static str, Result<(), ClientRunError>)>>,
    scheduler_stop: watch::Sender<bool>,
    scheduler_started: AtomicBool,
    scheduler_started_notify: Notify,
    revision_rx: std::sync::Mutex<Option<mpsc::Receiver<RevisionRequest>>>,
    address_rx: std::sync::Mutex<Option<mpsc::Receiver<PeerAddressRequest>>>,
    region_tasks_tx: std::sync::Mutex<Option<mpsc::Sender<RegionHeartbeat>>>,
    region_tasks_rx: std::sync::Mutex<Option<mpsc::Receiver<RegionHeartbeat>>>,
    region_retry_tx: std::sync::Mutex<Option<mpsc::Sender<RegionRetry>>>,
    region_retry_rx: std::sync::Mutex<Option<mpsc::Receiver<RegionRetry>>>,
    tasks: Arc<TaskSet>,
    stopping: AtomicBool,
    started: AtomicBool,
    stop_complete: AtomicBool,
}

impl NodeStorage {
    pub(crate) fn new(
        ctx: Arc<NodeContext>,
        storage: SharedStorage,
        snapshot_manager: SnapshotManager,
        heartbeats: watch::Sender<Arc<HeartbeatState>>,
        scheduler: Client,
        store: Store,
        ports: SchedulerPorts,
    ) -> Self {
        let router = Arc::new(Router::new(Arc::clone(&ctx)));
        let (scheduler_stop, _) = watch::channel(false);
        let (region_tasks_tx, region_tasks_rx) =
            mpsc::channel(crate::scheduler::REGION_HEARTBEAT_BUFFER);
        let (region_retry_tx, region_retry_rx) =
            mpsc::channel(crate::scheduler::REGION_HEARTBEAT_BUFFER);
        heartbeats.send_replace(Arc::new(HeartbeatState::Pending));
        Self {
            storage,
            ctx,
            router,
            snapshot_manager,
            heartbeats,
            scheduler,
            store,
            scheduler_workers: Mutex::new(JoinSet::new()),
            scheduler_stop,
            scheduler_started: AtomicBool::new(false),
            scheduler_started_notify: Notify::new(),
            revision_rx: std::sync::Mutex::new(Some(ports.revisions)),
            address_rx: std::sync::Mutex::new(Some(ports.addresses)),
            region_tasks_tx: std::sync::Mutex::new(Some(region_tasks_tx)),
            region_tasks_rx: std::sync::Mutex::new(Some(region_tasks_rx)),
            region_retry_tx: std::sync::Mutex::new(Some(region_retry_tx)),
            region_retry_rx: std::sync::Mutex::new(Some(region_retry_rx)),
            tasks: Arc::new(TaskSet::new()),
            stopping: AtomicBool::new(false),
            started: AtomicBool::new(false),
            stop_complete: AtomicBool::new(false),
        }
    }

    async fn spawn_scheduler_workers(&self) {
        let mut workers = self.scheduler_workers.lock().await;
        if self.scheduler_started.load(Ordering::Acquire) {
            return;
        }
        if *self.scheduler_stop.borrow() {
            self.scheduler_started.store(true, Ordering::Release);
            self.scheduler_started_notify.notify_one();
            return;
        }
        let revision_rx = self
            .revision_rx
            .lock()
            .expect("revision receiver lock poisoned")
            .take()
            .expect("revision receiver is available before scheduler start");
        let address_rx = self
            .address_rx
            .lock()
            .expect("address receiver lock poisoned")
            .take()
            .expect("address receiver is available before scheduler start");
        let region_tasks_rx = self
            .region_tasks_rx
            .lock()
            .expect("region task receiver lock poisoned")
            .take()
            .expect("region task receiver is available before scheduler start");
        let region_retry_rx = self
            .region_retry_rx
            .lock()
            .expect("region retry receiver lock poisoned")
            .take()
            .expect("region retry receiver is available before scheduler start");
        let region_tasks_tx = self
            .region_tasks_tx
            .lock()
            .expect("region task sender lock poisoned")
            .take()
            .expect("region task sender is available before scheduler start");
        let region_retry_tx = self
            .region_retry_tx
            .lock()
            .expect("region retry sender lock poisoned")
            .take()
            .expect("region retry sender is available before scheduler start");
        let stop = self.scheduler_stop.subscribe();
        let observations = self.heartbeats.subscribe();
        let tso = TsoWorker::new(self.scheduler.clone(), revision_rx, stop.clone());
        workers.spawn(async move { ("tso", tso.run().await) });
        let address = AddressWorker::new(self.scheduler.clone(), address_rx, stop.clone());
        workers.spawn(async move { ("peer address", address.run().await) });
        let store = StoreHeartbeatWorker::new(
            self.scheduler.clone(),
            self.store.clone(),
            observations.clone(),
            stop.clone(),
        );
        workers.spawn(async move { ("store heartbeat", store.run().await) });
        let region = RegionHeartbeatWorker::new(
            self.scheduler.clone(),
            region_tasks_rx,
            region_retry_tx,
            stop.clone(),
        );
        workers.spawn(async move { ("region heartbeat", region.run().await) });
        let scheduler =
            RegionHeartbeatScheduler::new(observations, region_tasks_tx, region_retry_rx, stop);
        workers.spawn(async move { ("region heartbeat producer", scheduler.run().await) });
        self.scheduler_started.store(true, Ordering::Release);
        self.scheduler_started_notify.notify_one();
    }

    pub(crate) async fn next_scheduler_exit(&self) -> SchedulerExit {
        while !self.scheduler_started.load(Ordering::Acquire) {
            self.scheduler_started_notify.notified().await;
        }
        let mut workers = self.scheduler_workers.lock().await;
        match workers.join_next().await {
            Some(Ok((worker, Ok(())))) => {
                SchedulerExit::Failed(ClientRunError::WorkerExited { worker })
            }
            Some(Ok((_, Err(error)))) => SchedulerExit::Failed(error),
            Some(Err(error)) if error.is_panic() => SchedulerExit::Panicked(error.into_panic()),
            Some(Err(error)) => SchedulerExit::Failed(ClientRunError::WorkerJoin(error)),
            None => SchedulerExit::Failed(ClientRunError::WorkerExited {
                worker: "all scheduler workers",
            }),
        }
    }

    pub(crate) async fn stop_scheduler_workers(&self) -> SchedulerStop {
        self.scheduler_stop.send_replace(true);
        if !self.scheduler_started.swap(true, Ordering::AcqRel) {
            self.scheduler_started_notify.notify_one();
        }
        let mut workers = self.scheduler_workers.lock().await;
        let mut panic = None;
        let failure = drain_workers(&mut workers, ClientRunError::WorkerJoin, &mut panic).await;
        SchedulerStop { failure, panic }
    }

    pub(crate) async fn start(
        &self,
        mut stop: watch::Receiver<bool>,
    ) -> Result<(), NodeStartError> {
        self.spawn_scheduler_workers().await;
        let regions = self.ctx.store_meta.regions();
        if *stop.borrow_and_update() || *self.scheduler_stop.borrow() {
            return Err(NodeStartError::Canceled);
        }
        let mut staged = Vec::with_capacity(regions.len());
        for &region_id in regions.keys() {
            if *stop.borrow_and_update() {
                return Err(NodeStartError::Canceled);
            }
            let peer = self
                .assemble_peer(region_id)
                .await
                .map_err(|source| NodeStartError::Region { region_id, source })?;
            self.router.stage(peer.clone());
            staged.push((region_id, peer));
            if *stop.borrow_and_update() {
                return Err(NodeStartError::Canceled);
            }
        }
        for (region_id, peer) in staged {
            if *stop.borrow_and_update() {
                return Err(NodeStartError::Canceled);
            }
            let deadline = Instant::now()
                + Duration::from_millis(self.ctx.config.raft.region_start_timeout_ms);
            {
                let operation = peer.start(deadline);
                tokio::pin!(operation);
                loop {
                    tokio::select! {
                        biased;
                        changed = stop.changed() => {
                            changed.expect("node stop sender must outlive start");
                            if *stop.borrow_and_update() {
                                return Err(NodeStartError::Canceled);
                            }
                        }
                        result = &mut operation => {
                            result.map_err(|source| NodeStartError::Region { region_id, source })?;
                            break;
                        }
                    }
                }
            }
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

    pub(crate) async fn stop(&self) -> Result<(), NodeRuntimeError> {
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
            .map(NodeRuntimeError::DataTasks);
        for peer in &peers {
            if let Err(source) = peer.stop().await {
                let error = NodeRuntimeError::GroupFatal {
                    region_id: peer.region_id(),
                    source: Box::new(source),
                };
                if failure.is_some() {
                    tracing::error!(event = "worker.failed", phase = "node_stop", cluster_id = self.ctx.store_meta.cluster_id, store_id = self.ctx.store_meta.store_id, error = ?error);
                } else {
                    failure = Some(error);
                }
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
        loop {
            if *stop.borrow_and_update() {
                return Ok(());
            }
            let health = tokio::select! {
                biased;
                changed = stop.changed() => {
                    changed.expect("node stop sender must outlive the observer");
                    if *stop.borrow_and_update() {
                        return Ok(());
                    }
                    continue;
                }
                result = self.check_raft_groups() => result,
            };
            health?;

            let state =
                if !self.started.load(Ordering::Acquire) || self.stopping.load(Ordering::Acquire) {
                    HeartbeatState::Pending
                } else {
                    let mut regions = BTreeMap::new();
                    let mut complete = true;
                    for &region_id in self.ctx.store_meta.regions().keys() {
                        let Some(peer) = self.router.peer(region_id) else {
                            complete = false;
                            break;
                        };
                        regions.insert(region_id, peer.heartbeat_snapshot());
                    }
                    if complete {
                        HeartbeatState::Active {
                            store: StoreHeartbeat {
                                store_id: self.ctx.store_meta.store_id,
                                replica_count: regions.len() as u32,
                            },
                            regions,
                        }
                    } else {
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
                        changed.expect("node stop sender must outlive the observer");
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

    async fn assemble_peer(&self, region_id: u64) -> Result<Peer, RaftStartError> {
        let peer_id = self.ctx.store_meta.local_peer(region_id).peer_id;
        let raft_group = create_raft(
            peer_id,
            region_id,
            self.ctx.store_meta.cluster_id,
            &self.snapshot_manager,
            &self.ctx.config.raft,
            &self.storage,
            &self.ctx.scheduler,
        )
        .await?;
        Ok(Peer::new(
            peer_id,
            region_id,
            Arc::clone(&self.ctx),
            raft_group,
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

#[cfg(test)]
pub(crate) mod test_support {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    use tokio::sync::{mpsc, oneshot, watch};

    use crate::command::{PeerAddressRequest, RevisionRequest, Store};
    use crate::config::Config;
    use crate::scheduler::ClientRunError;
    use crate::scheduler::HeartbeatState;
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
        let scheduler = crate::context::test_scheduler_handle();
        super::create_raft(
            1,
            1,
            1,
            &snapshot_manager,
            &config.raft,
            &storage,
            &scheduler,
        )
        .await
        .unwrap()
    }

    pub(crate) async fn snapshot_store(region_id: u64) -> crate::raft::SnapshotStore {
        crate::raft::SnapshotManager::new(unique_dir("snap"))
            .create_store(region_id)
            .await
            .unwrap()
    }

    pub(crate) fn store(store_id: u64, peer_address: String) -> Store {
        Store {
            store_id,
            client_address: format!("127.0.0.1:{}", 10_000 + store_id),
            peer_address,
        }
    }

    pub(crate) struct TsoFixture {
        revision_tx: mpsc::Sender<RevisionRequest>,
        address_tx: mpsc::Sender<PeerAddressRequest>,
        control: crate::scheduler::Client,
        heartbeats: watch::Sender<Arc<HeartbeatState>>,
        stop: watch::Sender<bool>,
        client_task: Option<tokio::task::JoinHandle<Result<(), ClientRunError>>>,
        shutdown: Option<oneshot::Sender<()>>,
        task: Option<tokio::task::JoinHandle<Result<(), ::scheduler::ServeError>>>,
    }

    impl TsoFixture {
        pub(crate) fn client(&self) -> mpsc::Sender<RevisionRequest> {
            self.revision_tx.clone()
        }

        pub(crate) fn scheduler(&self) -> crate::scheduler::Client {
            self.control.clone()
        }

        pub(crate) fn scheduler_handle(&self) -> crate::context::SchedulerHandle {
            crate::context::SchedulerHandle {
                revisions: self.revision_tx.clone(),
                addresses: self.address_tx.clone(),
            }
        }

        pub(crate) fn addresses(&self) -> mpsc::Sender<PeerAddressRequest> {
            self.address_tx.clone()
        }

        pub(crate) async fn register(&self, store: &Store) {
            self.control.clone().put_store(store).await.unwrap();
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
        let SocketAddr::V4(address) = server.local_addr() else {
            panic!("scheduler must bind an IPv4 endpoint");
        };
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

        let mut client = crate::scheduler::Client::connect(address)
            .await
            .expect("scheduler discovery must succeed");
        client.alloc_id(10_000).await.unwrap();
        let control = client.clone();
        let permit_capacity = configs().node.admission_permits.get() * 3;
        let (revision_tx, revision_rx) = mpsc::channel(permit_capacity);
        let (address_tx, address_rx) = mpsc::channel(permit_capacity);
        let (stop, stop_rx) = watch::channel(false);
        let (heartbeats, _heartbeat_rx) = watch::channel(Arc::new(HeartbeatState::Pending));
        let client_task = tokio::spawn(crate::scheduler::test_support::run_ports(
            client,
            revision_rx,
            address_rx,
            stop_rx,
        ));

        TsoFixture {
            revision_tx,
            address_tx,
            control,
            heartbeats,
            stop,
            client_task: Some(client_task),
            shutdown: Some(shutdown),
            task: Some(task),
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/node.rs"]
mod tests;
