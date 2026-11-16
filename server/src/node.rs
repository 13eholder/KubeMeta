mod router;

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddrV4;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use kubemeta_rocksdb::{Db, Direction, IteratorMode, ReadOptions, WriteBatch};
use router::Router;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, sleep_until};

use crate::codec::{CodecError, decode_value, encode_value};
use crate::command::{
    ExecutionError, RangeCommand, RangeOutcome, Region, RegionContext, RegionHeartbeat, Store,
    StoreHeartbeat, TxnCommand, TxnOutcome,
};
use crate::config::Config;
use crate::context::{NodeContext, StoreMeta};
use crate::peer::Peer;
use crate::raft::{AddressBook, RaftStartError, SnapshotManager, SnapshotStoreError, create_raft};
use crate::scheduler::{
    BootstrapOutcome, Client, REGION_HEARTBEAT_INTERVAL, REGION_HEARTBEAT_RETRY,
    RegionHeartbeatEvent, RegionHeartbeatSession, STORE_HEARTBEAT_INTERVAL, SchedulerError,
};
use crate::storage::{
    LOG_CF, META_CF, META_REGION_KEY, META_STORE_KEY, RAFT_NS, SharedStorage, meta_region_key,
    raft_region_prefix,
};

const BOOTSTRAP_POLL_INTERVAL: Duration = Duration::from_millis(200);
const HEALTH_CHECK_INTERVAL: Duration = Duration::from_secs(1);
const MAX_HEARTBEAT_RETRIES: usize = 5;

#[derive(Debug, thiserror::Error)]
pub(crate) enum NodeOpenError {
    #[error("create storage directory")]
    CreateDir(#[source] std::io::Error),
    #[error(transparent)]
    Storage(#[from] kubemeta_rocksdb::Error),
    #[error("metadata codec failed")]
    Codec(#[from] CodecError),
    #[error("corrupt persisted metadata: {0}")]
    CorruptMetadata(String),
    #[error("restore snapshots")]
    Snapshot(#[from] SnapshotStoreError),
    #[error("scheduler control plane request failed")]
    Scheduler(#[from] SchedulerError),
    #[error(
        "persisted cluster identity differs from the scheduler (persisted {persisted}, scheduler {scheduler})"
    )]
    ClusterIdMismatch { persisted: u64, scheduler: u64 },
    #[error("persisted regions require a bootstrapped scheduler")]
    SchedulerNotBootstrapped,
    #[error("timed out waiting for peer stores to join bootstrap")]
    BootstrapTimeout,
    #[error("bootstrapped region {region_id} does not include local store {store_id}")]
    LocalStoreExcluded { store_id: u64, region_id: u64 },
    #[error("assemble raft peer for region {region_id}")]
    AssemblePeer {
        region_id: u64,
        #[source]
        source: Box<RaftStartError>,
    },
    #[error("blocking metadata task cancelled")]
    Join(#[source] tokio::task::JoinError),
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum NodeRuntimeError {
    #[error("raft group reached a fatal state")]
    GroupFatal(#[source] Box<openraft::error::Fatal<u64>>),
    #[error("scheduler heartbeat failed")]
    Heartbeat(#[source] SchedulerError),
}

pub(crate) struct NodeStorage {
    storage: SharedStorage,
    ctx: Arc<NodeContext>,
    router: Arc<Router>,
    snapshot_manager: SnapshotManager,
    stopping: AtomicBool,
}

impl NodeStorage {
    fn new(
        ctx: Arc<NodeContext>,
        storage: SharedStorage,
        snapshot_manager: SnapshotManager,
    ) -> Self {
        let router = Arc::new(Router::new(Arc::clone(&ctx)));
        Self {
            storage,
            ctx,
            router,
            snapshot_manager,
            stopping: AtomicBool::new(false),
        }
    }

    pub(crate) fn store_meta(&self) -> &StoreMeta {
        &self.ctx.store_meta
    }

    pub(crate) fn replication_peer(&self, region_id: u64) -> Option<Peer> {
        self.router.peer(region_id)
    }

    pub(crate) async fn vote(
        &self,
        region_id: u64,
        rpc: openraft::raft::VoteRequest<u64>,
    ) -> Option<Result<openraft::raft::VoteResponse<u64>, openraft::error::RaftError<u64>>> {
        let peer = self.replication_peer(region_id)?;
        Some(peer.vote(rpc).await)
    }

    pub(crate) async fn append_entries(
        &self,
        region_id: u64,
        rpc: openraft::raft::AppendEntriesRequest<crate::raft::TypeConfig>,
    ) -> Option<Result<openraft::raft::AppendEntriesResponse<u64>, openraft::error::RaftError<u64>>>
    {
        let peer = self.replication_peer(region_id)?;
        Some(peer.append_entries(rpc).await)
    }

    pub(crate) async fn install_snapshot(
        &self,
        region_id: u64,
        rpc: openraft::raft::InstallSnapshotRequest<crate::raft::TypeConfig>,
    ) -> Option<
        Result<
            openraft::raft::InstallSnapshotResponse<u64>,
            openraft::error::RaftError<u64, openraft::error::InstallSnapshotError>,
        >,
    > {
        let peer = self.replication_peer(region_id)?;
        Some(peer.install_snapshot(rpc).await)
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

    async fn assemble_peer(&self, region_id: u64) -> Result<Peer, RaftStartError> {
        let peer_id = self.ctx.store_meta.local_peer(region_id).peer_id;
        let raft_group = create_raft(
            peer_id,
            region_id,
            self.ctx.store_meta.cluster_id,
            &self.snapshot_manager,
            &self.ctx.config.raft,
            &self.storage,
            &self.ctx.addresses,
        )
        .await?;
        Ok(Peer::new(
            peer_id,
            region_id,
            Arc::clone(&self.ctx),
            raft_group,
        ))
    }

    fn begin_stop(&self) {
        if self.stopping.swap(true, Ordering::AcqRel) {
            return;
        }
        for peer in self.router.peers() {
            peer.close();
        }
    }

    async fn check_raft_groups(&self) -> Result<(), NodeRuntimeError> {
        let stopping = self.stopping.load(Ordering::Acquire);
        for peer in self.router.peers() {
            if let Some(source) = peer.core_stop_reason().await {
                if stopping && source == openraft::error::Fatal::Stopped {
                    continue;
                }
                tracing::error!(
                    event = "worker.failed",
                    phase = "node_observe",
                    cluster_id = self.ctx.store_meta.cluster_id,
                    store_id = self.ctx.store_meta.store_id,
                    region_id = peer.region_id(),
                    error = ?source
                );
                return Err(NodeRuntimeError::GroupFatal(Box::new(source)));
            }
        }
        Ok(())
    }

    pub(crate) async fn stop(&self) -> Result<(), NodeRuntimeError> {
        self.begin_stop();
        let peers = self.router.peers();
        let mut failure = None;
        for peer in &peers {
            if let Err(source) = peer.stop().await {
                let error = NodeRuntimeError::GroupFatal(Box::new(source));
                tracing::error!(
                    event = "worker.failed",
                    phase = "node_stop",
                    cluster_id = self.ctx.store_meta.cluster_id,
                    store_id = self.ctx.store_meta.store_id,
                    region_id = peer.region_id(),
                    error = ?error
                );
                if failure.is_none() {
                    failure = Some(error);
                }
            }
        }
        self.router.clear();
        failure.map_or(Ok(()), Err)
    }
}

#[cfg(test)]
impl NodeStorage {
    pub(crate) fn new_for_test(
        ctx: Arc<NodeContext>,
        storage: SharedStorage,
        snapshot_manager: SnapshotManager,
    ) -> Self {
        Self::new(ctx, storage, snapshot_manager)
    }

    pub(crate) async fn start_single_for_test(&self) -> Result<(), RaftStartError> {
        let deadline =
            Instant::now() + Duration::from_millis(self.ctx.config.raft.region_start_timeout_ms);
        let region_ids: Vec<u64> = self.ctx.store_meta.regions().keys().copied().collect();
        for region_id in &region_ids {
            let peer = self.assemble_peer(*region_id).await?;
            self.router.stage(peer);
        }
        for region_id in &region_ids {
            let peer = self
                .router
                .peer(*region_id)
                .expect("staged peer must exist during test startup");
            peer.start(deadline).await?;
            self.router.register(peer);
        }
        Ok(())
    }

    pub(crate) fn registered_raft_group_for_test(
        &self,
        region_id: u64,
    ) -> Option<crate::raft::RaftGroup> {
        self.router
            .peer(region_id)
            .map(|peer| peer.raft_group_for_test().clone())
    }

    pub(crate) fn begin_stop_for_test(&self) {
        self.begin_stop();
    }

    pub(crate) fn stage_for_test(&self, peer: Peer) {
        self.router.stage(peer);
    }

    pub(crate) fn register_region_for_test(&self, region_id: u64) {
        let peer = self
            .router
            .peer(region_id)
            .expect("staged peer must exist during test registration");
        self.router.register(peer);
    }
}

pub(crate) struct OpenedNode {
    node: Arc<NodeStorage>,
    store: Store,
    staged: Vec<(u64, Peer)>,
}

impl OpenedNode {
    pub(crate) async fn open(
        config: Config,
        client_local_addr: SocketAddrV4,
        peer_local_addr: SocketAddrV4,
    ) -> Result<Self, NodeOpenError> {
        let data_dir = config.storage.data_dir.clone();
        let snap_dir = config.storage.snap_dir.clone();
        let (storage, persisted, snapshots) = blocking(move || {
            fs_err::create_dir_all(&data_dir).map_err(NodeOpenError::CreateDir)?;
            fs_err::create_dir_all(&snap_dir).map_err(NodeOpenError::CreateDir)?;
            let storage = SharedStorage::open(&data_dir)?;
            let persisted = load_meta(&storage)?;
            let snapshots =
                SnapshotManager::open(snap_dir, persisted.as_ref().map(StoreMeta::regions))?;
            Ok((storage, persisted, snapshots))
        })
        .await?;

        let mut client = Client::connect(config.scheduler.endpoint).await?;
        let bootstrapped = client.is_bootstrapped().await?;

        let mut store_meta = match persisted {
            Some(meta) => {
                if meta.cluster_id != client.cluster_id() {
                    return Err(NodeOpenError::ClusterIdMismatch {
                        persisted: meta.cluster_id,
                        scheduler: client.cluster_id(),
                    });
                }
                if !bootstrapped && !meta.regions().is_empty() {
                    return Err(NodeOpenError::SchedulerNotBootstrapped);
                }
                meta
            }
            None => {
                let store_id = client.alloc_id(1).await?.first_id;
                let cluster_id = client.cluster_id();
                let shared = storage.clone();
                blocking(move || persist_identity(&shared, cluster_id, store_id)).await?;
                StoreMeta::new(cluster_id, store_id)
            }
        };

        let store = Store {
            store_id: store_meta.store_id,
            client_address: client_local_addr.to_string(),
            peer_address: peer_local_addr.to_string(),
        };
        client.put_store(&store).await?;

        if store_meta.regions().is_empty() {
            let deadline = Instant::now() + Duration::from_millis(config.node.bootstrap_timeout_ms);
            let region = bootstrap_region(&mut client, store_meta.store_id, deadline).await?;
            if !region
                .peers
                .iter()
                .any(|peer| peer.store_id == store_meta.store_id)
            {
                return Err(NodeOpenError::LocalStoreExcluded {
                    store_id: store_meta.store_id,
                    region_id: region.region_id,
                });
            }
            store_meta.add_region(region);
            let shared = storage.clone();
            store_meta = blocking(move || {
                persist_regions(&shared, store_meta.regions())?;
                Ok(store_meta)
            })
            .await?;
        }

        let addresses = AddressBook::new(client.clone());
        let ctx = Arc::new(NodeContext {
            config,
            store_meta,
            scheduler: client,
            addresses,
        });
        let node = Arc::new(NodeStorage::new(ctx, storage, snapshots));

        let mut staged = Vec::with_capacity(node.store_meta().regions().len());
        for &region_id in node.store_meta().regions().keys() {
            let peer = node.assemble_peer(region_id).await.map_err(|source| {
                NodeOpenError::AssemblePeer {
                    region_id,
                    source: Box::new(source),
                }
            })?;
            node.router.stage(peer.clone());
            staged.push((region_id, peer));
        }

        Ok(Self {
            node,
            store,
            staged,
        })
    }

    pub(crate) fn handle(&self) -> Arc<NodeStorage> {
        Arc::clone(&self.node)
    }

    pub(crate) async fn start(
        self,
        stop: watch::Receiver<bool>,
    ) -> Result<RunningNode, RaftStartError> {
        let region_timeout =
            Duration::from_millis(self.node.ctx.config.raft.region_start_timeout_ms);
        let mut peers = Vec::with_capacity(self.staged.len());
        for (region_id, peer) in self.staged {
            let deadline = Instant::now() + region_timeout;
            peer.start(deadline).await.map_err(|source| {
                tracing::error!(
                    event = "worker.failed",
                    phase = "node_start",
                    region_id,
                    error = ?source
                );
                source
            })?;
            self.node.router.register(peer.clone());
            peers.push(peer);
        }

        let background = tokio::spawn(run_background(
            Arc::clone(&self.node),
            self.store,
            peers,
            stop,
        ));
        Ok(RunningNode {
            node: self.node,
            background: Some(background),
        })
    }

    pub(crate) async fn abort(self) -> Result<(), NodeRuntimeError> {
        self.node.stop().await
    }
}

pub(crate) struct RunningNode {
    node: Arc<NodeStorage>,
    background: Option<JoinHandle<Result<(), NodeRuntimeError>>>,
}

impl RunningNode {
    pub(crate) fn handle(&self) -> Arc<NodeStorage> {
        Arc::clone(&self.node)
    }

    pub(crate) fn begin_stop(&self) {
        self.node.begin_stop();
    }

    pub(crate) async fn wait_background(&mut self) -> Result<(), NodeRuntimeError> {
        let Some(handle) = self.background.take() else {
            return Ok(());
        };
        match handle.await {
            Ok(result) => result,
            Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
            Err(_) => Ok(()),
        }
    }

    pub(crate) async fn shutdown(mut self) -> Result<(), NodeRuntimeError> {
        self.node.begin_stop();
        let bg_result = if let Some(handle) = self.background.take() {
            match handle.await {
                Ok(result) => result,
                Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
                Err(_) => Ok(()),
            }
        } else {
            Ok(())
        };
        let stop_result = self.node.stop().await;
        stop_result?;
        bg_result
    }
}

struct HeartbeatState {
    session: Option<RegionHeartbeatSession>,
    last_reported: BTreeMap<u64, (Option<u64>, u64)>,
    region_failures: usize,
    stream_retry_at: Option<Instant>,
    store_due: Instant,
    region_due: BTreeMap<u64, Instant>,
}

impl HeartbeatState {
    fn new(now: Instant) -> Self {
        Self {
            session: None,
            last_reported: BTreeMap::new(),
            region_failures: 0,
            stream_retry_at: None,
            store_due: now,
            region_due: BTreeMap::new(),
        }
    }

    fn collect_due_heartbeats(
        &mut self,
        peers: &[Peer],
        check_at: Instant,
        leader_regions: &mut Vec<u64>,
    ) -> Vec<((Option<u64>, u64), RegionHeartbeat)> {
        leader_regions.clear();
        let mut to_send = Vec::new();
        for peer in peers {
            let snap = peer.heartbeat_snapshot();
            let is_leader = snap.leader_id == Some(snap.peer_id);
            if !is_leader {
                self.last_reported.remove(&snap.region_id);
                self.region_due.remove(&snap.region_id);
                continue;
            }
            leader_regions.push(snap.region_id);
            if let Some(retry_at) = self.stream_retry_at {
                self.region_due.entry(snap.region_id).or_insert(retry_at);
            }
            let current = (snap.leader_id, snap.leader_term);
            let changed = self.last_reported.get(&snap.region_id) != Some(&current);
            let due = self
                .region_due
                .get(&snap.region_id)
                .is_none_or(|deadline| check_at >= *deadline);
            let should_send = if self.region_failures > 0 {
                due
            } else {
                changed || due
            };
            if should_send {
                to_send.push((current, snap));
            }
        }
        to_send
    }

    fn next_wake(&self, health_due: Instant) -> Instant {
        let next_region_wake = self
            .region_due
            .values()
            .copied()
            .min()
            .unwrap_or(health_due);
        self.store_due.min(health_due).min(next_region_wake)
    }

    fn on_store_reregistered(&mut self, cluster_id: u64, store_id: u64, now: Instant) {
        if self.region_failures > 0 {
            tracing::info!(
                event = "region.heartbeat_recovered",
                phase = "store_heartbeat",
                cluster_id,
                store_id
            );
        }
        self.session = None;
        self.last_reported.clear();
        self.region_failures = 0;
        self.stream_retry_at = None;
        for deadline in self.region_due.values_mut() {
            *deadline = now;
        }
    }

    fn on_region_stream_error(
        &mut self,
        cluster_id: u64,
        store_id: u64,
        leader_regions: &[u64],
        error: SchedulerError,
    ) -> Result<(), NodeRuntimeError> {
        self.session = None;
        self.last_reported.clear();
        self.region_failures += 1;
        if self.region_failures >= MAX_HEARTBEAT_RETRIES {
            return Err(NodeRuntimeError::Heartbeat(error));
        }
        let retry_at = Instant::now() + REGION_HEARTBEAT_RETRY;
        self.stream_retry_at = Some(retry_at);
        if self.region_failures == 1 {
            tracing::warn!(
                event = "region.heartbeat_degraded",
                phase = "region_heartbeat",
                cluster_id,
                store_id,
                error = ?error
            );
        }
        self.store_due = self.store_due.min(retry_at);
        for deadline in self.region_due.values_mut() {
            *deadline = retry_at;
        }
        for &region_id in leader_regions {
            self.region_due.insert(region_id, retry_at);
        }
        Ok(())
    }

    fn on_region_accepted(&mut self, cluster_id: u64, store_id: u64, region_id: u64) {
        if self.region_failures > 0 {
            self.region_failures = 0;
            self.stream_retry_at = None;
            tracing::info!(
                event = "region.heartbeat_recovered",
                phase = "region_heartbeat",
                cluster_id,
                store_id,
                region_id
            );
        }
        tracing::trace!(event = "region.heartbeat_accepted", region_id);
    }
}

async fn run_background(
    node: Arc<NodeStorage>,
    store: Store,
    peers: Vec<Peer>,
    mut stop: watch::Receiver<bool>,
) -> Result<(), NodeRuntimeError> {
    let mut client = node.ctx.scheduler.clone();
    let cluster_id = node.ctx.store_meta.cluster_id;
    let (wake_tx, mut wake_rx) = mpsc::channel::<()>(1);
    let _watchers = WatcherGuard(
        peers
            .iter()
            .map(|peer| {
                let mut rx = peer.metrics_watch();
                let tx = wake_tx.clone();
                tokio::spawn(async move {
                    while rx.changed().await.is_ok() {
                        let _ = tx.try_send(());
                    }
                })
            })
            .collect(),
    );
    let start_at = Instant::now();
    let mut state = HeartbeatState::new(start_at);
    let mut health_due = start_at + HEALTH_CHECK_INTERVAL;
    let mut leader_regions = Vec::with_capacity(peers.len());

    loop {
        if *stop.borrow_and_update() {
            return Ok(());
        }
        let now = Instant::now();
        if now >= health_due {
            node.check_raft_groups().await?;
            health_due = now + HEALTH_CHECK_INTERVAL;
        }

        if now >= state.store_due {
            let hb = StoreHeartbeat {
                store_id: store.store_id,
                replica_count: peers.len() as u32,
            };
            tokio::select! {
                biased;
                _ = stop.changed() => {
                    if *stop.borrow_and_update() {
                        return Ok(());
                    }
                }
                result = client.store_heartbeat(&store, &hb) => {
                    let reregistered = result.map_err(NodeRuntimeError::Heartbeat)?;
                    let refreshed_at = Instant::now();
                    state.store_due = refreshed_at + STORE_HEARTBEAT_INTERVAL;
                    if reregistered {
                        state.on_store_reregistered(cluster_id, store.store_id, refreshed_at);
                    }
                }
            }
        }

        let to_send = state.collect_due_heartbeats(&peers, Instant::now(), &mut leader_regions);

        let mut stream_error = None;
        for (current, snap) in to_send {
            let region_id = snap.region_id;
            if state.session.is_none() {
                let opened = tokio::select! {
                    biased;
                    _ = stop.changed() => {
                        if *stop.borrow_and_update() {
                            return Ok(());
                        }
                        continue;
                    }
                    result = client.open_region_heartbeat() => result,
                };
                match opened {
                    Ok(new_session) => state.session = Some(new_session),
                    Err(error) => {
                        stream_error = Some(error);
                        break;
                    }
                }
            }
            if let Some(active) = state.session.as_mut() {
                match active.try_send(snap) {
                    Ok(true) => {
                        state.last_reported.insert(region_id, current);
                        state
                            .region_due
                            .insert(region_id, Instant::now() + REGION_HEARTBEAT_INTERVAL);
                    }
                    Ok(false) => {
                        state
                            .region_due
                            .insert(region_id, Instant::now() + REGION_HEARTBEAT_RETRY);
                    }
                    Err(error) => {
                        stream_error = Some(error);
                        break;
                    }
                }
            }
        }

        if let Some(error) = stream_error {
            state.on_region_stream_error(cluster_id, store.store_id, &leader_regions, error)?;
            continue;
        }

        let next_wake = state.next_wake(health_due);

        tokio::select! {
            biased;
            changed = stop.changed() => {
                if changed.is_err() || *stop.borrow_and_update() {
                    return Ok(());
                }
            }
            event = async {
                state.session.as_mut().unwrap().next_event().await
            }, if state.session.is_some() => {
                match event {
                    Ok(RegionHeartbeatEvent::Accepted { region_id }) => {
                        state.on_region_accepted(cluster_id, store.store_id, region_id);
                    }
                    Ok(RegionHeartbeatEvent::Retry { region_id }) => {
                        state
                            .region_due
                            .insert(region_id, Instant::now() + REGION_HEARTBEAT_RETRY);
                    }
                    Ok(RegionHeartbeatEvent::Failed { region_id, source }) => {
                        tracing::error!(
                            event = "region.heartbeat_failed",
                            region_id,
                            error = ?source
                        );
                        return Err(NodeRuntimeError::Heartbeat(source));
                    }
                    Err(error) => {
                        state.on_region_stream_error(
                            cluster_id,
                            store.store_id,
                            &leader_regions,
                            error,
                        )?;
                    }
                }
            }
            Some(()) = wake_rx.recv() => {}
            _ = sleep_until(next_wake) => {}
        }
    }
}

struct WatcherGuard(Vec<JoinHandle<()>>);

impl Drop for WatcherGuard {
    fn drop(&mut self) {
        for watcher in &self.0 {
            watcher.abort();
        }
    }
}

async fn bootstrap_region(
    client: &mut Client,
    store_id: u64,
    deadline: Instant,
) -> Result<Region, NodeOpenError> {
    loop {
        match client.bootstrap(store_id).await? {
            BootstrapOutcome::Ready(region) => return Ok(region),
            BootstrapOutcome::Pending => {
                if Instant::now() >= deadline {
                    return Err(NodeOpenError::BootstrapTimeout);
                }
                sleep(BOOTSTRAP_POLL_INTERVAL).await;
            }
        }
    }
}

fn collect_raft_regions(
    db: &Db,
    cf_name: &'static str,
    regions: &mut BTreeSet<u64>,
) -> Result<(), NodeOpenError> {
    let cf = db.column_family(cf_name);
    let mut seek_buf = [0u8; 9];
    let mut first = true;
    loop {
        let item = {
            let seek: &[u8] = if first { &[RAFT_NS] } else { &seek_buf };
            db.iterator_cf(
                cf,
                ReadOptions::default(),
                IteratorMode::From(seek, Direction::Forward),
            )
            .next()
        };
        let Some(item) = item else {
            break;
        };
        let (key, _) = item?;
        if key.first().copied() != Some(RAFT_NS) {
            break;
        }
        if key.len() < 9 {
            return Err(NodeOpenError::CorruptMetadata(format!(
                "raft key in {cf_name} must contain an 8-byte region_id, got {} bytes",
                key.len()
            )));
        }
        let region_id = u64::from_be_bytes(key[1..9].try_into().unwrap());
        regions.insert(region_id);
        let Some(next_region_id) = region_id.checked_add(1) else {
            break;
        };
        seek_buf = raft_region_prefix(next_region_id);
        first = false;
    }
    Ok(())
}

fn validate_persisted_identity(cluster_id: u64, store_id: u64) -> Result<(), NodeOpenError> {
    if cluster_id == 0 {
        return Err(NodeOpenError::CorruptMetadata(String::from(
            "persisted cluster_id must not be 0",
        )));
    }
    if store_id == 0 || store_id == u64::MAX {
        return Err(NodeOpenError::CorruptMetadata(format!(
            "persisted store_id must not be 0 or u64::MAX, got {store_id}"
        )));
    }
    Ok(())
}

fn validate_persisted_region(
    meta: &StoreMeta,
    key_region_id: u64,
    region: &Region,
) -> Result<(), NodeOpenError> {
    if key_region_id != region.region_id {
        return Err(NodeOpenError::CorruptMetadata(format!(
            "region metadata key id {key_region_id} does not match payload region id {}",
            region.region_id
        )));
    }
    let region_id = region.region_id;
    if region_id == 0 || region_id == u64::MAX {
        return Err(NodeOpenError::CorruptMetadata(format!(
            "region id must not be 0 or u64::MAX, got {region_id}"
        )));
    }
    if meta.regions().contains_key(&region_id) {
        return Err(NodeOpenError::CorruptMetadata(format!(
            "duplicate persisted region {region_id}"
        )));
    }
    let (start, end) = (&region.range.start_key, &region.range.end_key);
    if start.is_empty() || start >= end {
        return Err(NodeOpenError::CorruptMetadata(format!(
            "region {region_id} carries invalid range"
        )));
    }
    for (&existing_id, existing) in meta.regions() {
        let (other_start, other_end) = (&existing.range.start_key, &existing.range.end_key);
        if !(start >= other_end || other_start >= end) {
            return Err(NodeOpenError::CorruptMetadata(format!(
                "region {region_id} range overlaps existing region {existing_id}"
            )));
        }
    }
    if region.peers.is_empty() {
        return Err(NodeOpenError::CorruptMetadata(format!(
            "region {region_id} peers must not be empty"
        )));
    }
    let mut peer_ids = BTreeSet::new();
    let mut peer_stores = BTreeSet::new();
    for peer in &region.peers {
        if peer.peer_id == 0
            || peer.peer_id == u64::MAX
            || peer.store_id == 0
            || peer.store_id == u64::MAX
        {
            return Err(NodeOpenError::CorruptMetadata(format!(
                "region {region_id} carries invalid peer identity"
            )));
        }
        if !peer_ids.insert(peer.peer_id) {
            return Err(NodeOpenError::CorruptMetadata(format!(
                "region {region_id} carries duplicate peer_id {}",
                peer.peer_id
            )));
        }
        if !peer_stores.insert(peer.store_id) {
            return Err(NodeOpenError::CorruptMetadata(format!(
                "region {region_id} carries duplicate store_id {}",
                peer.store_id
            )));
        }
    }
    if !peer_stores.contains(&meta.store_id) {
        return Err(NodeOpenError::CorruptMetadata(format!(
            "region {region_id} does not include local store {}",
            meta.store_id
        )));
    }
    Ok(())
}

pub(crate) fn load_meta(storage: &SharedStorage) -> Result<Option<StoreMeta>, NodeOpenError> {
    let db = storage.db();
    let mut raft_regions = BTreeSet::new();
    collect_raft_regions(&db, META_CF, &mut raft_regions)?;
    collect_raft_regions(&db, LOG_CF, &mut raft_regions)?;

    let identity = db.get_pinned_cf(db.column_family(META_CF), &META_STORE_KEY)?;
    let Some(bytes) = identity else {
        let has_region_meta = match db
            .iterator_cf(
                db.column_family(META_CF),
                ReadOptions::default(),
                IteratorMode::From(&META_REGION_KEY, Direction::Forward),
            )
            .next()
        {
            Some(item) => {
                let (key, _) = item?;
                key.starts_with(&META_REGION_KEY)
            }
            None => false,
        };
        assert!(
            !has_region_meta,
            "persisted region metadata requires persisted store identity"
        );
        assert!(
            raft_regions.is_empty(),
            "persisted raft data for regions {raft_regions:?} requires persisted store identity"
        );
        return Ok(None);
    };
    let (cluster_id, store_id) = decode_value(bytes.as_ref())?;
    validate_persisted_identity(cluster_id, store_id)?;
    let mut meta = StoreMeta::new(cluster_id, store_id);
    for item in db.iterator_cf(
        db.column_family(META_CF),
        ReadOptions::default(),
        IteratorMode::From(&META_REGION_KEY, Direction::Forward),
    ) {
        let (key, value) = item?;
        if !key.starts_with(&META_REGION_KEY) {
            break;
        }
        if key.len() != 10 {
            return Err(NodeOpenError::CorruptMetadata(format!(
                "region metadata key length must be 10, got {}",
                key.len()
            )));
        }
        let key_region_id = u64::from_be_bytes(key[2..10].try_into().unwrap());
        let region: Region = decode_value(&value)?;
        validate_persisted_region(&meta, key_region_id, &region)?;
        meta.add_region(region);
    }
    for region_id in raft_regions {
        assert!(
            meta.regions().contains_key(&region_id),
            "persisted raft data for region {region_id} requires persisted region metadata"
        );
    }
    Ok(Some(meta))
}

pub(crate) fn persist_identity(
    storage: &SharedStorage,
    cluster_id: u64,
    store_id: u64,
) -> Result<(), NodeOpenError> {
    let db = storage.db();
    let mut batch = WriteBatch::default();
    batch.put_cf(
        db.column_family(META_CF),
        META_STORE_KEY,
        encode_value(&(cluster_id, store_id)).map_err(CodecError::from)?,
    );
    db.write_sync(batch)?;
    Ok(())
}

pub(crate) fn persist_regions(
    storage: &SharedStorage,
    regions: &BTreeMap<u64, Region>,
) -> Result<(), NodeOpenError> {
    let db = storage.db();
    let mut batch = WriteBatch::default();
    let expected: BTreeSet<u64> = regions.keys().copied().collect();
    for item in db.iterator_cf(
        db.column_family(META_CF),
        ReadOptions::default(),
        IteratorMode::From(&META_REGION_KEY, Direction::Forward),
    ) {
        let (key, _) = item?;
        if !key.starts_with(&META_REGION_KEY) {
            break;
        }
        let region_id = key
            .get(2..10)
            .and_then(|bytes| bytes.try_into().ok())
            .map(u64::from_be_bytes);
        if region_id.is_none_or(|id| !expected.contains(&id)) {
            batch.delete_cf(db.column_family(META_CF), &key);
        }
    }
    for (&region_id, region) in regions {
        batch.put_cf(
            db.column_family(META_CF),
            meta_region_key(region_id),
            encode_value(region).map_err(CodecError::from)?,
        );
    }
    db.write_sync(batch)?;
    Ok(())
}

async fn blocking<T, F>(operation: F) -> Result<T, NodeOpenError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, NodeOpenError> + Send + 'static,
{
    match tokio::task::spawn_blocking(operation).await {
        Ok(result) => result,
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => Err(NodeOpenError::Join(error)),
    }
}

#[cfg(test)]
#[path = "../tests/unit/node.rs"]
mod tests;
