mod raft;

use std::future::Future;
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use kubemeta_proto::kubemeta::kv_server::KvServer;
pub(crate) use raft::PeerServer;
use scheduler::CanonicalAddress;
use tokio::net::TcpSocket;
use tokio::sync::oneshot;
use tokio::task::{JoinError, JoinHandle, JoinSet};
use tokio::time::{Instant, sleep, sleep_until, timeout};
use tonic::transport::Server as TonicServer;
use tonic::transport::server::TcpIncoming;

use crate::bootstrap::{self, AssembledNode, BootstrapError};
use crate::config::{Config, NetworkConfig};
use crate::node::{NodeRuntimeError, NodeStartError, NodeStopError, NodeStorage};
use crate::peer::HeartbeatSnapshot;
use crate::scheduler::{
    Epoch, PeerInput, PeerProgressInput, RegionHeartbeatInput, RegionHeartbeatStream,
    StoreHeartbeatInput,
};
use crate::service::KvStore;
use crate::tasks::TaskSetError;

const HEARTBEAT_ACK_DEADLINE: Duration = Duration::from_secs(5);
const HEARTBEAT_CHANGE_TICK: Duration = Duration::from_secs(1);
const HEARTBEAT_RETRY_BACKOFF: Duration = Duration::from_secs(1);
const HEARTBEAT_MAX_CONSECUTIVE_FAILURES: u32 = 5;
pub(crate) const LISTEN_BACKLOG: u32 = 1024;

#[derive(Clone, Copy)]
pub(crate) struct HeartbeatConfig {
    pub(crate) store_interval: Duration,
    pub(crate) region_interval: Duration,
    pub(crate) ack_deadline: Duration,
    pub(crate) retry_backoff: Duration,
    pub(crate) max_consecutive_failures: u32,
}

impl HeartbeatConfig {
    pub(crate) fn new(store_interval: Duration, region_interval: Duration) -> Self {
        Self {
            store_interval,
            region_interval,
            ack_deadline: HEARTBEAT_ACK_DEADLINE,
            retry_backoff: HEARTBEAT_RETRY_BACKOFF,
            max_consecutive_failures: HEARTBEAT_MAX_CONSECUTIVE_FAILURES,
        }
    }
}

#[derive(Debug)]
pub struct BindError {
    source: BindErrorSource,
}

impl std::fmt::Display for BindError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}", self.source)
    }
}

impl std::error::Error for BindError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source.source()
    }
}

#[derive(Debug, thiserror::Error)]
enum BindErrorSource {
    #[error("invalid network config {field}: {reason}")]
    Network { field: &'static str, reason: String },
    #[error("bind client endpoint {address}")]
    Client {
        address: SocketAddr,
        #[source]
        source: std::io::Error,
    },
    #[error("bind peer endpoint {address}")]
    Peer {
        address: SocketAddr,
        #[source]
        source: std::io::Error,
    },
}

#[derive(Debug)]
pub struct RunError {
    source: RunFailure,
}

impl std::fmt::Display for RunError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}", self.source)?;
        if let RunFailure::Cleanup { cleanup, .. } = &self.source {
            let mut source = std::error::Error::source(&**cleanup);
            while let Some(error) = source {
                write!(formatter, ": {error}")?;
                source = std::error::Error::source(error);
            }
        }
        Ok(())
    }
}

impl std::error::Error for RunError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source.source()
    }
}

#[derive(Debug, thiserror::Error)]
enum RunFailure {
    #[error("assemble node: {0}")]
    Assemble(#[source] BootstrapError),
    #[error("listen peer endpoint")]
    ListenPeer(#[source] std::io::Error),
    #[error("listen client endpoint")]
    ListenClient(#[source] std::io::Error),
    #[error(transparent)]
    Start(NodeStartError),
    #[error(transparent)]
    Stop(NodeStopError),
    #[error("serve client endpoint")]
    Client(#[source] tonic::transport::Error),
    #[error("peer server exited with a transport error")]
    PeerTransport(#[source] tonic::transport::Error),
    #[error("peer server task ended unexpectedly")]
    PeerCancelled(#[source] JoinError),
    #[error(transparent)]
    GroupFatal(NodeRuntimeError),
    #[error(transparent)]
    TaskCancelled(TaskSetError),
    #[error("region heartbeat task ended before the first acknowledgement")]
    RegionReady,
    #[error("run failed: {primary}; stop cleanup failed: {cleanup}")]
    Cleanup {
        #[source]
        primary: Box<RunFailure>,
        cleanup: Box<RunFailure>,
    },
}

enum ExitEvent {
    GateOpen,
    Shutdown,
    ClientServed(Result<(), tonic::transport::Error>),
    Failure(Box<RunFailure>),
}

#[derive(Debug)]
pub struct Server {
    config: Config,
    client_socket: TcpSocket,
    client_local_addr: SocketAddr,
    peer_socket: TcpSocket,
    peer_local_addr: SocketAddr,
}

impl Server {
    pub fn bind(config: Config) -> Result<Server, BindError> {
        if let Some((field, reason)) =
            network_violation(&config.network, &config.scheduler.endpoint)
        {
            return Err(BindError {
                source: BindErrorSource::Network { field, reason },
            });
        }
        let client_address = CanonicalAddress::parse(&config.network.client_address)
            .expect("client address was validated before binding");
        let client_socket = bind_client_socket(client_address).map_err(|source| BindError {
            source: BindErrorSource::Client {
                address: SocketAddr::from(client_address.socket_addr()),
                source,
            },
        })?;
        let client_local_addr = client_socket.local_addr().map_err(|source| BindError {
            source: BindErrorSource::Client {
                address: SocketAddr::from(client_address.socket_addr()),
                source,
            },
        })?;
        let peer_address = CanonicalAddress::parse(&config.network.peer_address)
            .expect("peer address was validated before binding");
        let peer_socket = bind_peer_socket(peer_address).map_err(|source| BindError {
            source: BindErrorSource::Peer {
                address: SocketAddr::from(peer_address.socket_addr()),
                source,
            },
        })?;
        let peer_local_addr = peer_socket.local_addr().map_err(|source| BindError {
            source: BindErrorSource::Peer {
                address: SocketAddr::from(peer_address.socket_addr()),
                source,
            },
        })?;
        Ok(Server {
            config,
            client_socket,
            client_local_addr,
            peer_socket,
            peer_local_addr,
        })
    }

    pub fn client_addr(&self) -> SocketAddr {
        self.client_local_addr
    }

    pub async fn run<F>(self, shutdown: F) -> Result<(), RunError>
    where
        F: Future<Output = ()> + Send,
    {
        let Self {
            config,
            client_socket,
            client_local_addr,
            peer_socket,
            peer_local_addr,
        } = self;
        let AssembledNode {
            node,
            plan,
            scheduler,
            heartbeats,
        } = bootstrap::assemble(config, client_local_addr, peer_local_addr)
            .await
            .map_err(|source| RunError {
                source: RunFailure::Assemble(source),
            })?;

        let listener = peer_socket
            .listen(LISTEN_BACKLOG)
            .map_err(|source| RunError {
                source: RunFailure::ListenPeer(source),
            })?;
        let peer_server = PeerServer::serve(listener, Arc::clone(&node));
        let (peer_shutdown, mut peer_task) = peer_server.into_parts();
        let mut peer_consumed = false;

        if let Err(start) = node.start(plan).await {
            let peer_task = (!peer_consumed).then_some(peer_task);
            let cleanup = finalize_stop(&node, peer_shutdown, peer_task).await;
            return Err(RunError {
                source: run_failure_with_cleanup(RunFailure::Start(start), cleanup),
            });
        }

        let (ready_sender, mut ready) = oneshot::channel();
        let store_id = node.store_meta().store_id;
        let region_ids: Vec<u64> = node.store_meta().regions().keys().copied().collect();
        let mut tasks: JoinSet<Result<(), NodeRuntimeError>> = JoinSet::new();
        tasks.spawn(store_heartbeat_loop(
            scheduler.clone(),
            Arc::clone(&node),
            store_id,
            heartbeats,
        ));
        tasks.spawn(region_heartbeat_loop(
            scheduler,
            Arc::clone(&node),
            region_ids,
            heartbeats,
            ready_sender,
        ));
        let node_tasks = node.tasks();

        let mut shutdown = pin!(shutdown);
        let mut exit = None;
        while exit.is_none() {
            exit = Some(tokio::select! {
                biased;
                Some(result) = tasks.join_next() => {
                    ExitEvent::Failure(Box::new(heartbeat_exit(result)))
                }
                result = &mut peer_task => {
                    peer_consumed = true;
                    ExitEvent::Failure(Box::new(peer_exit(result)))
                }
                completed = node_tasks.next_completed() => {
                    match completed {
                        Some(Ok(())) => continue,
                        Some(Err(source)) => ExitEvent::Failure(Box::new(RunFailure::TaskCancelled(source))),
                        None => panic!("managed data tasks drained before shutdown"),
                    }
                }
                _ = &mut shutdown => ExitEvent::Shutdown,
                ready_result = &mut ready => match ready_result {
                    Ok(()) => ExitEvent::GateOpen,
                    Err(_) => {
                        if let Some(result) = tasks.join_next().await {
                            ExitEvent::Failure(Box::new(heartbeat_exit(result)))
                        } else {
                            ExitEvent::Failure(Box::new(RunFailure::RegionReady))
                        }
                    }
                },
            });
        }
        match exit.unwrap() {
            ExitEvent::GateOpen => {}
            ExitEvent::Shutdown => {
                stop_heartbeats(&mut tasks).await;
                let peer_task = (!peer_consumed).then_some(peer_task);
                let finalize = finalize_stop(&node, peer_shutdown, peer_task).await;
                return finalize.map_err(|source| RunError { source });
            }
            ExitEvent::Failure(failure) => {
                stop_heartbeats(&mut tasks).await;
                let peer_task = (!peer_consumed).then_some(peer_task);
                let cleanup = finalize_stop(&node, peer_shutdown, peer_task).await;
                return Err(RunError {
                    source: run_failure_with_cleanup(*failure, cleanup),
                });
            }
            ExitEvent::ClientServed(_) => {
                unreachable!("client serving starts only after the gate opens")
            }
        }

        let client_listener = match client_socket.listen(LISTEN_BACKLOG) {
            Ok(listener) => listener,
            Err(source) => {
                stop_heartbeats(&mut tasks).await;
                let peer_task = (!peer_consumed).then_some(peer_task);
                let cleanup = finalize_stop(&node, peer_shutdown, peer_task).await;
                return Err(RunError {
                    source: run_failure_with_cleanup(RunFailure::ListenClient(source), cleanup),
                });
            }
        };
        eprintln!("listening on {client_local_addr}");
        let incoming = TcpIncoming::from(client_listener);
        let signal = async move {
            let _ = shutdown.await;
        };
        let mut serving = Box::pin(
            TonicServer::builder()
                .add_service(KvServer::new(KvStore::new(Arc::clone(&node))))
                .serve_with_incoming_shutdown(incoming, signal),
        );
        let mut exit = None;
        while exit.is_none() {
            exit = Some(tokio::select! {
                biased;
                Some(result) = tasks.join_next() => {
                    ExitEvent::Failure(Box::new(heartbeat_exit(result)))
                }
                result = &mut peer_task => {
                    peer_consumed = true;
                    ExitEvent::Failure(Box::new(peer_exit(result)))
                }
                completed = node_tasks.next_completed() => {
                    match completed {
                        Some(Ok(())) => continue,
                        Some(Err(source)) => ExitEvent::Failure(Box::new(RunFailure::TaskCancelled(source))),
                        None => panic!("managed data tasks drained before shutdown"),
                    }
                }
                served = &mut serving => ExitEvent::ClientServed(served),
            });
        }
        drop(serving);
        stop_heartbeats(&mut tasks).await;
        let peer_task = (!peer_consumed).then_some(peer_task);
        let finalize = finalize_stop(&node, peer_shutdown, peer_task).await;
        match exit.unwrap() {
            ExitEvent::ClientServed(Ok(())) => finalize.map_err(|source| RunError { source }),
            ExitEvent::ClientServed(Err(source)) => Err(RunError {
                source: run_failure_with_cleanup(RunFailure::Client(source), finalize),
            }),
            ExitEvent::Failure(failure) => Err(RunError {
                source: run_failure_with_cleanup(*failure, finalize),
            }),
            ExitEvent::Shutdown | ExitEvent::GateOpen => {
                unreachable!("shutdown and gate arms are absent after the gate opens")
            }
        }
    }
}

async fn finalize_stop(
    node: &NodeStorage,
    peer_shutdown: Option<oneshot::Sender<()>>,
    peer_task: Option<JoinHandle<Result<(), tonic::transport::Error>>>,
) -> Result<(), RunFailure> {
    let stop = node.stop().await;
    if let Some(peer_shutdown) = peer_shutdown {
        let _ = peer_shutdown.send(());
    }
    let peer_exit = match peer_task {
        Some(peer_task) => peer_task.await,
        None => Ok(Ok(())),
    };
    node.finish_stop();
    let peer = match peer_exit {
        Ok(Ok(())) => None,
        Ok(Err(source)) => Some(RunFailure::PeerTransport(source)),
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => Some(RunFailure::PeerCancelled(error)),
    };
    match stop {
        Err(source) => Err(RunFailure::Stop(source)),
        Ok(()) => peer.map_or(Ok(()), Err),
    }
}

fn run_failure_with_cleanup(primary: RunFailure, cleanup: Result<(), RunFailure>) -> RunFailure {
    match cleanup {
        Ok(()) => primary,
        Err(cleanup) => RunFailure::Cleanup {
            primary: Box::new(primary),
            cleanup: Box::new(cleanup),
        },
    }
}

async fn store_heartbeat_loop(
    mut client: crate::scheduler::Client,
    node: Arc<NodeStorage>,
    store_id: u64,
    heartbeats: HeartbeatConfig,
) -> Result<(), NodeRuntimeError> {
    let input = StoreHeartbeatInput {
        store_id,
        capacity_bytes: 0,
        available_bytes: 0,
        replica_count: node.store_meta().regions().len() as u32,
    };
    let mut failures = 0;
    loop {
        node.check_raft_groups().await?;
        let outcome = match timeout(heartbeats.ack_deadline, client.store_heartbeat(&input)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(error.to_string()),
            Err(_elapsed) => Err(String::from("acknowledgement deadline exceeded")),
        };
        match outcome {
            Ok(()) => {
                failures = 0;
                sleep_until(Instant::now() + heartbeats.store_interval).await;
            }
            Err(error) => {
                failures += 1;
                if failures >= heartbeats.max_consecutive_failures {
                    panic!("store heartbeat failed {failures} consecutive times: {error}");
                }
                sleep_until(Instant::now() + heartbeats.retry_backoff).await;
            }
        }
    }
}

fn heartbeat_identity(snapshot: &HeartbeatSnapshot) -> (Option<u64>, u64) {
    (snapshot.leader_id, snapshot.leader_term)
}

fn is_heartbeat_leader(snapshot: &HeartbeatSnapshot) -> bool {
    snapshot.leader_id == Some(snapshot.peer_id)
}

fn listener_gate_open(snapshot: &HeartbeatSnapshot, acknowledged: bool) -> bool {
    if is_heartbeat_leader(snapshot) {
        acknowledged
    } else {
        true
    }
}

enum LeaderGuarded<T> {
    Done(T),
    LostLeadership,
}

async fn guarded_by_leadership<T>(
    node: &NodeStorage,
    region_id: u64,
    operation: impl Future<Output = T>,
) -> LeaderGuarded<T> {
    tokio::pin!(operation);
    loop {
        tokio::select! {
            biased;
            result = &mut operation => return LeaderGuarded::Done(result),
            _ = sleep(HEARTBEAT_CHANGE_TICK) => {
                let snapshot = node.heartbeat_snapshot(region_id);
                if !is_heartbeat_leader(&snapshot) {
                    return LeaderGuarded::LostLeadership;
                }
            }
        }
    }
}

async fn region_heartbeat_loop(
    mut client: crate::scheduler::Client,
    node: Arc<NodeStorage>,
    region_ids: Vec<u64>,
    heartbeats: HeartbeatConfig,
    ready: oneshot::Sender<()>,
) -> Result<(), NodeRuntimeError> {
    let mut streams: Vec<Option<RegionHeartbeatStream>> = region_ids.iter().map(|_| None).collect();
    let mut reported: Vec<Option<(Option<u64>, u64)>> = region_ids.iter().map(|_| None).collect();
    let mut acknowledged: Vec<bool> = region_ids.iter().map(|_| false).collect();
    let mut ready = Some(ready);
    let mut failures = 0;
    loop {
        let mut failure: Option<String> = None;
        for (index, region_id) in region_ids.iter().enumerate() {
            let snapshot = node.heartbeat_snapshot(*region_id);
            if !is_heartbeat_leader(&snapshot) {
                streams[index] = None;
                continue;
            }
            if streams[index].is_none() {
                let established = guarded_by_leadership(&node, *region_id, async {
                    match timeout(heartbeats.ack_deadline, client.region_heartbeat(*region_id))
                        .await
                    {
                        Ok(Ok(stream)) => Ok(stream),
                        Ok(Err(error)) => Err(error.to_string()),
                        Err(_elapsed) => Err(String::from(
                            "heartbeat stream establishment exceeded the acknowledgement deadline",
                        )),
                    }
                })
                .await;
                match established {
                    LeaderGuarded::Done(Ok(stream)) => streams[index] = Some(stream),
                    LeaderGuarded::Done(Err(error)) => {
                        failure = Some(error);
                        continue;
                    }
                    LeaderGuarded::LostLeadership => {
                        streams[index] = None;
                        continue;
                    }
                }
            }
            let snapshot = node.heartbeat_snapshot(*region_id);
            if !is_heartbeat_leader(&snapshot) {
                streams[index] = None;
                continue;
            }
            let identity = heartbeat_identity(&snapshot);
            let input = region_heartbeat_input(&node, snapshot);
            let exchanged = {
                let stream = streams[index]
                    .as_mut()
                    .expect("region heartbeat stream established above");
                guarded_by_leadership(&node, *region_id, async {
                    match timeout(heartbeats.ack_deadline, stream.exchange(&input)).await {
                        Ok(Ok(())) => Ok(()),
                        Ok(Err(error)) => Err(error.to_string()),
                        Err(_elapsed) => Err(String::from(
                            "region heartbeat acknowledgement deadline exceeded",
                        )),
                    }
                })
                .await
            };
            match exchanged {
                LeaderGuarded::Done(Ok(())) => {
                    acknowledged[index] = true;
                    reported[index] = Some(identity);
                }
                LeaderGuarded::Done(Err(error)) => {
                    failure = Some(error);
                    streams[index] = None;
                }
                LeaderGuarded::LostLeadership => {
                    streams[index] = None;
                }
            }
        }
        let gate_open = region_ids.iter().enumerate().all(|(index, region_id)| {
            let snapshot = node.heartbeat_snapshot(*region_id);
            listener_gate_open(&snapshot, acknowledged[index])
        });
        if gate_open && let Some(ready) = ready.take() {
            let _ = ready.send(());
        }
        let failed = failure.is_some();
        match failure {
            None => failures = 0,
            Some(error) => {
                failures += 1;
                if failures >= heartbeats.max_consecutive_failures {
                    panic!("region heartbeat failed {failures} consecutive times: {error}");
                }
            }
        }
        if failed {
            sleep_until(Instant::now() + heartbeats.retry_backoff).await;
        } else {
            wait_for_region_change(&node, &region_ids, &reported, heartbeats.region_interval).await;
        }
    }
}

async fn wait_for_region_change(
    node: &NodeStorage,
    region_ids: &[u64],
    reported: &[Option<(Option<u64>, u64)>],
    interval: Duration,
) {
    let due = Instant::now() + interval;
    loop {
        let now = Instant::now();
        if now >= due {
            return;
        }
        sleep_until((now + HEARTBEAT_CHANGE_TICK).min(due)).await;
        for (index, region_id) in region_ids.iter().enumerate() {
            let snapshot = node.heartbeat_snapshot(*region_id);
            if is_heartbeat_leader(&snapshot)
                && reported[index] != Some(heartbeat_identity(&snapshot))
            {
                return;
            }
        }
    }
}

fn region_heartbeat_input(node: &NodeStorage, snapshot: HeartbeatSnapshot) -> RegionHeartbeatInput {
    let meta = node
        .store_meta()
        .regions()
        .get(&snapshot.region_id)
        .expect("heartbeat region must be described in the shared store meta");
    let (start, end) = meta.interval_bounds();
    let peers: Vec<PeerInput> = snapshot
        .peers
        .iter()
        .map(|peer| PeerInput {
            peer_id: peer.peer_id,
            store_id: peer.store_id,
        })
        .collect();
    RegionHeartbeatInput {
        region_id: snapshot.region_id,
        store_id: snapshot.store_id,
        start_key: start.clone(),
        end_key: end.clone(),
        peer_id: snapshot.peer_id,
        epoch: Epoch {
            version: snapshot.epoch.version,
            conf_ver: snapshot.epoch.conf_ver,
        },
        peers,
        leader_id: snapshot.leader_id,
        leader_store_id: snapshot.leader_store_id,
        leader_term: snapshot.leader_term,
        watermark: snapshot.watermark,
        leader_last_log_index: snapshot.leader_last_log_index,
        progress: snapshot
            .progress
            .into_iter()
            .map(|progress| PeerProgressInput {
                peer_id: progress.peer_id,
                matched_index: progress.matched_index,
            })
            .collect(),
    }
}

async fn stop_heartbeats(tasks: &mut JoinSet<Result<(), NodeRuntimeError>>) {
    tasks.shutdown().await;
}

/// 只执行 `TcpSocket::bind`，不调用 listen，先于任何 Scheduler 副作用。
fn bind_client_socket(address: CanonicalAddress) -> std::io::Result<TcpSocket> {
    let socket = TcpSocket::new_v4()?;
    socket.bind(SocketAddr::from(address.socket_addr()))?;
    Ok(socket)
}

fn bind_peer_socket(address: CanonicalAddress) -> std::io::Result<TcpSocket> {
    let socket = TcpSocket::new_v4()?;
    socket.bind(SocketAddr::from(address.socket_addr()))?;
    Ok(socket)
}

fn network_violation(
    network: &NetworkConfig,
    scheduler_endpoint: &str,
) -> Option<(&'static str, String)> {
    if let Err(error) = CanonicalAddress::parse(scheduler_endpoint) {
        return Some(("scheduler_endpoint", error.to_string()));
    }
    if let Err(error) = CanonicalAddress::parse(&network.client_address) {
        return Some(("client_address", error.to_string()));
    }
    if let Err(error) = CanonicalAddress::parse(&network.peer_address) {
        return Some(("peer_address", error.to_string()));
    }
    None
}

pub(crate) fn advertised_client_address(
    address: CanonicalAddress,
    local_addr: SocketAddr,
) -> CanonicalAddress {
    if address.port() != 0 {
        return address;
    }
    address.with_port(local_addr.port())
}

pub(crate) fn advertised_peer_address(
    address: CanonicalAddress,
    local_addr: SocketAddr,
) -> CanonicalAddress {
    if address.port() != 0 {
        return address;
    }
    address.with_port(local_addr.port())
}

fn heartbeat_exit(result: Result<Result<(), NodeRuntimeError>, JoinError>) -> RunFailure {
    match result {
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => panic!("heartbeat task ended unexpectedly: {error}"),
        Ok(Ok(())) => panic!("heartbeat task returned instead of running until cancelled"),
        Ok(Err(source)) => RunFailure::GroupFatal(source),
    }
}

fn peer_exit(result: Result<Result<(), tonic::transport::Error>, JoinError>) -> RunFailure {
    match result {
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => RunFailure::PeerCancelled(error),
        Ok(Ok(())) => panic!("peer server exited before shutdown"),
        Ok(Err(source)) => RunFailure::PeerTransport(source),
    }
}

#[cfg(test)]
#[path = "../tests/unit/server.rs"]
mod tests;

#[cfg(test)]
#[path = "../tests/unit/server/cluster.rs"]
pub(crate) mod test_support;
