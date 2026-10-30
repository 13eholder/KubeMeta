mod io;
mod raft;

use std::any::Any;
use std::future::Future;
use std::net::{SocketAddr, SocketAddrV4};
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::Poll;

use io::{CloseConnections, ConnectionIo, ConnectionSet};
use kubemeta_proto::kubemeta::kv_server::KvServer;
pub(crate) use raft::PeerServer;
use tokio::net::TcpSocket;
use tokio::sync::{oneshot, watch};
use tokio::task::{JoinError, JoinHandle, JoinSet};
use tonic::codegen::tokio_stream::StreamExt;
use tonic::transport::Server as TonicServer;
use tonic::transport::server::TcpIncoming;

use crate::bootstrap::{self, AssembledNode, BootstrapError, IdentityError, StoreIdentity};
use crate::command::{HeartbeatState, ObservationIdentity};
use crate::config::Config;
use crate::node::{NodeRuntimeError, NodeStartError, NodeStorage};
use crate::scheduler::{ClientRunError, ControlPlaneReadiness};
use crate::service::KvStore;
use crate::tasks::{TaskSetError, drain_workers};
pub(crate) const LISTEN_BACKLOG: u32 = 1024;

#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct BindError {
    source: BindErrorSource,
}

#[derive(Debug, thiserror::Error)]
enum BindErrorSource {
    #[error("prepare store identity for bind")]
    Identity(#[source] IdentityError),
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

#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct RunError {
    source: Box<RunFailure>,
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
    #[error("serve client endpoint")]
    Client(#[source] tonic::transport::Error),
    #[error("client server task join failed")]
    ClientJoin(#[source] JoinError),
    #[error("client server ended before shutdown")]
    ClientEnded,
    #[error("peer server exited with a transport error")]
    PeerTransport(#[source] tonic::transport::Error),
    #[error("peer server exited before shutdown")]
    PeerEnded,
    #[error("peer server task ended unexpectedly")]
    PeerCancelled(#[source] JoinError),
    #[error("node runtime failed")]
    Node(#[source] NodeRuntimeError),
    #[error("control-plane client driver failed")]
    ClientRun(#[source] ClientRunError),
    #[error("background {worker} task ended before shutdown")]
    WorkerEnded { worker: &'static str },
    #[error("background worker task join failed")]
    WorkerJoin(#[source] JoinError),
    #[error(transparent)]
    TaskCancelled(TaskSetError),
}

enum ExitEvent {
    Failure(Box<RunFailure>),
    Shutdown,
    Panic(Box<dyn Any + Send>),
}

impl ExitEvent {
    fn reason(&self) -> &'static str {
        match self {
            Self::Failure(_) => "runtime_failure",
            Self::Shutdown => "requested",
            Self::Panic(_) => "panic",
        }
    }
}

type WorkerJoin = Option<Result<(&'static str, Result<(), RunFailure>), JoinError>>;

struct ClientServer {
    connections: Arc<Mutex<ConnectionSet>>,
    task: Option<JoinHandle<Result<(), RunFailure>>>,
}

impl ClientServer {
    fn start(
        listener: tokio::net::TcpListener,
        node: Arc<NodeStorage>,
        stop: watch::Receiver<bool>,
    ) -> Self {
        let connections = Arc::new(Mutex::new(ConnectionSet::default()));
        let incoming_connections = Arc::clone(&connections);
        let incoming = TcpIncoming::from(listener).map(move |result| {
            result.map(|stream| ConnectionIo::new(stream, Arc::clone(&incoming_connections)))
        });
        let connection_closer = CloseConnections::new(Arc::clone(&connections));
        let connection_closer_on_shutdown = CloseConnections::new(Arc::clone(&connections));
        let mut signal_stop = stop.clone();
        let mut result_stop = stop;
        let signal = async move {
            loop {
                if *signal_stop.borrow_and_update() || signal_stop.changed().await.is_err() {
                    break;
                }
            }
            drop(connection_closer_on_shutdown);
        };
        let task = tokio::spawn(async move {
            let result = TonicServer::builder()
                .add_service(KvServer::new(KvStore::new(node)))
                .serve_with_incoming_shutdown(incoming, signal)
                .await;
            drop(connection_closer);
            match result {
                Ok(()) if *result_stop.borrow_and_update() => Ok(()),
                Ok(()) => Err(RunFailure::ClientEnded),
                Err(source) => Err(RunFailure::Client(source)),
            }
        });
        Self {
            connections,
            task: Some(task),
        }
    }

    fn close_connections(&self) {
        drop(CloseConnections::new(Arc::clone(&self.connections)));
    }
}

#[derive(Debug)]
pub struct Server {
    config: Config,
    client_socket: TcpSocket,
    client_local_addr: SocketAddrV4,
    peer_socket: TcpSocket,
    peer_local_addr: SocketAddrV4,
    identity: Option<StoreIdentity>,
}

impl Server {
    pub fn bind(config: Config) -> Result<Server, BindError> {
        let prepared = bootstrap::prepare_bind(&config).map_err(|source| BindError {
            source: BindErrorSource::Identity(source),
        })?;
        let bootstrap::PreparedBind {
            client_address,
            peer_address,
            identity,
        } = prepared;
        let client_socket = bind_socket(client_address).map_err(|source| BindError {
            source: BindErrorSource::Client {
                address: SocketAddr::V4(client_address),
                source,
            },
        })?;
        let client_local_addr = match client_socket.local_addr().map_err(|source| BindError {
            source: BindErrorSource::Client {
                address: SocketAddr::V4(client_address),
                source,
            },
        })? {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!("IPv4 socket returned an IPv6 address"),
        };
        let peer_socket = bind_socket(peer_address).map_err(|source| BindError {
            source: BindErrorSource::Peer {
                address: SocketAddr::V4(peer_address),
                source,
            },
        })?;
        let peer_local_addr = match peer_socket.local_addr().map_err(|source| BindError {
            source: BindErrorSource::Peer {
                address: SocketAddr::V4(peer_address),
                source,
            },
        })? {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!("IPv4 socket returned an IPv6 address"),
        };
        Ok(Server {
            config,
            client_socket,
            client_local_addr,
            peer_socket,
            peer_local_addr,
            identity,
        })
    }

    pub fn client_addr(&self) -> SocketAddr {
        self.client_local_addr.into()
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
            identity,
        } = self;
        let mut shutdown = pin!(shutdown);
        if poll_shutdown_once(&mut shutdown).await {
            return Ok(());
        }

        let (stop, stop_rx) = watch::channel(false);
        let assembly = bootstrap::assemble(
            config,
            client_local_addr,
            peer_local_addr,
            identity,
            stop_rx.clone(),
        );
        tokio::pin!(assembly);
        let (assembled, canceled_during_assembly) = tokio::select! {
            biased;
            _ = &mut shutdown => {
                stop.send_replace(true);
                ((&mut assembly).await, true)
            }
            result = &mut assembly => (result, false),
        };
        let assembled = match assembled {
            Ok(assembled) => assembled,
            Err(BootstrapError::Canceled) if canceled_during_assembly => return Ok(()),
            Err(source) => {
                return Err(RunError {
                    source: Box::new(RunFailure::Assemble(source)),
                });
            }
        };
        let AssembledNode {
            node,
            plan,
            client,
            mut heartbeat_rx,
            revision_tx,
            revision_rx,
            heartbeats,
            observation_interval,
        } = assembled;

        let mut workers: JoinSet<(&'static str, Result<(), RunFailure>)> = JoinSet::new();
        if canceled_during_assembly || *stop_rx.borrow() {
            return finish_run(
                None,
                finalize_stop(
                    &node,
                    &stop,
                    &mut workers,
                    None,
                    None,
                    None,
                    "startup_cancelled",
                )
                .await,
            );
        }
        if poll_shutdown_once(&mut shutdown).await {
            stop.send_replace(true);
            return finish_run(
                None,
                finalize_stop(&node, &stop, &mut workers, None, None, None, "requested").await,
            );
        }

        let listener = match peer_socket.listen(LISTEN_BACKLOG) {
            Ok(listener) => listener,
            Err(source) => {
                return finish_run(
                    Some(RunFailure::ListenPeer(source)),
                    finalize_stop(
                        &node,
                        &stop,
                        &mut workers,
                        None,
                        None,
                        None,
                        "peer_listen_failed",
                    )
                    .await,
                );
            }
        };
        let peer_server = PeerServer::serve(listener, Arc::clone(&node));
        let (peer_shutdown, mut peer_task) = peer_server.into_parts();
        let start = node.start(plan, revision_tx, stop_rx.clone());
        tokio::pin!(start);
        let (started, canceled_during_start) = tokio::select! {
            biased;
            _ = &mut shutdown => {
                stop.send_replace(true);
                ((&mut start).await, true)
            }
            result = &mut start => (result, false),
        };
        match started {
            Err(NodeStartError::Canceled) if canceled_during_start || *stop_rx.borrow() => {
                return finish_run(
                    None,
                    finalize_stop(
                        &node,
                        &stop,
                        &mut workers,
                        None,
                        peer_shutdown,
                        Some(peer_task),
                        "startup_cancelled",
                    )
                    .await,
                );
            }
            Err(source) => {
                return finish_run(
                    Some(RunFailure::Start(source)),
                    finalize_stop(
                        &node,
                        &stop,
                        &mut workers,
                        None,
                        peer_shutdown,
                        Some(peer_task),
                        "region_start_failed",
                    )
                    .await,
                );
            }
            Ok(()) if canceled_during_start || *stop_rx.borrow() => {
                return finish_run(
                    None,
                    finalize_stop(
                        &node,
                        &stop,
                        &mut workers,
                        None,
                        peer_shutdown,
                        Some(peer_task),
                        "startup_cancelled",
                    )
                    .await,
                );
            }
            Ok(()) => {}
        }
        if poll_shutdown_once(&mut shutdown).await {
            stop.send_replace(true);
            return finish_run(
                None,
                finalize_stop(
                    &node,
                    &stop,
                    &mut workers,
                    None,
                    peer_shutdown,
                    Some(peer_task),
                    "requested",
                )
                .await,
            );
        }

        let (ready_tx, mut ready_rx) = watch::channel(ControlPlaneReadiness::Pending);
        let observer = Arc::clone(&node);
        let observer_stop = stop_rx.clone();
        workers.spawn(async move {
            (
                "Node observer",
                observer
                    .observe(observation_interval, observer_stop)
                    .await
                    .map_err(RunFailure::Node),
            )
        });
        let client_heartbeat_rx = heartbeat_rx.clone();
        let client_stop = stop_rx.clone();
        workers.spawn(async move {
            (
                "control-plane client",
                client
                    .run(
                        client_heartbeat_rx,
                        revision_rx,
                        ready_tx,
                        heartbeats,
                        client_stop,
                    )
                    .await
                    .map_err(RunFailure::ClientRun),
            )
        });
        let node_tasks = node.tasks();
        let mut peer_consumed = false;
        let mut gate_event = None;
        loop {
            if poll_shutdown_once(&mut shutdown).await {
                gate_event = Some(ExitEvent::Shutdown);
                break;
            }
            let readiness = ready_rx.borrow_and_update().clone();
            let observations = heartbeat_rx.borrow_and_update().clone();
            if readiness_matches(&readiness, &observations) {
                break;
            }
            tokio::select! {
                biased;
                _ = &mut shutdown => {
                    gate_event = Some(ExitEvent::Shutdown);
                    break;
                }
                joined = workers.join_next() => {
                    gate_event = Some(background_exit(joined));
                    break;
                }
                result = &mut peer_task => {
                    peer_consumed = true;
                    gate_event = Some(peer_exit(result));
                    break;
                }
                completed = node_tasks.next_completed() => match completed {
                    Some(Ok(())) => continue,
                    Some(Err(source)) => {
                        gate_event = Some(ExitEvent::Failure(Box::new(RunFailure::TaskCancelled(source))));
                        break;
                    }
                    None => panic!("managed data tasks drained before shutdown"),
                },
                changed = ready_rx.changed() => {
                    if changed.is_err() {
                        gate_event = Some(background_exit(workers.join_next().await));
                        break;
                    }
                }
            }
        }
        if let Some(event) = gate_event {
            node.begin_stop();
            stop.send_replace(true);
            let cleanup = finalize_stop(
                &node,
                &stop,
                &mut workers,
                None,
                peer_shutdown,
                (!peer_consumed).then_some(peer_task),
                event.reason(),
            )
            .await;
            return match event {
                ExitEvent::Shutdown => finish_run(None, cleanup),
                ExitEvent::Failure(primary) => finish_run(Some(*primary), cleanup),
                ExitEvent::Panic(payload) => {
                    let _ = cleanup;
                    std::panic::resume_unwind(payload)
                }
            };
        }

        let client_listener = match client_socket.listen(LISTEN_BACKLOG) {
            Ok(listener) => listener,
            Err(source) => {
                node.begin_stop();
                stop.send_replace(true);
                let cleanup = finalize_stop(
                    &node,
                    &stop,
                    &mut workers,
                    None,
                    peer_shutdown,
                    Some(peer_task),
                    "client_listen_failed",
                )
                .await;
                return finish_run(Some(RunFailure::ListenClient(source)), cleanup);
            }
        };
        let store = node.store_meta();
        tracing::info!(event = "process.ready", phase = "client_gate", cluster_id = store.cluster_id, store_id = store.store_id, address = %client_local_addr, peer_address = %peer_local_addr);
        let mut client_server =
            ClientServer::start(client_listener, Arc::clone(&node), stop_rx.clone());
        let mut client_task = client_server
            .task
            .take()
            .expect("client server task remains owned until shutdown");
        let mut client_consumed = false;
        let event = loop {
            if poll_shutdown_once(&mut shutdown).await {
                break ExitEvent::Shutdown;
            }
            tokio::select! {
                biased;
                _ = &mut shutdown => break ExitEvent::Shutdown,
                joined = workers.join_next() => break background_exit(joined),
                result = &mut peer_task => {
                    peer_consumed = true;
                    break peer_exit(result);
                }
                completed = node_tasks.next_completed() => match completed {
                    Some(Ok(())) => continue,
                    Some(Err(source)) => {
                        break ExitEvent::Failure(Box::new(RunFailure::TaskCancelled(source)));
                    }
                    None => panic!("managed data tasks drained before shutdown"),
                },
                joined = &mut client_task => {
                    client_consumed = true;
                    break client_exit(joined);
                }
            }
        };
        if !client_consumed {
            client_server.task = Some(client_task);
        }
        node.begin_stop();
        stop.send_replace(true);
        let cleanup = finalize_stop(
            &node,
            &stop,
            &mut workers,
            Some(client_server),
            peer_shutdown,
            (!peer_consumed).then_some(peer_task),
            event.reason(),
        )
        .await;
        match event {
            ExitEvent::Shutdown => finish_run(None, cleanup),
            ExitEvent::Failure(primary) => finish_run(Some(*primary), cleanup),
            ExitEvent::Panic(payload) => {
                let _ = cleanup;
                std::panic::resume_unwind(payload)
            }
        }
    }
}

struct StopOutcome {
    runtime_failure: Option<RunFailure>,
    panic: Option<Box<dyn Any + Send>>,
}

async fn finalize_stop(
    node: &NodeStorage,
    stop: &watch::Sender<bool>,
    workers: &mut JoinSet<(&'static str, Result<(), RunFailure>)>,
    client_server: Option<ClientServer>,
    peer_shutdown: Option<oneshot::Sender<()>>,
    peer_task: Option<JoinHandle<Result<(), tonic::transport::Error>>>,
    reason: &'static str,
) -> StopOutcome {
    let store = node.store_meta();
    tracing::info!(event = "shutdown.started", phase = "server", cluster_id = store.cluster_id, store_id = store.store_id, reason);
    node.begin_stop();
    stop.send_replace(true);
    let mut panic = None;
    if let Some(client_server) = &client_server {
        client_server.close_connections();
    }
    let mut runtime_failure = drain_workers(workers, RunFailure::WorkerJoin, &mut panic).await;
    if let Err(source) = node.stop().await {
        if runtime_failure.is_some() {
            tracing::error!(event = "worker.failed", phase = "node_stop", error = ?source);
        } else {
            runtime_failure = Some(RunFailure::Node(source));
        }
    }
    if let Some(mut client_server) = client_server
        && let Some(client_task) = client_server.task.take()
    {
        let failure = match client_task.await {
            Ok(Ok(())) => None,
            Ok(Err(RunFailure::Client(source))) => {
                tracing::error!(event = "shutdown.transport_error", phase = "client", error = ?source);
                None
            }
            Ok(Err(source)) => Some(source),
            Err(source) if source.is_panic() => {
                if panic.is_none() {
                    panic = Some(source.into_panic());
                }
                None
            }
            Err(source) => Some(RunFailure::ClientJoin(source)),
        };
        if let Some(error) = failure {
            if runtime_failure.is_some() {
                tracing::error!(event = "worker.failed", phase = "client_join", error = ?error);
            } else {
                runtime_failure = Some(error);
            }
        }
    }
    if let Some(peer_shutdown) = peer_shutdown {
        let _ = peer_shutdown.send(());
    }
    if let Some(peer_task) = peer_task {
        match peer_task.await {
            Ok(Ok(())) => {}
            Ok(Err(source)) => {
                tracing::error!(event = "shutdown.transport_error", phase = "peer", error = ?source);
            }
            Err(source) if source.is_panic() => {
                if panic.is_none() {
                    panic = Some(source.into_panic());
                }
            }
            Err(source) => {
                if runtime_failure.is_some() {
                    tracing::error!(event = "worker.failed", phase = "peer_join", error = ?source);
                } else {
                    runtime_failure = Some(RunFailure::PeerCancelled(source));
                }
            }
        }
    }
    node.finish_stop();
    tracing::info!(event = "shutdown.completed", phase = "server", cluster_id = store.cluster_id, store_id = store.store_id);
    StopOutcome {
        runtime_failure,
        panic,
    }
}

fn finish_run(primary: Option<RunFailure>, outcome: StopOutcome) -> Result<(), RunError> {
    if let Some(panic) = outcome.panic {
        std::panic::resume_unwind(panic);
    }
    let failure = match (primary, outcome.runtime_failure) {
        (Some(primary), Some(secondary)) => {
            tracing::error!(event = "worker.failed", phase = "shutdown", error = ?secondary);
            Some(primary)
        }
        (Some(primary), None) | (None, Some(primary)) => Some(primary),
        (None, None) => None,
    };
    failure.map_or(Ok(()), |source| {
        Err(RunError {
            source: Box::new(source),
        })
    })
}

fn background_exit(joined: WorkerJoin) -> ExitEvent {
    match joined {
        Some(Ok((worker, Ok(())))) => {
            ExitEvent::Failure(Box::new(RunFailure::WorkerEnded { worker }))
        }
        Some(Ok((_, Err(source)))) => ExitEvent::Failure(Box::new(source)),
        Some(Err(source)) if source.is_panic() => ExitEvent::Panic(source.into_panic()),
        Some(Err(source)) => ExitEvent::Failure(Box::new(RunFailure::WorkerJoin(source))),
        None => ExitEvent::Failure(Box::new(RunFailure::WorkerEnded { worker: "all" })),
    }
}

fn client_exit(result: Result<Result<(), RunFailure>, JoinError>) -> ExitEvent {
    match result {
        Ok(Ok(())) => ExitEvent::Failure(Box::new(RunFailure::ClientEnded)),
        Ok(Err(source)) => ExitEvent::Failure(Box::new(source)),
        Err(source) if source.is_panic() => ExitEvent::Panic(source.into_panic()),
        Err(source) => ExitEvent::Failure(Box::new(RunFailure::ClientJoin(source))),
    }
}

fn peer_exit(result: Result<Result<(), tonic::transport::Error>, JoinError>) -> ExitEvent {
    match result {
        Ok(Ok(())) => ExitEvent::Failure(Box::new(RunFailure::PeerEnded)),
        Ok(Err(source)) => ExitEvent::Failure(Box::new(RunFailure::PeerTransport(source))),
        Err(source) if source.is_panic() => ExitEvent::Panic(source.into_panic()),
        Err(source) => ExitEvent::Failure(Box::new(RunFailure::PeerCancelled(source))),
    }
}

async fn poll_shutdown_once<F: Future<Output = ()>>(shutdown: &mut std::pin::Pin<&mut F>) -> bool {
    std::future::poll_fn(|cx| Poll::Ready(shutdown.as_mut().poll(cx).is_ready())).await
}

fn readiness_matches(readiness: &ControlPlaneReadiness, state: &HeartbeatState) -> bool {
    let (ControlPlaneReadiness::Ready { observations }, HeartbeatState::Active { regions, .. }) =
        (readiness, state)
    else {
        return false;
    };
    observations.len() == regions.len()
        && regions
            .iter()
            .zip(observations)
            .all(|((&region_id, observation), identity)| {
                let expected = ObservationIdentity {
                    region_id,
                    local_peer_id: observation.heartbeat.peer_id,
                    generation: observation.generation,
                };
                *identity == expected
            })
}

/// 只执行 `TcpSocket::bind`，不调用 listen，先于任何 Scheduler 副作用。
fn bind_socket(address: SocketAddrV4) -> std::io::Result<TcpSocket> {
    let socket = TcpSocket::new_v4()?;
    socket.set_reuseaddr(true)?;
    socket.bind(SocketAddr::V4(address))?;
    Ok(socket)
}

#[cfg(test)]
#[path = "../tests/unit/server.rs"]
mod tests;

#[cfg(test)]
#[path = "../tests/unit/server/cluster.rs"]
pub(crate) mod test_support;
