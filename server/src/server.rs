mod io;
mod raft;

use std::any::Any;
use std::future::Future;
use std::net::{SocketAddr, SocketAddrV4};
use std::pin::pin;
use std::sync::Arc;

use kubemeta_proto::kubemeta::kv_server::KvServer;
pub(crate) use raft::PeerServer;
use tokio::net::TcpSocket;
use tokio::sync::{oneshot, watch};
use tokio::task::{JoinError, JoinHandle, JoinSet};
use tonic::transport::Server as TonicServer;
use tonic::transport::server::TcpIncoming;

use crate::bootstrap;
use crate::config::Config;
use crate::node::{NodeRuntimeError, NodeStorage};
use crate::scheduler::ClientRunError;
use crate::service::KvStore;
pub(crate) const LISTEN_BACKLOG: u32 = 1024;

#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct BindError {
    source: BindErrorSource,
}

#[derive(Debug, thiserror::Error)]
enum BindErrorSource {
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
    #[error("bootstrap node: {0}")]
    Bootstrap(#[source] anyhow::Error),
    #[error("listen peer endpoint")]
    ListenPeer(#[source] std::io::Error),
    #[error("listen client endpoint")]
    ListenClient(#[source] std::io::Error),
    #[error(transparent)]
    Start(crate::raft::RaftStartError),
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

fn spawn_client(
    listener: tokio::net::TcpListener,
    node: Arc<NodeStorage>,
    mut stop: watch::Receiver<bool>,
) -> JoinHandle<Result<(), tonic::transport::Error>> {
    tokio::spawn(async move {
        TonicServer::builder()
            .add_service(KvServer::new(KvStore::new(node)))
            .serve_with_incoming_shutdown(TcpIncoming::from(listener), async move {
                while !*stop.borrow_and_update() && stop.changed().await.is_ok() {}
            })
            .await
    })
}

#[derive(Debug)]
pub struct Server {
    config: Config,
    client_socket: TcpSocket,
    client_local_addr: SocketAddrV4,
    peer_socket: TcpSocket,
    peer_local_addr: SocketAddrV4,
}

impl Server {
    // pub fn new(config: Config) -> Self {}
    // pub async fn start() -> Result<(), BindError> {}

    pub fn bind(config: Config) -> Result<Server, BindError> {
        let client_address = config.network.client_address;
        let peer_address = config.network.peer_address;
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
        } = self;

        let mut shutdown = pin!(shutdown);

        let (stop, stop_rx) = watch::channel(false);
        let assembled =
            bootstrap::bootstrap(config, client_local_addr, peer_local_addr, stop_rx.clone())
                .await
                .map_err(|source| RunError {
                    source: Box::new(RunFailure::Bootstrap(source)),
                })?;
        let node = assembled.node;

        let mut workers: JoinSet<(&'static str, Result<(), RunFailure>)> = JoinSet::new();
        let observer = Arc::clone(&node);
        let observer_stop = stop_rx.clone();
        workers.spawn(async move {
            (
                "Node observer",
                observer
                    .observe(observer_stop)
                    .await
                    .map_err(RunFailure::Node),
            )
        });
        let bootstrap::SchedulerWorkers {
            tso,
            address,
            store,
            region,
            producer,
        } = assembled.workers;
        workers.spawn(async move { ("tso", tso.run().await.map_err(RunFailure::ClientRun)) });
        workers.spawn(async move {
            (
                "peer address",
                address.run().await.map_err(RunFailure::ClientRun),
            )
        });
        workers.spawn(async move {
            (
                "store heartbeat",
                store.run().await.map_err(RunFailure::ClientRun),
            )
        });
        workers.spawn(async move {
            (
                "region heartbeat",
                region.run().await.map_err(RunFailure::ClientRun),
            )
        });
        workers.spawn(async move {
            (
                "region heartbeat producer",
                producer.run().await.map_err(RunFailure::ClientRun),
            )
        });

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
        let start = node.start();
        tokio::pin!(start);
        let mut peer_consumed = false;
        let (started, mut gate_event) = tokio::select! {
            biased;
            joined = workers.join_next() => {
                let event = background_exit(joined);
                stop.send_replace(true);
                ((&mut start).await, Some(event))
            }
            result = &mut peer_task => {
                peer_consumed = true;
                let event = peer_exit(result);
                stop.send_replace(true);
                ((&mut start).await, Some(event))
            }
            result = &mut start => (result, None),
        };
        if let Err(source) = started {
            let failure = RunFailure::Start(source);
            if matches!(gate_event, None | Some(ExitEvent::Shutdown)) {
                gate_event = Some(ExitEvent::Failure(Box::new(failure)));
            } else {
                tracing::error!(event = "worker.failed", phase = "node_start", error = ?failure);
            }
        }
        if let Some(event) = gate_event.take() {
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
        tracing::info!(event = "process.ready", phase = "client_listen", cluster_id = store.cluster_id, store_id = store.store_id, address = %client_local_addr, peer_address = %peer_local_addr);
        let mut client_task = spawn_client(client_listener, Arc::clone(&node), stop_rx.clone());
        let mut client_consumed = false;
        let event = tokio::select! {
            biased;
            _ = &mut shutdown => ExitEvent::Shutdown,
            joined = workers.join_next() => background_exit(joined),
            result = &mut peer_task => {
                peer_consumed = true;
                peer_exit(result)
            }
            joined = &mut client_task => {
                client_consumed = true;
                client_exit(joined)
            }
        };
        node.begin_stop();
        stop.send_replace(true);
        let cleanup = finalize_stop(
            &node,
            &stop,
            &mut workers,
            (!client_consumed).then_some(client_task),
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
    panic: Option<Box<dyn Any + Send>>,
}

async fn finalize_stop(
    node: &NodeStorage,
    stop: &watch::Sender<bool>,
    workers: &mut JoinSet<(&'static str, Result<(), RunFailure>)>,
    client_task: Option<JoinHandle<Result<(), tonic::transport::Error>>>,
    peer_shutdown: Option<oneshot::Sender<()>>,
    peer_task: Option<JoinHandle<Result<(), tonic::transport::Error>>>,
    reason: &'static str,
) -> StopOutcome {
    let store = node.store_meta();
    tracing::info!(
        event = "shutdown.started",
        phase = "server",
        cluster_id = store.cluster_id,
        store_id = store.store_id,
        reason
    );
    node.begin_stop();
    stop.send_replace(true);
    let mut panic = None;
    drain_workers(workers, &mut panic).await;
    if let Err(source) = node.stop().await {
        tracing::error!(event = "worker.failed", phase = "node_stop", error = ?source);
    }
    if let Some(client_task) = client_task {
        match client_task.await {
            Ok(Ok(())) => {}
            Ok(Err(source)) => {
                tracing::error!(event = "shutdown.transport_error", phase = "client", error = ?source);
            }
            Err(source) if source.is_panic() => {
                if panic.is_none() {
                    panic = Some(source.into_panic());
                }
            }
            Err(source) => {
                tracing::error!(event = "worker.failed", phase = "client_join", error = ?source);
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
                tracing::error!(event = "worker.failed", phase = "peer_join", error = ?source);
            }
        }
    }
    node.finish_stop();
    tracing::info!(
        event = "shutdown.completed",
        phase = "server",
        cluster_id = store.cluster_id,
        store_id = store.store_id
    );
    StopOutcome { panic }
}

fn finish_run(primary: Option<RunFailure>, outcome: StopOutcome) -> Result<(), RunError> {
    if let Some(panic) = outcome.panic {
        std::panic::resume_unwind(panic);
    }
    primary.map_or(Ok(()), |source| {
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

fn client_exit(result: Result<Result<(), tonic::transport::Error>, JoinError>) -> ExitEvent {
    match result {
        Ok(Ok(())) => ExitEvent::Failure(Box::new(RunFailure::ClientEnded)),
        Ok(Err(source)) => ExitEvent::Failure(Box::new(RunFailure::Client(source))),
        Err(source) if source.is_panic() => ExitEvent::Panic(source.into_panic()),
        Err(source) => ExitEvent::Failure(Box::new(RunFailure::ClientJoin(source))),
    }
}

async fn drain_workers(
    workers: &mut JoinSet<(&'static str, Result<(), RunFailure>)>,
    panic: &mut Option<Box<dyn Any + Send>>,
) {
    while let Some(joined) = workers.join_next().await {
        match joined {
            Ok((_, Ok(()))) => {}
            Ok((worker, Err(source))) => {
                tracing::error!(event = "worker.failed", phase = "shutdown", worker, error = ?source);
            }
            Err(source) if source.is_panic() => {
                if panic.is_none() {
                    *panic = Some(source.into_panic());
                }
            }
            Err(source) => {
                tracing::error!(event = "worker.failed", phase = "shutdown", error = ?source);
            }
        }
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
