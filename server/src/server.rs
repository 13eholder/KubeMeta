use std::future::Future;
use std::net::{SocketAddr, SocketAddrV4};
use std::pin::pin;
use std::sync::Arc;

use kubemeta_proto::kubemeta::kv_server::KvServer;
use kubemeta_proto::kubemeta::raft_server::RaftServer;
use tokio::net::{TcpListener, TcpSocket};
use tokio::sync::{oneshot, watch};
use tokio::task::{JoinError, JoinHandle};
use tonic::transport::Server as TonicServer;
use tonic::transport::server::TcpIncoming;

use crate::config::Config;
use crate::node::{NodeOpenError, NodeRuntimeError, NodeStorage, OpenedNode};
use crate::raft::RaftStartError;
use crate::service::{KvStore, RaftService};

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
    #[error("open node")]
    Open(#[source] NodeOpenError),
    #[error("listen peer endpoint")]
    ListenPeer(#[source] std::io::Error),
    #[error("listen client endpoint")]
    ListenClient(#[source] std::io::Error),
    #[error("start raft node")]
    Start(#[from] RaftStartError),
    #[error(transparent)]
    Node(#[from] NodeRuntimeError),
    #[error("peer transport exited")]
    PeerTransport(#[source] tonic::transport::Error),
    #[error("client transport exited")]
    ClientTransport(#[source] tonic::transport::Error),
    #[error("{0} server exited before shutdown")]
    UnexpectedExit(&'static str),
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

        let opened = OpenedNode::open(config, client_local_addr, peer_local_addr)
            .await
            .map_err(|source| RunError {
                source: Box::new(RunFailure::Open(source)),
            })?;
        let node_handle = opened.handle();

        let peer_listener = match peer_socket.listen(LISTEN_BACKLOG) {
            Ok(listener) => listener,
            Err(source) => {
                let _ = opened.abort().await;
                return Err(RunError {
                    source: Box::new(RunFailure::ListenPeer(source)),
                });
            }
        };
        let (peer_shutdown, mut peer_task) = spawn_peer(peer_listener, Arc::clone(&node_handle));

        let start = opened.start(stop_rx.clone());
        let running = tokio::select! {
            biased;
            result = &mut peer_task => {
                let err = peer_exit(result);
                stop.send_replace(true);
                let _ = node_handle.stop().await;
                return Err(RunError { source: Box::new(err) });
            }
            result = start => match result {
                Ok(running) => running,
                Err(source) => {
                    let _ = peer_shutdown.send(());
                    let _ = peer_task.await;
                    return Err(RunError {
                        source: Box::new(RunFailure::Start(source)),
                    });
                }
            }
        };

        let client_listener = match client_socket.listen(LISTEN_BACKLOG) {
            Ok(listener) => listener,
            Err(source) => {
                stop.send_replace(true);
                let _ = peer_shutdown.send(());
                let _ = running.shutdown().await;
                let _ = peer_task.await;
                return Err(RunError {
                    source: Box::new(RunFailure::ListenClient(source)),
                });
            }
        };

        let handle = running.handle();
        let store = handle.store_meta();
        tracing::info!(
            event = "process.ready",
            phase = "client_listen",
            cluster_id = store.cluster_id,
            store_id = store.store_id,
            address = %client_local_addr,
            peer_address = %peer_local_addr
        );
        let mut client_task = spawn_client(client_listener, Arc::clone(&handle), stop_rx);

        let mut running = running;
        let mut client_consumed = false;
        let mut peer_consumed = false;

        let primary = tokio::select! {
            biased;
            _ = &mut shutdown => None,
            result = running.wait_background() => result.err().map(RunFailure::Node),
            result = &mut peer_task => {
                peer_consumed = true;
                Some(peer_exit(result))
            }
            result = &mut client_task => {
                client_consumed = true;
                Some(client_exit(result))
            }
        };

        running.begin_stop();
        stop.send_replace(true);

        if !client_consumed
            && let Err(err) = client_task.await
            && err.is_panic()
        {
            std::panic::resume_unwind(err.into_panic());
        }
        let _ = peer_shutdown.send(());
        let shutdown_result = running.shutdown().await;
        if !peer_consumed
            && let Err(err) = peer_task.await
            && err.is_panic()
        {
            std::panic::resume_unwind(err.into_panic());
        }

        if let Some(failure) = primary {
            return Err(RunError {
                source: Box::new(failure),
            });
        }
        shutdown_result.map_err(|source| RunError {
            source: Box::new(RunFailure::Node(source)),
        })
    }
}

fn spawn_client(
    listener: TcpListener,
    node: Arc<NodeStorage>,
    mut stop: watch::Receiver<bool>,
) -> JoinHandle<Result<(), tonic::transport::Error>> {
    let service = KvServer::new(KvStore::new(node));
    tokio::spawn(async move {
        TonicServer::builder()
            .add_service(service)
            .serve_with_incoming_shutdown(TcpIncoming::from(listener), async move {
                let _ = stop.wait_for(|stopped| *stopped).await;
            })
            .await
    })
}

fn spawn_peer(
    listener: TcpListener,
    node: Arc<NodeStorage>,
) -> (
    oneshot::Sender<()>,
    JoinHandle<Result<(), tonic::transport::Error>>,
) {
    let (shutdown, signal) = oneshot::channel();
    let service = RaftServer::new(RaftService::new(node));
    let task = tokio::spawn(async move {
        TonicServer::builder()
            .add_service(service)
            .serve_with_incoming_shutdown(TcpIncoming::from(listener), async move {
                let _ = signal.await;
            })
            .await
    });
    (shutdown, task)
}

fn client_exit(result: Result<Result<(), tonic::transport::Error>, JoinError>) -> RunFailure {
    match result {
        Ok(Ok(())) => RunFailure::UnexpectedExit("client"),
        Ok(Err(source)) => RunFailure::ClientTransport(source),
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(_) => unreachable!("client task is never aborted"),
    }
}

fn peer_exit(result: Result<Result<(), tonic::transport::Error>, JoinError>) -> RunFailure {
    match result {
        Ok(Ok(())) => RunFailure::UnexpectedExit("peer"),
        Ok(Err(source)) => RunFailure::PeerTransport(source),
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(_) => unreachable!("peer task is never aborted"),
    }
}
fn bind_socket(address: SocketAddrV4) -> std::io::Result<TcpSocket> {
    let socket = TcpSocket::new_v4()?;
    socket.set_reuseaddr(true)?;
    socket.bind(SocketAddr::V4(address))?;
    Ok(socket)
}

#[cfg(test)]
#[path = "../tests/unit/server.rs"]
mod tests;
