use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;

use proto::etcdserverpb::kv_server::KvServer;
use proto::etcdserverpb::lease_server::LeaseServer;
use proto::etcdserverpb::maintenance_server::MaintenanceServer;
use proto::etcdserverpb::watch_server::WatchServer;
use tokio::net::TcpListener;
use tonic::transport::Server as TonicServer;
use tonic::transport::server::TcpIncoming;

use crate::peer::Peer;
use crate::router::Router;
use crate::service::{KvStore, LeaseStore, MaintenanceStore, WatchStore};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerConfig {
    pub listen_address: SocketAddr,
}

#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    #[error("bind server listener: {0}")]
    Bind(#[source] std::io::Error),
    #[error("read server listener address: {0}")]
    LocalAddress(#[source] std::io::Error),
    #[error("serve gRPC endpoint: {0}")]
    Transport(#[source] tonic::transport::Error),
    #[error("shut down peer: peer is unavailable")]
    PeerUnavailable,
}

pub struct Server {
    listener: TcpListener,
    local_addr: SocketAddr,
    router: Arc<Router>,
}

struct ServeShutdownGuard {
    router: Arc<Router>,
}

impl Drop for ServeShutdownGuard {
    fn drop(&mut self) {
        self.router.begin_shutdown();
    }
}

impl Server {
    pub async fn bind(config: ServerConfig) -> Result<Self, ServerError> {
        let listener = TcpListener::bind(config.listen_address)
            .await
            .map_err(ServerError::Bind)?;
        let local_addr = listener.local_addr().map_err(ServerError::LocalAddress)?;
        let router = Arc::new(Router::new(Peer::new()));
        Ok(Self {
            listener,
            local_addr,
            router,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub async fn serve<F>(self, shutdown: F) -> Result<(), ServerError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let Self {
            listener, router, ..
        } = self;
        let shutdown_guard = ServeShutdownGuard {
            router: Arc::clone(&router),
        };
        let incoming = TcpIncoming::from(listener);

        let result = TonicServer::builder()
            .add_service(KvServer::new(KvStore::new(Arc::clone(&router))))
            .add_service(WatchServer::new(WatchStore {}))
            .add_service(LeaseServer::new(LeaseStore {}))
            .add_service(MaintenanceServer::new(MaintenanceStore {}))
            .serve_with_incoming_shutdown(incoming, shutdown)
            .await
            .map_err(ServerError::Transport);
        let shutdown_result = router
            .shutdown()
            .await
            .map_err(|_| ServerError::PeerUnavailable);
        drop(shutdown_guard);

        result?;
        shutdown_result
    }
}

#[cfg(test)]
mod tests {
    mod server {
        use std::future::{pending, poll_fn};
        use std::net::{IpAddr, Ipv4Addr};
        use std::task::Poll;

        use bytes::Bytes;

        use super::super::*;
        use crate::command::RangeCommand;
        use crate::peer::PeerError;

        #[tokio::test]
        async fn test_server_serve_cancellation_stops_peer() {
            let server = Server::bind(ServerConfig {
                listen_address: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            })
            .await
            .unwrap();
            let router = Arc::clone(&server.router);
            let mut serve = Box::pin(server.serve(pending()));

            poll_fn(|context| match serve.as_mut().poll(context) {
                Poll::Pending => Poll::Ready(()),
                Poll::Ready(_) => panic!("server must still be serving"),
            })
            .await;
            drop(serve);

            let error = router
                .range(RangeCommand {
                    key: Bytes::from_static(b"/registry/pods/default/pod-a"),
                    range_end: Bytes::new(),
                    limit: 0,
                    revision: 0,
                    count_only: false,
                    keys_only: false,
                })
                .unwrap_err();
            assert_eq!(error, PeerError::Unavailable);
            router.shutdown().await.unwrap();
        }
    }
}
