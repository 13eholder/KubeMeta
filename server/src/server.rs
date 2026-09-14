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

use crate::node::NodeStorage;
use crate::peer::PeerError;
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
    #[error("shut down peer: {0}")]
    PeerUnavailable(#[source] PeerError),
}

pub struct Server {
    listener: TcpListener,
    local_addr: SocketAddr,
    node: Arc<NodeStorage>,
}

impl Server {
    pub async fn bind(config: ServerConfig) -> Result<Self, ServerError> {
        let listener = TcpListener::bind(config.listen_address)
            .await
            .map_err(ServerError::Bind)?;
        let local_addr = listener.local_addr().map_err(ServerError::LocalAddress)?;
        let node = Arc::new(NodeStorage::new());
        Ok(Self {
            listener,
            local_addr,
            node,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub async fn serve<F>(self, shutdown: F) -> Result<(), ServerError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let Self { listener, node, .. } = self;
        let incoming = TcpIncoming::from(listener);

        TonicServer::builder()
            .add_service(KvServer::new(KvStore::new(Arc::clone(&node))))
            .add_service(WatchServer::new(WatchStore {}))
            .add_service(LeaseServer::new(LeaseStore {}))
            .add_service(MaintenanceServer::new(MaintenanceStore {}))
            .serve_with_incoming_shutdown(incoming, shutdown)
            .await
            .map_err(ServerError::Transport)
    }
}
