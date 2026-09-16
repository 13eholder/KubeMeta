use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use proto::etcdserverpb::kv_server::KvServer;
use proto::etcdserverpb::lease_server::LeaseServer;
use proto::etcdserverpb::maintenance_server::MaintenanceServer;
use proto::etcdserverpb::watch_server::WatchServer;
use tokio::net::{TcpListener, TcpSocket};
use tonic::transport::Server as TonicServer;
use tonic::transport::server::TcpIncoming;

use crate::node::{NodeStorage, StorageConfig};
use crate::peer::PeerError;
use crate::service::{KvStore, LeaseStore, MaintenanceStore, WatchStore};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerConfig {
    pub listen_address: SocketAddr,
    /// RocksDB 数据目录；fresh-start 语义要求为空目录或不存在（ADR-025）。
    pub data_dir: PathBuf,
    /// 快照制品目录；本轮仅创建，制品随快照轮落地。
    pub snap_dir: PathBuf,
    pub cluster_id: u64,
    pub member_id: u64,
    pub region_id: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    #[error("{0}")]
    InvalidArgument(String),
    #[error(transparent)]
    Peer(#[from] PeerError),
    #[error("{context}: {source}")]
    Io {
        context: String,
        #[source]
        source: std::io::Error,
    },
    #[error("{context}: {source}")]
    Network {
        context: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    #[error("{context}: {source}")]
    Internal {
        context: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

impl ServerError {
    pub(crate) fn invalid_argument(message: impl Into<String>) -> Self {
        Self::InvalidArgument(message.into())
    }

    pub(crate) fn io(context: impl Into<String>, source: std::io::Error) -> Self {
        Self::Io {
            context: context.into(),
            source,
        }
    }

    pub(crate) fn network(
        context: impl Into<String>,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self::Network {
            context: context.into(),
            source: Box::new(source),
        }
    }

    pub(crate) fn internal(
        context: impl Into<String>,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self::Internal {
            context: context.into(),
            source: Box::new(source),
        }
    }
}

pub struct Server {
    listener: TcpListener,
    local_addr: SocketAddr,
    node: Arc<NodeStorage>,
}

impl Server {
    pub async fn bind(config: ServerConfig) -> Result<Self, ServerError> {
        let storage_config = StorageConfig::from(&config);
        // 监听地址必须先于任何目录创建或存储写入被预留；端口冲突不能消耗 fresh 目录。
        storage_config.validate()?;
        let socket = if config.listen_address.is_ipv4() {
            TcpSocket::new_v4()
        } else {
            TcpSocket::new_v6()
        }
        .map_err(|error| ServerError::io("create server socket", error))?;
        socket
            .bind(config.listen_address)
            .map_err(|error| ServerError::io("bind server listener", error))?;
        let local_addr = socket
            .local_addr()
            .map_err(|error| ServerError::io("read server listener address", error))?;

        let node = Arc::new(NodeStorage::new(storage_config).await?);
        // 延后 listen，避免存储尚未完成装配时 TCP 探针观察到假就绪。
        let listener = socket
            .listen(1024)
            .map_err(|error| ServerError::io("listen on server socket", error))?;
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
            .map_err(|error| ServerError::network("serve gRPC endpoint", error))
    }
}
