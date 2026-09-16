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

/// 启动配置校验错误（ADR-027 §5）：类型化表达身份、Region 上界、目录 fresh
/// 与路径重叠，类别不靠字符串解析。作为公开 `ServerError::InvalidArgument`
/// 的载荷必须公开可达。
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("identity must be non-zero: {field}")]
    ZeroIdentity { field: &'static str },
    #[error("region_id must be less than u64::MAX")]
    MaxRegion,
    #[error("directory is not empty, fresh start requires an empty one: {path}")]
    NotFreshDirectory { path: std::path::PathBuf },
    #[error("data directory and snapshot directory must not overlap: data={data}, snap={snap}")]
    OverlappingPaths {
        data: std::path::PathBuf,
        snap: std::path::PathBuf,
    },
}

/// 生命周期错误（ADR-027 §2）：只服务 `Server::bind/serve`，请求错误归 PeerError。
/// Io/Network/Internal 的操作 context 与原始 cause chain 由 anyhow 载荷承载，
/// 可 downcast 诊断；不在本类型重复手写 context/boxing 字段。
#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    /// 启动配置或参数失败；调用方修正后可重试。
    #[error("invalid argument: {0}")]
    InvalidArgument(ConfigError),
    /// 本机 socket、目录或存储 IO。
    #[error("io failure: {0:#}")]
    Io(anyhow::Error),
    /// gRPC transport 失败。
    #[error("network failure: {0:#}")]
    Network(anyhow::Error),
    /// 存储装配、Raft 初始化或内部不变量失败。
    #[error("internal failure: {0:#}")]
    Internal(anyhow::Error),
}

impl ServerError {
    pub(crate) fn invalid_argument(error: ConfigError) -> Self {
        Self::InvalidArgument(error)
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
        .map_err(|error| {
            ServerError::Io(anyhow::Error::new(error).context("create server socket"))
        })?;
        socket.bind(config.listen_address).map_err(|error| {
            ServerError::Io(anyhow::Error::new(error).context("bind server listener"))
        })?;
        let local_addr = socket.local_addr().map_err(|error| {
            ServerError::Io(anyhow::Error::new(error).context("read server listener address"))
        })?;

        let node = Arc::new(NodeStorage::new(storage_config).await?);
        // 延后 listen，避免存储尚未完成装配时 TCP 探针观察到假就绪。
        let listener = socket.listen(1024).map_err(|error| {
            let chain = anyhow::Error::new(error).context(format!(
                "listen on server socket; fresh directory consumed: {}",
                config.data_dir.display()
            ));
            ServerError::Io(chain)
        })?;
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
            .map_err(|error| {
                ServerError::Network(anyhow::Error::new(error).context("serve gRPC endpoint"))
            })
    }
}
