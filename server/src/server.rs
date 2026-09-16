use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Context;
use proto::etcdserverpb::kv_server::KvServer;
use proto::etcdserverpb::lease_server::LeaseServer;
use proto::etcdserverpb::maintenance_server::MaintenanceServer;
use proto::etcdserverpb::watch_server::WatchServer;
use tokio::net::{TcpListener, TcpSocket};
use tonic::transport::Server as TonicServer;
use tonic::transport::server::TcpIncoming;

use crate::config::Config;
use crate::node::NodeStorage;
use crate::service::{KvStore, LeaseStore, MaintenanceStore, WatchStore};

pub struct Server {
    listener: TcpListener,
    local_addr: SocketAddr,
    node: Arc<NodeStorage>,
}

impl Server {
    /// Config 是当前唯一维护者提供的可信输入；此处只按顺序获取运行资源。
    pub async fn bind(config: Config) -> anyhow::Result<Self> {
        let Config {
            network,
            node: node_config,
            storage,
        } = config;
        // 监听地址先于任何目录创建或存储写入被预留；端口冲突不能消耗 fresh 目录。
        let socket = if network.listen_address.is_ipv4() {
            TcpSocket::new_v4()
        } else {
            TcpSocket::new_v6()
        }
        .context("create server socket")?;
        socket
            .bind(network.listen_address)
            .context("bind server listener")?;
        let local_addr = socket
            .local_addr()
            .context("read server listener address")?;

        let node = Arc::new(NodeStorage::new(node_config, storage).await?);
        // 延后 listen，避免存储尚未完成装配时 TCP 探针观察到假就绪。
        let listener = socket.listen(1024).context("listen on server socket")?;
        Ok(Self {
            listener,
            local_addr,
            node,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub async fn serve<F>(self, shutdown: F) -> anyhow::Result<()>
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
            .context("serve gRPC endpoint")
    }
}
