use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Context;
use bytes::Bytes;
use proto::etcdserverpb::kv_server::KvServer;
use proto::etcdserverpb::lease_server::LeaseServer;
use proto::etcdserverpb::maintenance_server::MaintenanceServer;
use proto::etcdserverpb::watch_server::WatchServer;
use tokio::net::{TcpListener, TcpSocket};
use tonic::transport::Server as TonicServer;
use tonic::transport::server::TcpIncoming;

use crate::config::Config;
use crate::node::{GlobalCtx, NodeStorage, RegionMeta, StoreMeta, bootstrap};
use crate::service::{KvStore, LeaseStore, MaintenanceStore, WatchStore};

/// 生产固定 Region 1 的范围 [/registry/, /registry0)，覆盖当前支持的
/// Kubernetes 存储前缀。
const REGION_ID: u64 = 1;
const REGION_START: &[u8] = b"/registry/";
const REGION_END: &[u8] = b"/registry0";

pub struct Server {
    listener: TcpListener,
    local_addr: SocketAddr,
    node: Arc<NodeStorage>,
}

impl Server {
    /// Config 是部署方提供的可信输入；此处只按顺序获取运行资源。
    pub async fn bind(config: Config) -> anyhow::Result<Self> {
        // 身份与固定 Region 描述取自同一启动输入；共享后不再修改。
        let mut store_meta = StoreMeta::new(config.node.cluster_id, config.node.member_id);
        store_meta
            .add_region(
                REGION_ID,
                RegionMeta::interval(
                    Bytes::from_static(REGION_START),
                    Bytes::from_static(REGION_END),
                ),
            )
            .context("describe production region 1")?;
        let ctx = Arc::new(GlobalCtx { config, store_meta });
        // 监听地址先于任何目录创建或存储写入被预留；端口冲突不能消耗 fresh 目录。
        let listen_address = ctx.config.network.listen_address;
        let socket = if listen_address.is_ipv4() {
            TcpSocket::new_v4()
        } else {
            TcpSocket::new_v6()
        }
        .context("create server socket")?;
        socket
            .bind(listen_address)
            .context("bind server listener")?;
        let local_addr = socket
            .local_addr()
            .context("read server listener address")?;

        let node = Arc::new(bootstrap(ctx).await?);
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

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    use super::Server;
    use crate::config::Config;
    use crate::node::test_support::unique_dir;

    fn config(listen_address: SocketAddr) -> Config {
        Config::new(listen_address, unique_dir("data"), unique_dir("snap"), 1, 1)
    }

    /// serve 正常退出：装配、监听与服务启动后按 shutdown 信号干净返回。
    #[tokio::test]
    async fn test_serve_exit() {
        let config = config(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0));
        let server = Server::bind(config).await.unwrap();
        server.serve(async {}).await.unwrap();
    }
}
