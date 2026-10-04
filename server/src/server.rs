use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Context;
use proto::etcdserverpb::kv_server::KvServer;
use proto::etcdserverpb::lease_server::LeaseServer;
use proto::etcdserverpb::maintenance_server::MaintenanceServer;
use proto::etcdserverpb::watch_server::WatchServer;
use tokio::net::TcpSocket;
use tonic::transport::Server as TonicServer;
use tonic::transport::server::TcpIncoming;

use crate::node::NodeStorage;
use crate::service::{KvStore, LeaseStore, MaintenanceStore, WatchStore};

pub struct Server {
    socket: TcpSocket,
    local_addr: SocketAddr,
    node: Arc<NodeStorage>,
}

pub(crate) fn reserve(address: SocketAddr) -> io::Result<(TcpSocket, SocketAddr)> {
    let socket = if address.is_ipv4() {
        TcpSocket::new_v4()?
    } else {
        TcpSocket::new_v6()?
    };
    socket.bind(address)?;
    let local_addr = socket.local_addr()?;
    Ok((socket, local_addr))
}

impl Server {
    pub(crate) fn new(socket: TcpSocket, local_addr: SocketAddr, node: Arc<NodeStorage>) -> Self {
        Self {
            socket,
            local_addr,
            node,
        }
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub async fn serve<F>(self, shutdown: F) -> anyhow::Result<()>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let Self {
            socket,
            local_addr,
            node,
        } = self;
        let listener = socket.listen(1024).context("listen server endpoint")?;
        eprintln!("listening on {local_addr}");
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

    use crate::config::Config;
    use crate::node::test_support::unique_dir;

    fn config(listen_address: SocketAddr) -> Config {
        Config::new(listen_address, unique_dir("data"), unique_dir("snap"), 1, 1)
    }

    #[tokio::test]
    async fn test_serve_exit() {
        let config = config(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0));
        let server = crate::start(config).await.unwrap();
        server.serve(async {}).await.unwrap();
    }
}
