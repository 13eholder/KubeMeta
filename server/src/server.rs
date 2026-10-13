use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Context;
use kubemeta_proto::kubemeta::kv_server::KvServer;
use tokio::net::TcpListener;
use tonic::transport::Server as TonicServer;
use tonic::transport::server::TcpIncoming;

use crate::node::NodeStorage;
use crate::service::KvStore;

pub struct Server {
    client_listener: TcpListener,
    node: Arc<NodeStorage>,
}

impl Server {
    /// 只接收 bootstrap 已 bind/listen 的 client listener；构造仅赋字段。
    pub(crate) fn new(client_listener: TcpListener, node: Arc<NodeStorage>) -> Self {
        Self {
            client_listener,
            node,
        }
    }

    /// 现取当前监听地址；listener 失去绑定属于内部前提破坏，fail-fast。
    pub fn client_addr(&self) -> SocketAddr {
        self.client_listener
            .local_addr()
            .expect("client listener must remain bound")
    }

    pub async fn serve<F>(self, shutdown: F) -> anyhow::Result<()>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let Self {
            client_listener,
            node,
        } = self;
        let local_addr = client_listener
            .local_addr()
            .context("query client endpoint address")?;
        eprintln!("listening on {local_addr}");
        let incoming = TcpIncoming::from(client_listener);

        TonicServer::builder()
            .add_service(KvServer::new(KvStore::new(Arc::clone(&node))))
            .serve_with_incoming_shutdown(incoming, shutdown)
            .await
            .context("serve gRPC endpoint")
    }
}

#[cfg(test)]
#[path = "../tests/unit/server.rs"]
mod tests;
