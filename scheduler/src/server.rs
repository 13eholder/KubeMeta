use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;

use kubemeta_proto::kubemeta::scheduler_server::SchedulerServer;
use tokio::net::TcpSocket;
use tonic::transport::Server as TonicServer;
use tonic::transport::server::TcpIncoming;

use crate::allocator::Allocator;
use crate::config::Config;
use crate::error::{FatalState, ServeError, StartupError};
use crate::metadata::Metadata;
use crate::service::Scheduler;
use crate::tso::TsoAllocator;

pub struct Server {
    socket: TcpSocket,
    local_addr: SocketAddr,
    scheduler: Scheduler,
    fatal: Arc<FatalState>,
}

impl Server {
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub async fn serve<F>(self, shutdown: F) -> Result<(), ServeError>
    where
        F: Future<Output = ()> + Send,
    {
        let Self {
            socket,
            local_addr,
            scheduler,
            fatal,
        } = self;
        let listener = socket.listen(1024)?;
        let mut fatal_signal = fatal.subscribe();
        tracing::info!(event = "process.ready", phase = "scheduler", address = %local_addr);
        let closer = Arc::clone(&fatal);
        let served = TonicServer::builder()
            .add_service(SchedulerServer::new(scheduler))
            .serve_with_incoming_shutdown(TcpIncoming::from(listener), async move {
                let reason = tokio::select! {
                    () = shutdown => "requested",
                    _ = fatal_signal.wait_for(|poisoned| *poisoned) => "fatal",
                };
                tracing::info!(event = "shutdown.started", phase = "scheduler", reason);
                closer.close();
            })
            .await;
        tracing::info!(event = "shutdown.completed", phase = "scheduler");
        if let Some(error) = fatal.error() {
            return Err(ServeError::Fatal(error));
        }
        served?;
        Ok(())
    }
}

pub async fn start(config: Config) -> Result<Server, StartupError> {
    let socket = reserve(config.listen_address())?;
    let local_addr = socket.local_addr()?;
    let fatal = FatalState::new();
    let (metadata, persisted, tso_record) = Metadata::open(&config, Arc::clone(&fatal)).await?;
    let allocator = Allocator::new(Arc::clone(&metadata), persisted);
    let tso = TsoAllocator::new(Arc::clone(&metadata), tso_record);
    Ok(Server {
        socket,
        local_addr,
        scheduler: Scheduler::new(metadata, allocator, tso),
        fatal,
    })
}

fn reserve(address: SocketAddr) -> Result<TcpSocket, StartupError> {
    let socket = match address {
        SocketAddr::V4(_) => TcpSocket::new_v4()?,
        SocketAddr::V6(_) => TcpSocket::new_v6()?,
    };
    socket.set_reuseaddr(true)?;
    socket.bind(address)?;
    Ok(socket)
}

#[cfg(test)]
#[path = "../tests/unit/server.rs"]
mod tests;
