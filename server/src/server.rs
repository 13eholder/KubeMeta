use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use kubemeta_proto::kubemeta::kv_server::KvServer;
use tokio::net::TcpSocket;
use tokio::sync::oneshot;
use tokio::task::{JoinError, JoinSet};
use tokio::time::{Instant, sleep_until, timeout};
use tonic::transport::Server as TonicServer;
use tonic::transport::server::TcpIncoming;

use crate::node::{HeartbeatSnapshot, NodeStorage};
use crate::scheduler::{
    self, Epoch, RegionHeartbeatInput, RegionHeartbeatStream, StoreHeartbeatInput,
};
use crate::service::KvStore;

const HEARTBEAT_ACK_DEADLINE: Duration = Duration::from_secs(5);
const HEARTBEAT_RETRY_BACKOFF: Duration = Duration::from_secs(1);
const HEARTBEAT_MAX_CONSECUTIVE_FAILURES: u32 = 5;
const LISTEN_BACKLOG: u32 = 1024;

#[derive(Clone, Copy)]
pub(crate) struct HeartbeatConfig {
    pub(crate) store_interval: Duration,
    pub(crate) region_interval: Duration,
    pub(crate) ack_deadline: Duration,
    pub(crate) retry_backoff: Duration,
    pub(crate) max_consecutive_failures: u32,
}

impl HeartbeatConfig {
    pub(crate) fn new(store_interval: Duration, region_interval: Duration) -> Self {
        Self {
            store_interval,
            region_interval,
            ack_deadline: HEARTBEAT_ACK_DEADLINE,
            retry_backoff: HEARTBEAT_RETRY_BACKOFF,
            max_consecutive_failures: HEARTBEAT_MAX_CONSECUTIVE_FAILURES,
        }
    }
}

pub struct Server {
    socket: TcpSocket,
    local_addr: SocketAddr,
    node: Arc<NodeStorage>,
    scheduler: scheduler::Client,
    heartbeats: HeartbeatConfig,
}

impl Server {
    /// 只接收 bootstrap 已 bind 未 listen 的 client socket 与动态装配结果；
    /// 构造仅赋字段。
    pub(crate) fn new(
        socket: TcpSocket,
        local_addr: SocketAddr,
        node: Arc<NodeStorage>,
        scheduler: scheduler::Client,
        heartbeats: HeartbeatConfig,
    ) -> Self {
        Self {
            socket,
            local_addr,
            node,
            scheduler,
            heartbeats,
        }
    }

    /// 返回 bind 时记录的 client 监听地址。
    pub fn client_addr(&self) -> SocketAddr {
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
            scheduler,
            heartbeats,
        } = self;
        let (ready_sender, mut ready) = oneshot::channel();
        let store_id = node.store_meta().store_id;
        let region_ids: Vec<u64> = node.store_meta().regions().keys().copied().collect();
        let mut tasks = JoinSet::new();
        tasks.spawn(store_heartbeat_loop(
            scheduler.clone(),
            Arc::clone(&node),
            store_id,
            heartbeats,
        ));
        tasks.spawn(region_heartbeat_loop(
            scheduler,
            Arc::clone(&node),
            region_ids,
            heartbeats,
            ready_sender,
        ));

        let mut shutdown = tokio::spawn(shutdown);
        let shutdown_abort = shutdown.abort_handle();
        tokio::select! {
            biased;
            Some(result) = tasks.join_next() => {
                tasks.abort_all();
                shutdown_abort.abort();
                resume_heartbeat_exit(result);
            }
            _ = &mut shutdown => {
                shutdown_abort.abort();
                stop_heartbeats(&mut tasks).await;
                return Ok(());
            }
            ready = &mut ready => {
                if ready.is_err() {
                    shutdown_abort.abort();
                    if let Some(result) = tasks.join_next().await {
                        tasks.abort_all();
                        resume_heartbeat_exit(result);
                    }
                    anyhow::bail!("region heartbeat task ended before the first acknowledgement");
                }
            }
        }

        let listener = socket.listen(LISTEN_BACKLOG).map_err(|source| {
            shutdown_abort.abort();
            anyhow::Error::new(source).context("listen client endpoint")
        })?;
        eprintln!("listening on {local_addr}");
        let incoming = TcpIncoming::from(listener);
        let mut serving = Box::pin(
            TonicServer::builder()
                .add_service(KvServer::new(KvStore::new(Arc::clone(&node))))
                .serve_with_incoming_shutdown(incoming, async move {
                    let _ = shutdown.await;
                }),
        );
        let served = tokio::select! {
            biased;
            Some(result) = tasks.join_next() => {
                tasks.abort_all();
                shutdown_abort.abort();
                resume_heartbeat_exit(result);
            }
            served = &mut serving => served,
        };
        stop_heartbeats(&mut tasks).await;
        shutdown_abort.abort();
        served.context("serve gRPC endpoint")
    }
}

async fn store_heartbeat_loop(
    mut client: scheduler::Client,
    node: Arc<NodeStorage>,
    store_id: u64,
    heartbeats: HeartbeatConfig,
) {
    let input = StoreHeartbeatInput {
        store_id,
        capacity_bytes: 0,
        available_bytes: 0,
        replica_count: node.store_meta().regions().len() as u32,
    };
    let mut failures = 0;
    loop {
        let outcome = match timeout(heartbeats.ack_deadline, client.store_heartbeat(&input)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(error.to_string()),
            Err(_elapsed) => Err(String::from("acknowledgement deadline exceeded")),
        };
        match outcome {
            Ok(()) => {
                failures = 0;
                sleep_until(Instant::now() + heartbeats.store_interval).await;
            }
            Err(error) => {
                failures += 1;
                if failures >= heartbeats.max_consecutive_failures {
                    panic!("store heartbeat failed {failures} consecutive times: {error}");
                }
                sleep_until(Instant::now() + heartbeats.retry_backoff).await;
            }
        }
    }
}

async fn region_heartbeat_loop(
    mut client: scheduler::Client,
    node: Arc<NodeStorage>,
    region_ids: Vec<u64>,
    heartbeats: HeartbeatConfig,
    ready: oneshot::Sender<()>,
) {
    let mut streams: Vec<Option<RegionHeartbeatStream>> = region_ids.iter().map(|_| None).collect();
    let mut ready = Some(ready);
    let mut failures = 0;
    loop {
        let mut failure: Option<String> = None;
        for (index, region_id) in region_ids.iter().enumerate() {
            if streams[index].is_none() {
                let established =
                    timeout(heartbeats.ack_deadline, client.region_heartbeat(*region_id)).await;
                match established {
                    Ok(Ok(stream)) => streams[index] = Some(stream),
                    Ok(Err(error)) => {
                        failure = Some(error.to_string());
                        continue;
                    }
                    Err(_elapsed) => {
                        failure = Some(String::from(
                            "heartbeat stream establishment exceeded the acknowledgement deadline",
                        ));
                        continue;
                    }
                }
            }
            let input = region_heartbeat_input(&node, node.heartbeat_snapshot(*region_id));
            let stream = streams[index]
                .as_mut()
                .expect("region heartbeat stream established above");
            let exchanged = timeout(heartbeats.ack_deadline, stream.exchange(&input)).await;
            match exchanged {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    failure = Some(error.to_string());
                    streams[index] = None;
                }
                Err(_elapsed) => {
                    failure = Some(String::from(
                        "region heartbeat acknowledgement deadline exceeded",
                    ));
                    streams[index] = None;
                }
            }
        }
        match failure {
            None => {
                failures = 0;
                if let Some(ready) = ready.take() {
                    let _ = ready.send(());
                }
                sleep_until(Instant::now() + heartbeats.region_interval).await;
            }
            Some(error) => {
                failures += 1;
                if failures >= heartbeats.max_consecutive_failures {
                    panic!("region heartbeat failed {failures} consecutive times: {error}");
                }
                sleep_until(Instant::now() + heartbeats.retry_backoff).await;
            }
        }
    }
}

fn region_heartbeat_input(node: &NodeStorage, snapshot: HeartbeatSnapshot) -> RegionHeartbeatInput {
    let meta = node
        .store_meta()
        .regions()
        .get(&snapshot.region_id)
        .expect("heartbeat region must be described in the shared store meta");
    let (start, end) = meta.interval_bounds();
    RegionHeartbeatInput {
        region_id: snapshot.region_id,
        store_id: node.store_meta().store_id,
        start_key: start.clone(),
        end_key: end.clone(),
        peer_id: snapshot.peer_id,
        epoch: Epoch {
            version: snapshot.epoch.version,
            conf_ver: snapshot.epoch.conf_ver,
        },
        leader_id: snapshot.leader_id,
        leader_term: snapshot.leader_term,
        watermark: snapshot.watermark,
        leader_last_log_index: snapshot.leader_last_log_index,
    }
}

async fn stop_heartbeats(tasks: &mut JoinSet<()>) {
    tasks.shutdown().await;
}

fn resume_heartbeat_exit(result: Result<(), JoinError>) -> ! {
    match result {
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => panic!("heartbeat task ended unexpectedly: {error}"),
        Ok(()) => panic!("heartbeat task returned instead of running until cancelled"),
    }
}

#[cfg(test)]
#[path = "../tests/unit/server.rs"]
mod tests;
