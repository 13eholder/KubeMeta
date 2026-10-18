mod raft;

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use kubemeta_proto::kubemeta::kv_server::KvServer;
pub(crate) use raft::PeerServer;
use tokio::net::TcpSocket;
use tokio::sync::oneshot;
use tokio::task::{JoinError, JoinSet};
use tokio::time::{Instant, sleep, sleep_until, timeout};
use tonic::transport::Server as TonicServer;
use tonic::transport::server::TcpIncoming;

use crate::node::{HeartbeatSnapshot, NodeStorage};
use crate::scheduler::{
    self, Epoch, PeerInput, PeerProgressInput, RegionHeartbeatInput, RegionHeartbeatStream,
    StoreHeartbeatInput,
};
use crate::service::KvStore;

const HEARTBEAT_ACK_DEADLINE: Duration = Duration::from_secs(5);
const HEARTBEAT_CHANGE_TICK: Duration = Duration::from_secs(1);
const HEARTBEAT_RETRY_BACKOFF: Duration = Duration::from_secs(1);
const HEARTBEAT_MAX_CONSECUTIVE_FAILURES: u32 = 5;
pub(crate) const LISTEN_BACKLOG: u32 = 1024;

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
    peer_server: PeerServer,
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
        peer_server: PeerServer,
    ) -> Self {
        Self {
            socket,
            local_addr,
            node,
            scheduler,
            heartbeats,
            peer_server,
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
            peer_server,
        } = self;
        let (peer_shutdown, mut peer_task) = peer_server.into_parts();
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
            result = &mut peer_task => {
                tasks.abort_all();
                shutdown_abort.abort();
                resume_peer_exit(result);
            }
            _ = &mut shutdown => {
                shutdown_abort.abort();
                stop_heartbeats(&mut tasks).await;
                if let Some(peer_shutdown) = peer_shutdown {
                    let _ = peer_shutdown.send(());
                }
                match peer_task.await {
                    Ok(Ok(())) => return Ok(()),
                    Ok(Err(source)) => anyhow::bail!("shutdown peer server: {source}"),
                    Err(error) if error.is_panic() => {
                        std::panic::resume_unwind(error.into_panic())
                    }
                    Err(error) => anyhow::bail!("peer server task ended unexpectedly: {error}"),
                }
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
            result = &mut peer_task => {
                tasks.abort_all();
                shutdown_abort.abort();
                resume_peer_exit(result);
            }
            served = &mut serving => served,
        };
        if let Some(peer_shutdown) = peer_shutdown {
            let _ = peer_shutdown.send(());
        }
        let peer_exit = peer_task.await;
        stop_heartbeats(&mut tasks).await;
        shutdown_abort.abort();
        let served = served.context("serve gRPC endpoint");
        match peer_exit {
            Ok(Ok(())) => served,
            Ok(Err(source)) => {
                served?;
                anyhow::bail!("peer server exited with a transport error: {source}")
            }
            Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
            Err(error) => {
                served?;
                anyhow::bail!("peer server task ended unexpectedly: {error}")
            }
        }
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

fn heartbeat_identity(snapshot: &HeartbeatSnapshot) -> (Option<u64>, u64) {
    (snapshot.leader_id, snapshot.leader_term)
}

fn is_heartbeat_leader(snapshot: &HeartbeatSnapshot) -> bool {
    snapshot.leader_id == Some(snapshot.peer_id)
}

fn listener_gate_open(snapshot: &HeartbeatSnapshot, acknowledged: bool) -> bool {
    if is_heartbeat_leader(snapshot) {
        acknowledged
    } else {
        true
    }
}

enum LeaderGuarded<T> {
    Done(T),
    LostLeadership,
}

async fn guarded_by_leadership<T>(
    node: &NodeStorage,
    region_id: u64,
    operation: impl Future<Output = T>,
) -> LeaderGuarded<T> {
    tokio::pin!(operation);
    loop {
        tokio::select! {
            biased;
            result = &mut operation => return LeaderGuarded::Done(result),
            _ = sleep(HEARTBEAT_CHANGE_TICK) => {
                let snapshot = node.heartbeat_snapshot(region_id);
                if !is_heartbeat_leader(&snapshot) {
                    return LeaderGuarded::LostLeadership;
                }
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
    let mut reported: Vec<Option<(Option<u64>, u64)>> = region_ids.iter().map(|_| None).collect();
    let mut acknowledged: Vec<bool> = region_ids.iter().map(|_| false).collect();
    let mut ready = Some(ready);
    let mut failures = 0;
    loop {
        let mut failure: Option<String> = None;
        for (index, region_id) in region_ids.iter().enumerate() {
            let snapshot = node.heartbeat_snapshot(*region_id);
            if !is_heartbeat_leader(&snapshot) {
                streams[index] = None;
                continue;
            }
            if streams[index].is_none() {
                let established = guarded_by_leadership(&node, *region_id, async {
                    match timeout(heartbeats.ack_deadline, client.region_heartbeat(*region_id))
                        .await
                    {
                        Ok(Ok(stream)) => Ok(stream),
                        Ok(Err(error)) => Err(error.to_string()),
                        Err(_elapsed) => Err(String::from(
                            "heartbeat stream establishment exceeded the acknowledgement deadline",
                        )),
                    }
                })
                .await;
                match established {
                    LeaderGuarded::Done(Ok(stream)) => streams[index] = Some(stream),
                    LeaderGuarded::Done(Err(error)) => {
                        failure = Some(error);
                        continue;
                    }
                    LeaderGuarded::LostLeadership => {
                        streams[index] = None;
                        continue;
                    }
                }
            }
            let snapshot = node.heartbeat_snapshot(*region_id);
            if !is_heartbeat_leader(&snapshot) {
                streams[index] = None;
                continue;
            }
            let identity = heartbeat_identity(&snapshot);
            let input = region_heartbeat_input(&node, snapshot);
            let exchanged = {
                let stream = streams[index]
                    .as_mut()
                    .expect("region heartbeat stream established above");
                guarded_by_leadership(&node, *region_id, async {
                    match timeout(heartbeats.ack_deadline, stream.exchange(&input)).await {
                        Ok(Ok(())) => Ok(()),
                        Ok(Err(error)) => Err(error.to_string()),
                        Err(_elapsed) => Err(String::from(
                            "region heartbeat acknowledgement deadline exceeded",
                        )),
                    }
                })
                .await
            };
            match exchanged {
                LeaderGuarded::Done(Ok(())) => {
                    acknowledged[index] = true;
                    reported[index] = Some(identity);
                }
                LeaderGuarded::Done(Err(error)) => {
                    failure = Some(error);
                    streams[index] = None;
                }
                LeaderGuarded::LostLeadership => {
                    streams[index] = None;
                }
            }
        }
        let gate_open = region_ids.iter().enumerate().all(|(index, region_id)| {
            let snapshot = node.heartbeat_snapshot(*region_id);
            listener_gate_open(&snapshot, acknowledged[index])
        });
        if gate_open && let Some(ready) = ready.take() {
            let _ = ready.send(());
        }
        let failed = failure.is_some();
        match failure {
            None => failures = 0,
            Some(error) => {
                failures += 1;
                if failures >= heartbeats.max_consecutive_failures {
                    panic!("region heartbeat failed {failures} consecutive times: {error}");
                }
            }
        }
        if failed {
            sleep_until(Instant::now() + heartbeats.retry_backoff).await;
        } else {
            wait_for_region_change(&node, &region_ids, &reported, heartbeats.region_interval).await;
        }
    }
}

async fn wait_for_region_change(
    node: &NodeStorage,
    region_ids: &[u64],
    reported: &[Option<(Option<u64>, u64)>],
    interval: Duration,
) {
    let due = Instant::now() + interval;
    loop {
        let now = Instant::now();
        if now >= due {
            return;
        }
        sleep_until((now + HEARTBEAT_CHANGE_TICK).min(due)).await;
        for (index, region_id) in region_ids.iter().enumerate() {
            let snapshot = node.heartbeat_snapshot(*region_id);
            if is_heartbeat_leader(&snapshot)
                && reported[index] != Some(heartbeat_identity(&snapshot))
            {
                return;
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
    let peers: Vec<PeerInput> = snapshot
        .peers
        .iter()
        .map(|peer| PeerInput {
            peer_id: peer.peer_id,
            store_id: peer.store_id,
        })
        .collect();
    RegionHeartbeatInput {
        region_id: snapshot.region_id,
        store_id: snapshot.store_id,
        start_key: start.clone(),
        end_key: end.clone(),
        peer_id: snapshot.peer_id,
        epoch: Epoch {
            version: snapshot.epoch.version,
            conf_ver: snapshot.epoch.conf_ver,
        },
        peers,
        leader_id: snapshot.leader_id,
        leader_store_id: snapshot.leader_store_id,
        leader_term: snapshot.leader_term,
        watermark: snapshot.watermark,
        leader_last_log_index: snapshot.leader_last_log_index,
        progress: snapshot
            .progress
            .into_iter()
            .map(|progress| PeerProgressInput {
                peer_id: progress.peer_id,
                matched_index: progress.matched_index,
            })
            .collect(),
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

fn resume_peer_exit(result: Result<Result<(), tonic::transport::Error>, JoinError>) -> ! {
    match result {
        Ok(Ok(())) => panic!("peer server exited before shutdown"),
        Ok(Err(source)) => panic!("peer server exited with a transport error: {source}"),
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => panic!("peer server task ended unexpectedly: {error}"),
    }
}

#[cfg(test)]
#[path = "../tests/unit/server.rs"]
mod tests;

#[cfg(test)]
#[path = "../tests/unit/server/cluster.rs"]
pub(crate) mod test_support;
