use std::sync::Arc;

use std::future::Future;
use std::panic::resume_unwind;
use std::time::Duration;

use bytes::Bytes;
use kubemeta_proto::kubemeta as native;
use kubemeta_proto::kubemeta::scheduler_client::SchedulerClient;
use tokio::sync::{mpsc, watch};
use tokio::task::{JoinError, JoinSet};
use tokio::time::{Instant, sleep_until, timeout_at};
use tonic::codegen::tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Status, Streaming};

use crate::command::{
    BootstrapInput, ControlDecodeError, HeartbeatState, IdRange, ObservationIdentity,
    RegionHeartbeat, RegionRoute, RevisionRequest, StoreHeartbeat, StoreRecord, decode_alloc_id,
    decode_bootstrap, decode_get_all_stores, decode_get_members, decode_get_region,
    decode_get_region_by_id, decode_put_store, decode_region_heartbeat, decode_store_heartbeat,
    encode_alloc_id, encode_bootstrap, encode_get_all_stores, encode_get_members,
    encode_get_region, encode_get_region_by_id, encode_put_store, encode_region_heartbeat,
    encode_store_heartbeat,
};

mod heartbeat;
mod tso;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ControlPlaneReadiness {
    Pending,
    Ready {
        observations: Vec<ObservationIdentity>,
    },
}

#[cfg(test)]
const TOTAL_BUDGET: Duration = Duration::from_secs(10);
const RPC_DEADLINE: Duration = Duration::from_secs(2);
const RETRY_BACKOFF: Duration = Duration::from_millis(50);
const BOOTSTRAP_ATTEMPTS: u32 = 3;
const HEARTBEAT_BUFFER: usize = 1;
const HEARTBEAT_ACK_DEADLINE: Duration = Duration::from_secs(5);
const HEARTBEAT_RETRY_BACKOFF: Duration = Duration::from_secs(1);
const HEARTBEAT_MAX_CONSECUTIVE_FAILURES: u32 = 5;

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ControlPlaneOperation {
    Discover,
    AllocId,
    PutStore,
    Bootstrap,
    GetRegion,
    GetAllStores,
}

impl std::fmt::Display for ControlPlaneOperation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            Self::Discover => "discover",
            Self::AllocId => "alloc id",
            Self::PutStore => "put store",
            Self::Bootstrap => "bootstrap",
            Self::GetRegion => "get region",
            Self::GetAllStores => "get all stores",
        };
        f.write_str(name)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("scheduler endpoint is not a valid URI")]
    Endpoint(#[source] tonic::transport::Error),
    #[error("scheduler rpc failed: {0}")]
    Transport(#[source] tonic::Status),
    #[error("scheduler response timed out")]
    DeadlineExceeded,
    #[error("scheduler response decode failed: {0}")]
    Decode(#[source] ControlDecodeError),
}

impl Error {
    pub(crate) fn is_retryable(&self) -> bool {
        match self {
            Self::Transport(status) => matches!(
                status.code(),
                Code::Unavailable
                    | Code::DeadlineExceeded
                    | Code::Cancelled
                    | Code::Internal
                    | Code::Unknown
            ),
            Self::DeadlineExceeded => true,
            Self::Endpoint(_) | Self::Decode(_) => false,
        }
    }

    pub(crate) fn is_already_bootstrapped(&self) -> bool {
        matches!(
            self,
            Self::Decode(ControlDecodeError::Remote(remote))
                if remote.already_bootstrapped_region_id().is_some()
        )
    }

    pub(crate) fn is_region_not_found(&self) -> bool {
        matches!(
            self,
            Self::Decode(ControlDecodeError::Remote(remote)) if remote.is_region_not_found()
        )
    }

    pub(crate) fn already_bootstrapped_region_id(&self) -> Option<u64> {
        match self {
            Self::Decode(ControlDecodeError::Remote(remote)) => {
                remote.already_bootstrapped_region_id()
            }
            _ => None,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum ClientRunError {
    #[error("revision request receiver closed before stop")]
    RevisionRequestsClosed,
    #[error("client stop signal closed before stop")]
    StopClosed,
    #[error("heartbeat state receiver closed")]
    HeartbeatStateClosed,
    #[error("control-plane readiness receiver closed")]
    ReadinessClosed,
    #[error("store heartbeat for store {store_id} failed {consecutive_failures} times")]
    StoreHeartbeat {
        store_id: u64,
        consecutive_failures: u32,
        #[source]
        source: Error,
    },
    #[error("region heartbeat for region {region_id} failed {consecutive_failures} times")]
    RegionHeartbeat {
        region_id: u64,
        consecutive_failures: u32,
        #[source]
        source: Error,
    },
    #[error("client {worker} worker ended before stop")]
    WorkerExited { worker: &'static str },
    #[error("client worker join failed")]
    WorkerJoin(#[source] JoinError),
    #[error("client worker cleanup failed after {primary}; cleanup: {cleanup}")]
    Cleanup {
        #[source]
        primary: Box<ClientRunError>,
        cleanup: Box<ClientRunError>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ClientPolicy {
    #[cfg(test)]
    pub(crate) total_budget: Duration,
    pub(crate) rpc_deadline: Duration,
    pub(crate) retry_backoff: Duration,
}

impl Default for ClientPolicy {
    fn default() -> Self {
        Self {
            #[cfg(test)]
            total_budget: TOTAL_BUDGET,
            rpc_deadline: RPC_DEADLINE,
            retry_backoff: RETRY_BACKOFF,
        }
    }
}

#[derive(Clone)]
pub(crate) struct Client {
    inner: SchedulerClient<Channel>,
    cluster_id: u64,
    rpc_deadline: Duration,
    retry_backoff: Duration,
}

impl Client {
    pub(crate) async fn connect(endpoint: &str, deadline: Instant) -> Result<Self, Error> {
        Self::connect_with_deadline(endpoint, deadline, ClientPolicy::default()).await
    }

    #[cfg(test)]
    pub(crate) async fn connect_with(endpoint: &str, policy: ClientPolicy) -> Result<Self, Error> {
        let deadline = Instant::now() + policy.total_budget;
        Self::connect_with_deadline(endpoint, deadline, policy).await
    }

    async fn connect_with_deadline(
        endpoint: &str,
        deadline: Instant,
        policy: ClientPolicy,
    ) -> Result<Self, Error> {
        let channel = Endpoint::from_shared(format!("http://{endpoint}"))
            .map_err(Error::Endpoint)?
            .connect_lazy();
        let mut client = Self {
            inner: SchedulerClient::new(channel),
            cluster_id: 0,
            rpc_deadline: policy.rpc_deadline,
            retry_backoff: policy.retry_backoff,
        };
        client.cluster_id = client.discover_cluster(deadline).await?;
        Ok(client)
    }

    pub(crate) fn cluster_id(&self) -> u64 {
        self.cluster_id
    }

    pub(crate) async fn run(
        self,
        heartbeat_rx: watch::Receiver<Arc<HeartbeatState>>,
        revision_rx: mpsc::Receiver<RevisionRequest>,
        ready_tx: watch::Sender<ControlPlaneReadiness>,
        config: HeartbeatConfig,
        mut stop: watch::Receiver<bool>,
    ) -> Result<(), ClientRunError> {
        if *stop.borrow_and_update() {
            return Ok(());
        }
        let (worker_stop, worker_stop_rx) = watch::channel(false);
        let mut workers: JoinSet<(&'static str, Result<(), ClientRunError>)> = JoinSet::new();
        let tso_client = self.clone();
        let tso_stop = worker_stop_rx.clone();
        workers.spawn(async move { ("tso", tso::run(tso_client, revision_rx, tso_stop).await) });
        let store_client = self.clone();
        let store_rx = heartbeat_rx.clone();
        let store_stop = worker_stop_rx.clone();
        workers.spawn(async move {
            (
                "store heartbeat",
                heartbeat::run_store(store_client, store_rx, config, store_stop).await,
            )
        });
        let region_stop = worker_stop_rx;
        workers.spawn(async move {
            (
                "region heartbeat",
                heartbeat::run_regions(self, heartbeat_rx, ready_tx, config, region_stop).await,
            )
        });

        let mut primary = None;
        let mut cleanup = None;
        let mut panic = None;
        loop {
            tokio::select! {
                biased;
                changed = stop.changed() => {
                    match changed {
                        Err(_) => primary = Some(ClientRunError::StopClosed),
                        Ok(()) if !*stop.borrow_and_update() => continue,
                        Ok(()) => {}
                    }
                    break;
                }
                joined = workers.join_next() => {
                    match joined {
                        Some(Ok((worker, Ok(())))) => {
                            primary = Some(ClientRunError::WorkerExited { worker });
                        }
                        Some(Ok((_, Err(error)))) => primary = Some(error),
                        Some(Err(error)) if error.is_panic() => panic = Some(error.into_panic()),
                        Some(Err(error)) => primary = Some(ClientRunError::WorkerJoin(error)),
                        None => primary = Some(ClientRunError::WorkerExited { worker: "all" }),
                    }
                    break;
                }
            }
        }
        worker_stop.send_replace(true);
        while let Some(joined) = workers.join_next().await {
            match joined {
                Ok((_, Ok(()))) => {}
                Ok((_, Err(error))) => {
                    cleanup = Some(match cleanup {
                        None => error,
                        Some(previous) => ClientRunError::Cleanup {
                            primary: Box::new(previous),
                            cleanup: Box::new(error),
                        },
                    });
                }
                Err(error) if error.is_panic() => {
                    panic.get_or_insert_with(|| error.into_panic());
                }
                Err(error) => {
                    let error = ClientRunError::WorkerJoin(error);
                    cleanup = Some(match cleanup {
                        None => error,
                        Some(previous) => ClientRunError::Cleanup {
                            primary: Box::new(previous),
                            cleanup: Box::new(error),
                        },
                    });
                }
            };
        }
        if let Some(panic) = panic {
            resume_unwind(panic);
        }
        match (primary, cleanup) {
            (Some(primary), Some(cleanup)) => Err(ClientRunError::Cleanup {
                primary: Box::new(primary),
                cleanup: Box::new(cleanup),
            }),
            (Some(primary), None) => Err(primary),
            (None, Some(cleanup)) => Err(cleanup),
            (None, None) => Ok(()),
        }
    }

    async fn discover_cluster(&mut self, deadline: Instant) -> Result<u64, Error> {
        let request = encode_get_members();
        let mut attempt = 0;
        loop {
            attempt += 1;
            let attempt_deadline = self.attempt_deadline(deadline)?;
            let call = self.inner.get_members(request.clone());
            match timed(call, attempt_deadline).await {
                Ok(response) => {
                    return decode_get_members(response).map_err(Error::Decode);
                }
                Err(error) => self.backoff(error, deadline, attempt, u32::MAX).await?,
            }
        }
    }
}

impl Client {
    pub(crate) async fn alloc_id(
        &mut self,
        count: u32,
        deadline: Instant,
    ) -> Result<IdRange, Error> {
        if count == 0 {
            return Err(Error::Decode(ControlDecodeError::Protocol(
                "allocated id count must be positive",
            )));
        }
        let request = encode_alloc_id(self.cluster_id, count);
        let mut attempt = 0;
        loop {
            attempt += 1;
            let attempt_deadline = self.attempt_deadline(deadline)?;
            let call = self.inner.alloc_id(request.clone());
            match timed(call, attempt_deadline).await {
                Ok(response) => {
                    return decode_alloc_id(response, self.cluster_id, count)
                        .map_err(Error::Decode);
                }
                Err(error) => self.backoff(error, deadline, attempt, u32::MAX).await?,
            }
        }
    }

    pub(crate) async fn put_store(
        &mut self,
        store: &StoreRecord,
        deadline: Instant,
    ) -> Result<(), Error> {
        let request = encode_put_store(self.cluster_id, store);
        let mut attempt = 0;
        loop {
            attempt += 1;
            let attempt_deadline = self.attempt_deadline(deadline)?;
            let call = self.inner.put_store(request.clone());
            match timed(call, attempt_deadline).await {
                Ok(response) => {
                    return decode_put_store(response, self.cluster_id, store.store_id)
                        .map_err(Error::Decode);
                }
                Err(error) => self.backoff(error, deadline, attempt, u32::MAX).await?,
            }
        }
    }

    pub(crate) async fn bootstrap(
        &mut self,
        input: &BootstrapInput,
        deadline: Instant,
    ) -> Result<(), Error> {
        let request = encode_bootstrap(self.cluster_id, input);
        let mut attempt = 0;
        loop {
            attempt += 1;
            let attempt_deadline = self.attempt_deadline(deadline)?;
            let call = self.inner.bootstrap(request.clone());
            match timed(call, attempt_deadline).await {
                Ok(response) => {
                    return decode_bootstrap(response, self.cluster_id).map_err(Error::Decode);
                }
                Err(error) => {
                    self.backoff(error, deadline, attempt, BOOTSTRAP_ATTEMPTS)
                        .await?
                }
            }
        }
    }

    pub(crate) async fn get_region(
        &mut self,
        key: Bytes,
        deadline: Instant,
    ) -> Result<RegionRoute, Error> {
        let request = encode_get_region(self.cluster_id, key.clone());
        let mut attempt = 0;
        loop {
            attempt += 1;
            let attempt_deadline = self.attempt_deadline(deadline)?;
            let call = self.inner.get_region(request.clone());
            match timed(call, attempt_deadline).await {
                Ok(response) => {
                    return decode_get_region(response, self.cluster_id, &key)
                        .map_err(Error::Decode);
                }
                Err(error) => self.backoff(error, deadline, attempt, u32::MAX).await?,
            }
        }
    }

    pub(crate) async fn get_region_by_id(
        &mut self,
        region_id: u64,
        deadline: Instant,
    ) -> Result<RegionRoute, Error> {
        let request = encode_get_region_by_id(self.cluster_id, region_id);
        let mut attempt = 0;
        loop {
            attempt += 1;
            let attempt_deadline = self.attempt_deadline(deadline)?;
            let call = self.inner.get_region_by_id(request.clone());
            match timed(call, attempt_deadline).await {
                Ok(response) => {
                    return decode_get_region_by_id(response, self.cluster_id, region_id)
                        .map_err(Error::Decode);
                }
                Err(error) => self.backoff(error, deadline, attempt, u32::MAX).await?,
            }
        }
    }

    pub(crate) async fn get_all_stores(
        &mut self,
        deadline: Instant,
    ) -> Result<Vec<StoreRecord>, Error> {
        let request = encode_get_all_stores(self.cluster_id);
        let mut attempt = 0;
        loop {
            attempt += 1;
            let attempt_deadline = self.attempt_deadline(deadline)?;
            let call = self.inner.get_all_stores(request.clone());
            match timed(call, attempt_deadline).await {
                Ok(response) => {
                    return decode_get_all_stores(response, self.cluster_id).map_err(Error::Decode);
                }
                Err(error) => self.backoff(error, deadline, attempt, u32::MAX).await?,
            }
        }
    }

    async fn store_heartbeat(
        &mut self,
        input: &StoreHeartbeat,
        deadline: Instant,
    ) -> Result<(), Error> {
        let request = encode_store_heartbeat(self.cluster_id, input);
        let attempt_deadline = self.attempt_deadline(deadline)?;
        let response = timed(self.inner.store_heartbeat(request), attempt_deadline).await?;
        decode_store_heartbeat(response, self.cluster_id).map_err(Error::Decode)
    }

    async fn region_heartbeat(&mut self, region_id: u64) -> Result<RegionHeartbeatStream, Error> {
        let (requests, receiver) =
            mpsc::channel::<native::RegionHeartbeatRequest>(HEARTBEAT_BUFFER);
        let response = self
            .inner
            .region_heartbeat(ReceiverStream::new(receiver))
            .await
            .map_err(Error::Transport)?;
        Ok(RegionHeartbeatStream {
            requests,
            responses: response.into_inner(),
            cluster_id: self.cluster_id,
            region_id,
        })
    }

    fn attempt_deadline(&self, deadline: Instant) -> Result<Instant, Error> {
        let now = Instant::now();
        if now >= deadline {
            return Err(Error::DeadlineExceeded);
        }
        Ok(deadline.min(now + self.rpc_deadline))
    }

    async fn backoff(
        &self,
        error: Error,
        deadline: Instant,
        attempt: u32,
        max_attempts: u32,
    ) -> Result<(), Error> {
        if !error.is_retryable() || attempt >= max_attempts {
            return Err(error);
        }
        let resume = Instant::now() + self.retry_backoff;
        if resume >= deadline {
            return Err(error);
        }
        sleep_until(resume).await;
        Ok(())
    }
}

struct RegionHeartbeatStream {
    requests: mpsc::Sender<native::RegionHeartbeatRequest>,
    responses: Streaming<native::RegionHeartbeatResponse>,
    cluster_id: u64,
    region_id: u64,
}

impl RegionHeartbeatStream {
    async fn exchange(&mut self, input: &RegionHeartbeat) -> Result<(), Error> {
        if input.region_id != self.region_id {
            return Err(Error::Decode(ControlDecodeError::Protocol(
                "region heartbeat input does not match the stream region",
            )));
        }
        let request = encode_region_heartbeat(self.cluster_id, input).map_err(Error::Decode)?;
        self.requests.send(request).await.map_err(|_| {
            Error::Transport(Status::unavailable(
                "region heartbeat request stream is closed",
            ))
        })?;
        let response = self.responses.message().await.map_err(Error::Transport)?;
        let Some(response) = response else {
            return Err(Error::Transport(Status::unavailable(
                "region heartbeat stream ended before a response",
            )));
        };
        decode_region_heartbeat(response, self.cluster_id, self.region_id).map_err(Error::Decode)
    }
}

async fn timed<T>(
    call: impl Future<Output = Result<tonic::Response<T>, Status>>,
    deadline: Instant,
) -> Result<T, Error> {
    match timeout_at(deadline, call).await {
        Ok(Ok(response)) => Ok(response.into_inner()),
        Ok(Err(status)) => Err(Error::Transport(status)),
        Err(_elapsed) => Err(Error::DeadlineExceeded),
    }
}

#[cfg(test)]
#[path = "../tests/unit/scheduler/test_support.rs"]
pub(crate) mod test_support;

#[cfg(test)]
#[path = "../tests/unit/scheduler.rs"]
mod tests;
