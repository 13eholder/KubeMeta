use std::collections::BTreeMap;
use std::future::Future;
use std::panic::resume_unwind;
use std::sync::Arc;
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

use crate::command::{PeerAddressRequest, RegionRoute, RevisionRequest, Store};
use crate::tasks::drain_workers;

mod convert;
mod discovery;
mod heartbeat;
mod tso;

pub(crate) use self::convert::{BootstrapInput, IdRange, RegionHeartbeat, StoreHeartbeat};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) enum HeartbeatState {
    #[default]
    Pending,
    Active {
        store: StoreHeartbeat,
        regions: BTreeMap<u64, RegionObservation>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RegionObservation {
    pub(crate) generation: u64,
    pub(crate) heartbeat: RegionHeartbeat,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ObservationIdentity {
    pub(crate) region_id: u64,
    pub(crate) local_peer_id: u64,
    pub(crate) generation: u64,
}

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
    #[error("scheduler rejected the request: {0}")]
    Rejected(#[source] convert::RemoteRejection),
    #[error("scheduler response belongs to another cluster")]
    ClusterMismatch,
    #[error("store heartbeat reported a non-up store")]
    StoreNotUp,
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
            Self::Endpoint(_)
            | Self::Rejected(_)
            | Self::ClusterMismatch
            | Self::StoreNotUp => false,
        }
    }

    pub(crate) fn is_already_bootstrapped(&self) -> bool {
        matches!(
            self,
            Self::Rejected(remote) if remote.already_bootstrapped_region_id().is_some()
        )
    }

    pub(crate) fn is_region_not_found(&self) -> bool {
        matches!(self, Self::Rejected(remote) if remote.is_region_not_found())
    }

    pub(crate) fn is_store_not_found(&self) -> bool {
        matches!(self, Self::Rejected(remote) if remote.is_store_not_found())
    }
    pub(crate) fn already_bootstrapped_region_id(&self) -> Option<u64> {
        match self {
            Self::Rejected(remote) => remote.already_bootstrapped_region_id(),
            _ => None,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum ClientRunError {
    #[error("revision request receiver closed before stop")]
    RevisionRequestsClosed,
    #[error("peer address request receiver closed before stop")]
    AddressRequestsClosed,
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

macro_rules! retry_unary {
    (
        $client:ident, $request:expr, $deadline:expr, $attempts:expr, $method:ident, $decode:expr
    ) => {{
        let request = $request;
        let mut attempt = 0;
        loop {
            attempt += 1;
            let attempt_deadline = $client.attempt_deadline($deadline)?;
            let call = $client.inner.$method(request.clone());
            match timed(call, attempt_deadline).await {
                Ok(response) => return ($decode)(response),
                Err(error) => {
                    $client
                        .backoff(error, $deadline, attempt, $attempts)
                        .await?
                }
            }
        }
    }};
}

#[derive(Clone)]
pub(crate) struct Client {
    inner: SchedulerClient<Channel>,
    cluster_id: u64,
    rpc_deadline: Duration,
    retry_backoff: Duration,
}

impl Client {
    pub(crate) async fn connect(
        endpoint: impl std::fmt::Display,
        deadline: Instant,
    ) -> Result<Self, Error> {
        Self::connect_with_deadline(&endpoint.to_string(), deadline, ClientPolicy::default()).await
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
        store: Store,
        heartbeat_rx: watch::Receiver<Arc<HeartbeatState>>,
        revision_rx: mpsc::Receiver<RevisionRequest>,
        address_rx: mpsc::Receiver<PeerAddressRequest>,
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
        let address_client = self.clone();
        let address_stop = worker_stop_rx.clone();
        workers.spawn(async move {
            (
                "peer address",
                discovery::run(address_client, address_rx, address_stop).await,
            )
        });
        let store_client = self.clone();
        let store_rx = heartbeat_rx.clone();
        let store_stop = worker_stop_rx.clone();
        workers.spawn(async move {
            (
                "store heartbeat",
                heartbeat::run_store(store_client, store, store_rx, config, store_stop).await,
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
        let mut panic = None;
        loop {
            tokio::select! {
                biased;
                changed = stop.changed() => {
                    changed.expect("client stop sender must outlive the driver");
                    if !*stop.borrow_and_update() {
                        continue;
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
        let secondary = drain_workers(&mut workers, ClientRunError::WorkerJoin, &mut panic).await;
        if let Some(panic) = panic {
            resume_unwind(panic);
        }
        if let Some(error) = secondary {
            if primary.is_some() {
                tracing::error!(event = "worker.failed", phase = "client_drain", error = ?error);
            } else {
                primary = Some(error);
            }
        }
        primary.map_or(Ok(()), Err)
    }

    fn header(&self) -> Option<native::RequestHeader> {
        Some(native::RequestHeader {
            cluster_id: self.cluster_id,
        })
    }

    async fn discover_cluster(&mut self, deadline: Instant) -> Result<u64, Error> {
        retry_unary!(
            self,
            native::GetMembersRequest {},
            deadline,
            u32::MAX,
            get_members,
            |response: native::GetMembersResponse| -> Result<u64, Error> {
                convert::validate_discovery(response.header.as_ref())
            }
        )
    }

    pub(crate) async fn alloc_id(
        &mut self,
        count: u32,
        deadline: Instant,
    ) -> Result<IdRange, Error> {
        assert_ne!(count, 0, "allocated id count must be positive");
        retry_unary!(
            self,
            native::AllocIdRequest {
                header: self.header(),
                count,
            },
            deadline,
            u32::MAX,
            alloc_id,
            |response: native::AllocIdResponse| -> Result<IdRange, Error> {
                convert::validate(self.cluster_id, response.header.as_ref())?;
                assert_eq!(
                    response.count, count,
                    "allocated id count must match the request"
                );
                Ok(IdRange::from(&response))
            }
        )
    }

    pub(crate) async fn put_store(
        &mut self,
        store: &Store,
        deadline: Instant,
    ) -> Result<(), Error> {
        retry_unary!(
            self,
            native::PutStoreRequest {
                header: self.header(),
                store: Some(store.into()),
            },
            deadline,
            u32::MAX,
            put_store,
            |response: native::PutStoreResponse| -> Result<(), Error> {
                convert::validate(self.cluster_id, response.header.as_ref())?;
                Ok(())
            }
        )
    }

    pub(crate) async fn bootstrap(
        &mut self,
        input: &BootstrapInput,
        deadline: Instant,
    ) -> Result<(), Error> {
        retry_unary!(
            self,
            native::BootstrapRequest {
                header: self.header(),
                region: Some((&input.region).into()),
                store_id: input.store_id,
            },
            deadline,
            BOOTSTRAP_ATTEMPTS,
            bootstrap,
            |response: native::BootstrapResponse| -> Result<(), Error> {
                convert::validate(self.cluster_id, response.header.as_ref())?;
                Ok(())
            }
        )
    }

    pub(crate) async fn get_region(
        &mut self,
        key: Bytes,
        deadline: Instant,
    ) -> Result<RegionRoute, Error> {
        retry_unary!(
            self,
            native::GetRegionRequest {
                header: self.header(),
                key: key.clone(),
            },
            deadline,
            u32::MAX,
            get_region,
            |response: native::GetRegionResponse| -> Result<RegionRoute, Error> {
                convert::validate(self.cluster_id, response.header.as_ref())?;
                let route = response
                    .route
                    .as_ref()
                    .expect("get region response must carry a route");
                Ok(RegionRoute::from(route))
            }
        )
    }

    pub(crate) async fn get_region_by_id(
        &mut self,
        region_id: u64,
        deadline: Instant,
    ) -> Result<RegionRoute, Error> {
        retry_unary!(
            self,
            native::GetRegionByIdRequest {
                header: self.header(),
                region_id,
            },
            deadline,
            u32::MAX,
            get_region_by_id,
            |response: native::GetRegionByIdResponse| -> Result<RegionRoute, Error> {
                convert::validate(self.cluster_id, response.header.as_ref())?;
                let route = response
                    .route
                    .as_ref()
                    .expect("get region by id response must carry a route");
                Ok(RegionRoute::from(route))
            }
        )
    }

    pub(crate) async fn get_store(
        &mut self,
        store_id: u64,
        deadline: Instant,
    ) -> Result<Store, Error> {
        retry_unary!(
            self,
            native::GetStoreRequest {
                header: self.header(),
                store_id,
            },
            deadline,
            u32::MAX,
            get_store,
            |response: native::GetStoreResponse| -> Result<Store, Error> {
                convert::validate(self.cluster_id, response.header.as_ref())?;
                let store = response
                    .store
                    .as_ref()
                    .expect("get store response must carry the store");
                Ok(Store::from(store))
            }
        )
    }

    pub(crate) async fn get_all_stores(&mut self, deadline: Instant) -> Result<Vec<Store>, Error> {
        retry_unary!(
            self,
            native::GetAllStoresRequest {
                header: self.header(),
            },
            deadline,
            u32::MAX,
            get_all_stores,
            |response: native::GetAllStoresResponse| -> Result<Vec<Store>, Error> {
                convert::validate(self.cluster_id, response.header.as_ref())?;
                Ok(response.stores.iter().map(Store::from).collect())
            }
        )
    }

    async fn store_heartbeat(
        &mut self,
        input: &StoreHeartbeat,
        deadline: Instant,
    ) -> Result<(), Error> {
        let request = native::StoreHeartbeatRequest {
            header: self.header(),
            store_id: input.store_id,
            replica_count: input.replica_count,
        };
        let attempt_deadline = self.attempt_deadline(deadline)?;
        let response = timed(self.inner.store_heartbeat(request), attempt_deadline).await?;
        convert::validate(self.cluster_id, response.header.as_ref())?;
        convert::store_heartbeat_ack(&response)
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
        assert_eq!(
            input.region_id, self.region_id,
            "heartbeat input must match its stream region"
        );
        let request = convert::region_heartbeat_request(self.cluster_id, input);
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
        convert::validate(self.cluster_id, response.header.as_ref())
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
