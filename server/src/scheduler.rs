use std::collections::BTreeMap;
use std::future::Future;
use std::net::SocketAddrV4;
use std::panic::resume_unwind;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use kubemeta_proto::kubemeta as native;
use kubemeta_proto::kubemeta::scheduler_client::SchedulerClient;
use tokio::sync::{mpsc, watch};
use tokio::task::{JoinError, JoinSet};
use tokio::time::{Instant, sleep, timeout_at};
use tonic::codegen::tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Channel, Endpoint};
use tonic::{Status, Streaming};

use crate::command::{PeerAddressRequest, RegionRoute, RevisionRequest, Store};
use crate::tasks::drain_workers;

mod convert;
mod discovery;
mod heartbeat;
mod tso;

pub(crate) use self::convert::{
    BootstrapInput, IdRange, RegionHeartbeat, RemoteRejection, StoreHeartbeat,
};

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

const REQUEST_DEADLINE: Duration = Duration::from_secs(10);
const RETRY_BACKOFF: Duration = Duration::from_millis(50);
const HEARTBEAT_BUFFER: usize = 1;
const HEARTBEAT_RETRY_BACKOFF: Duration = Duration::from_secs(1);
const HEARTBEAT_MAX_CONSECUTIVE_FAILURES: u32 = 5;

#[derive(Clone, Copy)]
pub(crate) struct HeartbeatConfig {
    store_interval: Duration,
    region_interval: Duration,
}

impl HeartbeatConfig {
    pub(crate) fn new(store_interval: Duration, region_interval: Duration) -> Self {
        Self {
            store_interval,
            region_interval,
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
        source: RemoteRejection,
    },
    #[error("region heartbeat for region {region_id} failed {consecutive_failures} times")]
    RegionHeartbeat {
        region_id: u64,
        consecutive_failures: u32,
        #[source]
        source: RemoteRejection,
    },
    #[error("client {worker} worker ended before stop")]
    WorkerExited { worker: &'static str },
    #[error("client worker join failed")]
    WorkerJoin(#[source] JoinError),
}

macro_rules! unary {
    ($client:ident, $request:expr, $method:ident, $decode:expr) => {{
        let deadline = Instant::now() + REQUEST_DEADLINE;
        let request = $request;
        loop {
            let response = timed($client.inner.$method(request.clone()), deadline).await;
            match convert::validate($client.cluster_id, response.header.as_ref()) {
                convert::Envelope::Accepted => return Ok(($decode)(response)),
                convert::Envelope::Rejected(rejection) => return Err(rejection),
                convert::Envelope::ForeignCluster => {
                    if Instant::now() >= deadline {
                        panic!("scheduler request deadline exceeded");
                    }
                    sleep(RETRY_BACKOFF).await;
                }
            }
        }
    }};
}

#[derive(Clone)]
pub(crate) struct Client {
    inner: SchedulerClient<Channel>,
    cluster_id: u64,
}

impl Client {
    pub(crate) async fn connect(endpoint: SocketAddrV4) -> Result<Self, RemoteRejection> {
        let channel = Endpoint::from_shared(format!("http://{endpoint}"))
            .expect("scheduler endpoint must be a valid URI")
            .connect_lazy();
        let mut client = Self {
            inner: SchedulerClient::new(channel),
            cluster_id: 0,
        };
        client.cluster_id = client.discover_cluster().await?;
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

    async fn discover_cluster(&mut self) -> Result<u64, RemoteRejection> {
        let deadline = Instant::now() + REQUEST_DEADLINE;
        let response = timed(
            self.inner.get_members(native::GetMembersRequest {}),
            deadline,
        )
        .await;
        convert::validate_discovery(response.header.as_ref())
    }

    pub(crate) async fn alloc_id(&mut self, count: u32) -> Result<IdRange, RemoteRejection> {
        assert_ne!(count, 0, "allocated id count must be positive");
        unary!(
            self,
            native::AllocIdRequest {
                header: self.header(),
                count,
            },
            alloc_id,
            |response: native::AllocIdResponse| {
                assert_eq!(
                    response.count, count,
                    "allocated id count must match the request"
                );
                IdRange::from(response)
            }
        )
    }

    pub(crate) async fn put_store(&mut self, store: &Store) -> Result<(), RemoteRejection> {
        unary!(
            self,
            native::PutStoreRequest {
                header: self.header(),
                store: Some(store.into()),
            },
            put_store,
            |_: native::PutStoreResponse| ()
        )
    }

    pub(crate) async fn bootstrap(
        &mut self,
        input: &BootstrapInput,
    ) -> Result<(), RemoteRejection> {
        unary!(
            self,
            native::BootstrapRequest {
                header: self.header(),
                region: Some((&input.region).into()),
                store_id: input.store_id,
            },
            bootstrap,
            |_: native::BootstrapResponse| ()
        )
    }

    pub(crate) async fn get_region(&mut self, key: Bytes) -> Result<RegionRoute, RemoteRejection> {
        unary!(
            self,
            native::GetRegionRequest {
                header: self.header(),
                key,
            },
            get_region,
            |response: native::GetRegionResponse| {
                let route = response
                    .route
                    .expect("get region response must carry a route");
                RegionRoute::from(route)
            }
        )
    }

    pub(crate) async fn get_region_by_id(
        &mut self,
        region_id: u64,
    ) -> Result<RegionRoute, RemoteRejection> {
        unary!(
            self,
            native::GetRegionByIdRequest {
                header: self.header(),
                region_id,
            },
            get_region_by_id,
            |response: native::GetRegionByIdResponse| {
                let route = response
                    .route
                    .expect("get region by id response must carry a route");
                RegionRoute::from(route)
            }
        )
    }

    async fn get_store(&mut self, store_id: u64) -> Result<Store, RemoteRejection> {
        unary!(
            self,
            native::GetStoreRequest {
                header: self.header(),
                store_id,
            },
            get_store,
            |response: native::GetStoreResponse| {
                let store = response
                    .store
                    .expect("get store response must carry the store");
                Store::from(store)
            }
        )
    }

    pub(crate) async fn get_all_stores(&mut self) -> Result<Vec<Store>, RemoteRejection> {
        unary!(
            self,
            native::GetAllStoresRequest {
                header: self.header(),
            },
            get_all_stores,
            |response: native::GetAllStoresResponse| {
                response.stores.into_iter().map(Store::from).collect()
            }
        )
    }

    async fn store_heartbeat(&mut self, input: &StoreHeartbeat) -> Result<(), RemoteRejection> {
        unary!(
            self,
            native::StoreHeartbeatRequest {
                header: self.header(),
                store_id: input.store_id,
                replica_count: input.replica_count,
            },
            store_heartbeat,
            |response: native::StoreHeartbeatResponse| convert::store_heartbeat_ack(&response)
        )
    }

    async fn region_heartbeat(&mut self, region_id: u64) -> RegionHeartbeatStream {
        let (requests, receiver) =
            mpsc::channel::<native::RegionHeartbeatRequest>(HEARTBEAT_BUFFER);
        let response = timed(
            self.inner.region_heartbeat(ReceiverStream::new(receiver)),
            Instant::now() + REQUEST_DEADLINE,
        )
        .await;
        RegionHeartbeatStream {
            requests,
            responses: response,
            cluster_id: self.cluster_id,
            region_id,
        }
    }
}

struct RegionHeartbeatStream {
    requests: mpsc::Sender<native::RegionHeartbeatRequest>,
    responses: Streaming<native::RegionHeartbeatResponse>,
    cluster_id: u64,
    region_id: u64,
}

enum HeartbeatAck {
    Acked,
    Discarded,
}

impl RegionHeartbeatStream {
    async fn exchange(&mut self, input: RegionHeartbeat) -> Result<HeartbeatAck, RemoteRejection> {
        assert_eq!(
            input.region_id, self.region_id,
            "heartbeat input must match its stream region"
        );
        let request = convert::region_heartbeat_request(self.cluster_id, input);
        self.requests
            .send(request)
            .await
            .unwrap_or_else(|_| panic!("region heartbeat request stream is closed"));
        let response = timeout_at(
            Instant::now() + REQUEST_DEADLINE,
            self.responses.message(),
        )
        .await
        .unwrap_or_else(|_| panic!("scheduler request deadline exceeded"))
        .unwrap_or_else(|status| panic!("scheduler region heartbeat failed: {status}"))
        .unwrap_or_else(|| panic!("region heartbeat stream ended before a response"));
        match convert::validate(self.cluster_id, response.header.as_ref()) {
            convert::Envelope::Accepted => Ok(HeartbeatAck::Acked),
            convert::Envelope::Rejected(rejection) => Err(rejection),
            convert::Envelope::ForeignCluster => Ok(HeartbeatAck::Discarded),
        }
    }
}

async fn timed<T>(
    call: impl Future<Output = Result<tonic::Response<T>, Status>>,
    deadline: Instant,
) -> T {
    match timeout_at(deadline, call).await {
        Ok(Ok(response)) => response.into_inner(),
        Ok(Err(status)) => panic!("scheduler rpc failed: {status}"),
        Err(_elapsed) => panic!("scheduler request deadline exceeded"),
    }
}

#[cfg(test)]
#[path = "../tests/unit/scheduler/test_support.rs"]
pub(crate) mod test_support;

#[cfg(test)]
#[path = "../tests/unit/scheduler.rs"]
mod tests;
