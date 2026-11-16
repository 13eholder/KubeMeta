use std::net::SocketAddrV4;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use kubemeta_proto::kubemeta as native;
use kubemeta_proto::kubemeta::scheduler_server::{Scheduler, SchedulerServer};
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::time::Instant;
use tonic::codegen::tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Server as TonicServer;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status, Streaming};

use super::test_support::{SchedulerHarness, scheduler_client};
use super::{Client, RegionHeartbeatEvent, SchedulerError};
use crate::command::{RegionEpoch, RegionHeartbeat, Store, StoreHeartbeat};
use crate::scheduler::BootstrapOutcome;

const CLUSTER: u64 = 41;
const REGION: u64 = 7;

fn invalid_request() -> native::Error {
    native::Error {
        message: String::from("invalid request"),
        kind: Some(native::error::Kind::InvalidRequest(
            native::InvalidRequest { cause: None },
        )),
    }
}

fn already_bootstrapped() -> native::Error {
    native::Error {
        message: String::from("bootstrap already recorded"),
        kind: Some(native::error::Kind::AlreadyBootstrapped(
            native::AlreadyBootstrapped { region_id: REGION },
        )),
    }
}
fn remote_rejection(error: native::Error) -> SchedulerError {
    SchedulerError::from(error)
}
#[test]
fn test_already_bootstrapped_is_recognized() {
    assert!(remote_rejection(already_bootstrapped()).is_already_bootstrapped());
    assert!(!remote_rejection(invalid_request()).is_already_bootstrapped());
}

#[tokio::test]
async fn test_region_heartbeat_full_state_is_accepted_and_recorded() {
    let mut scheduler = SchedulerHarness::reserve_with_peers(CLUSTER, 3).await;
    scheduler.serve().await;
    let mut client = Client::connect(scheduler.endpoint()).await.unwrap();

    let mut stores = Vec::new();
    for index in 0..3u64 {
        let store_id = client.alloc_id(1).await.unwrap().first_id;
        let store = Store {
            store_id,
            client_address: format!("127.0.0.1:254{index}0"),
            peer_address: format!("127.0.0.1:255{index}0"),
        };
        client.put_store(&store).await.unwrap();
        stores.push(store_id);
        if index < 2 {
            assert!(matches!(
                client.bootstrap(store_id).await.unwrap(),
                BootstrapOutcome::Pending
            ));
        }
    }
    let BootstrapOutcome::Ready(region) = client.bootstrap(stores[2]).await.unwrap() else {
        panic!("third store bootstrap must form the region");
    };
    let region_id = region.region_id;
    let peers = region.peers.clone();

    let leader = peers[1];
    let mut session = client.open_region_heartbeat().await.unwrap();
    assert!(
        session
            .try_send(RegionHeartbeat {
                region_id,
                store_id: leader.store_id,
                start_key: Bytes::from_static(b"/registry/"),
                end_key: Bytes::from_static(b"/registry0"),
                peer_id: leader.peer_id,
                epoch: RegionEpoch {
                    version: 1,
                    conf_ver: 1,
                },
                peers: peers.clone(),
                leader_id: Some(leader.peer_id),
                leader_store_id: Some(leader.store_id),
                leader_term: 4,
                watermark: 29,
            })
            .unwrap()
    );
    assert!(matches!(
        session.next_event().await.unwrap(),
        RegionHeartbeatEvent::Accepted { region_id: accepted } if accepted == region_id
    ));
    let route = client
        .get_region(Bytes::from_static(b"/registry/pods"))
        .await
        .unwrap();
    assert_eq!(route.leader, Some(leader));
    assert_eq!(route.leader_term, Some(4));
    scheduler.stop().await;
}

#[tokio::test]
async fn test_bootstrap_multi_peer_roundtrip() {
    let mut scheduler = SchedulerHarness::reserve_with_peers(CLUSTER, 3).await;
    scheduler.serve().await;
    let mut client = Client::connect(scheduler.endpoint()).await.unwrap();

    let mut stores = Vec::new();
    for index in 0..3u64 {
        let store_id = client.alloc_id(1).await.unwrap().first_id;
        let store = Store {
            store_id,
            client_address: format!("127.0.0.1:250{index}0"),
            peer_address: format!("127.0.0.1:251{index}0"),
        };
        client.put_store(&store).await.unwrap();
        stores.push(store_id);
        if index < 2 {
            assert!(matches!(
                client.bootstrap(store_id).await.unwrap(),
                BootstrapOutcome::Pending
            ));
        }
    }
    let mut raw = scheduler_client(scheduler.address());
    let mut registered = raw
        .get_all_stores(native::GetAllStoresRequest {
            header: Some(native::RequestHeader {
                cluster_id: CLUSTER,
            }),
        })
        .await
        .unwrap()
        .into_inner()
        .stores;
    registered.sort_by_key(|store| store.store_id);
    let mut expected_store_ids = stores.clone();
    expected_store_ids.sort_unstable();
    assert_eq!(
        registered
            .iter()
            .map(|store| store.store_id)
            .collect::<Vec<_>>(),
        expected_store_ids
    );

    let BootstrapOutcome::Ready(region) = client.bootstrap(stores[2]).await.unwrap() else {
        panic!("third store bootstrap must form the region");
    };
    let BootstrapOutcome::Ready(repeat) = client.bootstrap(stores[0]).await.unwrap() else {
        panic!("already bootstrapped member must receive ready region");
    };
    assert_eq!(repeat, region);
    let region_id = region.region_id;

    let route = client
        .get_region(Bytes::from_static(b"/registry/pods"))
        .await
        .unwrap();
    assert_eq!(route.region.region_id, region_id);
    assert_eq!(
        route.region.range.start_key,
        Bytes::from_static(b"/registry/")
    );
    assert_eq!(
        route.region.range.end_key,
        Bytes::from_static(b"/registry0")
    );
    assert_eq!(
        route.region.epoch,
        RegionEpoch {
            version: 1,
            conf_ver: 1,
        }
    );
    assert_eq!(route.region.peers, region.peers);
    assert_eq!(route.leader, None);
    assert_eq!(route.leader_term, None);
    let by_id = raw
        .get_region_by_id(native::GetRegionByIdRequest {
            header: Some(native::RequestHeader {
                cluster_id: CLUSTER,
            }),
            region_id,
        })
        .await
        .unwrap()
        .into_inner()
        .route
        .unwrap();
    assert_eq!(crate::command::RegionRoute::from(by_id), route);
    scheduler.stop().await;
}

#[tokio::test]
async fn test_get_stores_return_registered_addresses() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let mut client = Client::connect(scheduler.endpoint()).await.unwrap();
    let mut expected = Vec::new();
    for index in 0..2u64 {
        let store_id = client.alloc_id(1).await.unwrap().first_id;
        let store = Store {
            store_id,
            client_address: format!("127.0.0.1:252{index}0"),
            peer_address: format!("127.0.0.1:253{index}0"),
        };
        client.put_store(&store).await.unwrap();
        expected.push(store);
    }
    for store in expected {
        assert_eq!(client.get_store(store.store_id).await.unwrap(), store);
    }
}

#[tokio::test]
async fn test_get_region_without_bootstrap_record_is_region_not_found() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let mut client = Client::connect(scheduler.endpoint()).await.unwrap();
    let error = client
        .get_region(Bytes::from_static(b"/registry/"))
        .await
        .unwrap_err();
    assert!(error.is_region_not_found());
    scheduler.stop().await;
}

#[derive(Clone, Copy)]
enum FirstPutBehavior {
    TransientUnavailable,
    DeterministicInvalidRequest,
}

struct StubScheduler {
    registered: AtomicBool,
    put_attempts: AtomicUsize,
    first_put: FirstPutBehavior,
    tso_entered: Arc<Notify>,
    tso_release: Arc<Notify>,
}

impl StubScheduler {
    fn new(first_put: FirstPutBehavior) -> Arc<Self> {
        Arc::new(Self {
            registered: AtomicBool::new(false),
            put_attempts: AtomicUsize::new(0),
            first_put,
            tso_entered: Arc::new(Notify::new()),
            tso_release: Arc::new(Notify::new()),
        })
    }

    async fn serve(self: &Arc<Self>) -> (SocketAddrV4, oneshot::Sender<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = match listener.local_addr().unwrap() {
            std::net::SocketAddr::V4(v4) => v4,
            std::net::SocketAddr::V6(_) => unreachable!(),
        };
        let (shutdown, rx) = oneshot::channel();
        let svc = Arc::clone(self);
        tokio::spawn(async move {
            let _ = TonicServer::builder()
                .add_service(SchedulerServer::from_arc(svc))
                .serve_with_incoming_shutdown(TcpIncoming::from(listener), async move {
                    let _ = rx.await;
                })
                .await;
        });
        (addr, shutdown)
    }
}

fn stub_header(error: Option<native::Error>) -> Option<native::ResponseHeader> {
    Some(native::ResponseHeader {
        cluster_id: CLUSTER,
        error,
    })
}

#[tonic::async_trait]
impl Scheduler for StubScheduler {
    type RegionHeartbeatStream = ReceiverStream<Result<native::RegionHeartbeatResponse, Status>>;
    type TsoStream = ReceiverStream<Result<native::TsoResponse, Status>>;

    async fn get_members(
        &self,
        _request: Request<native::GetMembersRequest>,
    ) -> Result<Response<native::GetMembersResponse>, Status> {
        Ok(Response::new(native::GetMembersResponse {
            header: stub_header(None),
            members: Vec::new(),
            leader_member_id: None,
        }))
    }

    async fn bootstrap(
        &self,
        _request: Request<native::BootstrapRequest>,
    ) -> Result<Response<native::BootstrapResponse>, Status> {
        Err(Status::unimplemented("unused in stub"))
    }

    async fn is_bootstrapped(
        &self,
        _request: Request<native::IsBootstrappedRequest>,
    ) -> Result<Response<native::IsBootstrappedResponse>, Status> {
        Err(Status::unimplemented("unused in stub"))
    }

    async fn alloc_id(
        &self,
        _request: Request<native::AllocIdRequest>,
    ) -> Result<Response<native::AllocIdResponse>, Status> {
        Err(Status::unimplemented("unused in stub"))
    }

    async fn put_store(
        &self,
        _request: Request<native::PutStoreRequest>,
    ) -> Result<Response<native::PutStoreResponse>, Status> {
        let attempt = self.put_attempts.fetch_add(1, Ordering::AcqRel) + 1;
        if attempt == 1 {
            return match self.first_put {
                FirstPutBehavior::TransientUnavailable => {
                    Err(Status::unavailable("scheduler restarting"))
                }
                FirstPutBehavior::DeterministicInvalidRequest => {
                    Ok(Response::new(native::PutStoreResponse {
                        header: stub_header(Some(invalid_request())),
                        store: None,
                    }))
                }
            };
        }
        self.registered.store(true, Ordering::Release);
        Ok(Response::new(native::PutStoreResponse {
            header: stub_header(None),
            store: None,
        }))
    }

    async fn get_store(
        &self,
        _request: Request<native::GetStoreRequest>,
    ) -> Result<Response<native::GetStoreResponse>, Status> {
        Err(Status::unimplemented("unused in stub"))
    }

    async fn get_all_stores(
        &self,
        _request: Request<native::GetAllStoresRequest>,
    ) -> Result<Response<native::GetAllStoresResponse>, Status> {
        Err(Status::unimplemented("unused in stub"))
    }

    async fn store_heartbeat(
        &self,
        request: Request<native::StoreHeartbeatRequest>,
    ) -> Result<Response<native::StoreHeartbeatResponse>, Status> {
        let store_id = request.into_inner().store_id;
        if !self.registered.load(Ordering::Acquire) {
            return Ok(Response::new(native::StoreHeartbeatResponse {
                header: stub_header(Some(native::Error {
                    message: format!("store {store_id} not registered"),
                    kind: Some(native::error::Kind::StoreNotFound(native::StoreNotFound {
                        store_id,
                    })),
                })),
                store_state: native::StoreState::Unspecified as i32,
            }));
        }
        Ok(Response::new(native::StoreHeartbeatResponse {
            header: stub_header(None),
            store_state: native::StoreState::Up as i32,
        }))
    }

    async fn region_heartbeat(
        &self,
        _request: Request<Streaming<native::RegionHeartbeatRequest>>,
    ) -> Result<Response<Self::RegionHeartbeatStream>, Status> {
        Err(Status::unimplemented("unused in stub"))
    }

    async fn get_region(
        &self,
        _request: Request<native::GetRegionRequest>,
    ) -> Result<Response<native::GetRegionResponse>, Status> {
        Err(Status::unimplemented("unused in stub"))
    }

    async fn get_region_by_id(
        &self,
        _request: Request<native::GetRegionByIdRequest>,
    ) -> Result<Response<native::GetRegionByIdResponse>, Status> {
        Err(Status::unimplemented("unused in stub"))
    }

    async fn scan_regions(
        &self,
        _request: Request<native::ScanRegionsRequest>,
    ) -> Result<Response<native::ScanRegionsResponse>, Status> {
        Err(Status::unimplemented("unused in stub"))
    }

    async fn tso(
        &self,
        request: Request<Streaming<native::TsoRequest>>,
    ) -> Result<Response<Self::TsoStream>, Status> {
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel(4);
        let entered = Arc::clone(&self.tso_entered);
        let release = Arc::clone(&self.tso_release);
        tokio::spawn(async move {
            while let Ok(Some(_req)) = inbound.message().await {
                entered.notify_waiters();
                release.notified().await;
                let _ = tx
                    .send(Ok(native::TsoResponse {
                        header: stub_header(None),
                        first_revision: 0,
                        count: 0,
                        current_revision: 5,
                    }))
                    .await;
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

#[tokio::test]
async fn test_store_heartbeat_reregister_retry() {
    let stub = StubScheduler::new(FirstPutBehavior::TransientUnavailable);
    let (addr, shutdown) = stub.serve().await;
    let mut client = Client::connect(addr).await.unwrap();
    let store = Store {
        store_id: 1,
        client_address: String::from("127.0.0.1:26100"),
        peer_address: String::from("127.0.0.1:26101"),
    };
    let hb = StoreHeartbeat {
        store_id: 1,
        replica_count: 1,
    };
    let reregistered = client.store_heartbeat(&store, &hb).await.unwrap();
    assert!(reregistered);
    assert_eq!(stub.put_attempts.load(Ordering::Acquire), 2);
    let _ = shutdown.send(());

    let reject_stub = StubScheduler::new(FirstPutBehavior::DeterministicInvalidRequest);
    let (reject_addr, reject_shutdown) = reject_stub.serve().await;
    let mut reject_client = Client::connect(reject_addr).await.unwrap();
    let err = reject_client
        .store_heartbeat(&store, &hb)
        .await
        .unwrap_err();
    assert!(!err.is_transient());
    assert_eq!(reject_stub.put_attempts.load(Ordering::Acquire), 1);
    let _ = reject_shutdown.send(());
}

#[tokio::test]
async fn test_tso_lock_deadline() {
    let stub = StubScheduler::new(FirstPutBehavior::TransientUnavailable);
    let (addr, shutdown) = stub.serve().await;
    let client = Client::connect(addr).await.unwrap();

    let entered = stub.tso_entered.notified();
    let holder_client = client.clone();
    let holder = tokio::spawn(async move {
        holder_client
            .peek_revision(0, Instant::now() + Duration::from_secs(10))
            .await
    });
    entered.await;

    let started = Instant::now();
    let err = client
        .peek_revision(0, started + Duration::from_millis(40))
        .await
        .unwrap_err();
    assert!(err.is_timeout());
    assert!(started.elapsed() < Duration::from_secs(1));

    stub.tso_release.notify_waiters();
    assert_eq!(holder.await.unwrap().unwrap(), 5);
    let _ = shutdown.send(());
}
