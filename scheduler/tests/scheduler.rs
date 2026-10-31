use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use bytes::Bytes;
use kubemeta_proto::kubemeta as native;
use kubemeta_proto::kubemeta::error::Kind as ErrorKind;
use kubemeta_proto::kubemeta::invalid_request::Cause as InvalidCause;
use kubemeta_proto::kubemeta::scheduler_client::SchedulerClient;
use scheduler::{Config, ServeError, StartupError, start};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tonic::codegen::tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Channel, Endpoint};

const CLUSTER: u64 = 11;
const ADVERTISE: &str = "127.0.0.1:2380";
const STORE: u64 = 2;
const REGION: u64 = 3;
const PEER: u64 = 4;
const KEY: &[u8] = b"/registry/pods/default/pod-a";
const CONNECT_DEADLINE: Duration = Duration::from_secs(5);
const SHUTDOWN_DEADLINE: Duration = Duration::from_secs(10);

static DIR_COUNTER: AtomicU32 = AtomicU32::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(tag: &str) -> Self {
        let id = DIR_COUNTER.fetch_add(1, Ordering::SeqCst);
        let path = std::env::temp_dir().join(format!(
            "kubemeta-scheduler-e2e-{}-{id}-{tag}",
            std::process::id()
        ));
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn config(dir: &Path) -> Config {
    config_with_cluster(CLUSTER, dir)
}

fn config_with_cluster(cluster: u64, dir: &Path) -> Config {
    Config::new(
        cluster,
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        ADVERTISE,
        dir.to_path_buf(),
    )
    .unwrap()
}

struct Running {
    address: SocketAddr,
    shutdown: oneshot::Sender<()>,
    task: JoinHandle<Result<(), ServeError>>,
}

impl Running {
    async fn stop(self) -> Result<(), ServeError> {
        let _ = self.shutdown.send(());
        tokio::time::timeout(SHUTDOWN_DEADLINE, self.task)
            .await
            .expect("scheduler must stop within the shutdown deadline")
            .expect("scheduler serve task must not panic")
    }
}

async fn launch(config: Config) -> Running {
    let server = start(config).await.unwrap();
    let address = server.local_addr();
    assert_ne!(address.port(), 0);
    let (shutdown, shutdown_receiver) = oneshot::channel();
    let task = tokio::spawn(server.serve(async move {
        let _ = shutdown_receiver.await;
    }));
    Running {
        address,
        shutdown,
        task,
    }
}

async fn connect_channel(address: SocketAddr) -> Channel {
    let endpoint = Endpoint::from_shared(format!("http://{address}")).unwrap();
    tokio::time::timeout(CONNECT_DEADLINE, async {
        loop {
            match endpoint.connect().await {
                Ok(channel) => break channel,
                Err(_) => tokio::task::yield_now().await,
            }
        }
    })
    .await
    .expect("scheduler endpoint must become connectable before the deadline")
}

struct Client {
    inner: SchedulerClient<Channel>,
}

impl Client {
    async fn connect(address: SocketAddr) -> Self {
        Self {
            inner: SchedulerClient::new(connect_channel(address).await),
        }
    }

    async fn members(&mut self) -> native::GetMembersResponse {
        self.inner
            .get_members(native::GetMembersRequest {})
            .await
            .unwrap()
            .into_inner()
    }

    async fn is_bootstrapped(
        &mut self,
        header: Option<native::RequestHeader>,
    ) -> native::IsBootstrappedResponse {
        self.inner
            .is_bootstrapped(native::IsBootstrappedRequest { header })
            .await
            .unwrap()
            .into_inner()
    }

    async fn bootstrap(&mut self, request: native::BootstrapRequest) -> native::BootstrapResponse {
        self.inner.bootstrap(request).await.unwrap().into_inner()
    }

    async fn alloc_id(&mut self, request: native::AllocIdRequest) -> native::AllocIdResponse {
        self.inner.alloc_id(request).await.unwrap().into_inner()
    }

    async fn put_store(&mut self, request: native::PutStoreRequest) -> native::PutStoreResponse {
        self.inner.put_store(request).await.unwrap().into_inner()
    }

    async fn get_store(&mut self, request: native::GetStoreRequest) -> native::GetStoreResponse {
        self.inner.get_store(request).await.unwrap().into_inner()
    }

    async fn all_stores(
        &mut self,
        header: Option<native::RequestHeader>,
    ) -> native::GetAllStoresResponse {
        self.inner
            .get_all_stores(native::GetAllStoresRequest { header })
            .await
            .unwrap()
            .into_inner()
    }

    async fn store_heartbeat(
        &mut self,
        request: native::StoreHeartbeatRequest,
    ) -> native::StoreHeartbeatResponse {
        self.inner
            .store_heartbeat(request)
            .await
            .unwrap()
            .into_inner()
    }

    async fn region(&mut self, request: native::GetRegionRequest) -> native::GetRegionResponse {
        self.inner.get_region(request).await.unwrap().into_inner()
    }

    async fn region_by_id(
        &mut self,
        request: native::GetRegionByIdRequest,
    ) -> native::GetRegionByIdResponse {
        self.inner
            .get_region_by_id(request)
            .await
            .unwrap()
            .into_inner()
    }

    async fn scan(&mut self, request: native::ScanRegionsRequest) -> native::ScanRegionsResponse {
        self.inner.scan_regions(request).await.unwrap().into_inner()
    }

    async fn heartbeat_stream(
        &mut self,
    ) -> (
        mpsc::Sender<native::RegionHeartbeatRequest>,
        tonic::Streaming<native::RegionHeartbeatResponse>,
    ) {
        let (input, requests) = mpsc::channel(4);
        let responses = self
            .inner
            .region_heartbeat(ReceiverStream::new(requests))
            .await
            .unwrap()
            .into_inner();
        (input, responses)
    }

    async fn tso_stream(
        &mut self,
    ) -> (
        mpsc::Sender<native::TsoRequest>,
        tonic::Streaming<native::TsoResponse>,
    ) {
        let (input, requests) = mpsc::channel(4);
        let responses = self
            .inner
            .tso(ReceiverStream::new(requests))
            .await
            .unwrap()
            .into_inner();
        (input, responses)
    }

    async fn heartbeat(
        &mut self,
        request: native::RegionHeartbeatRequest,
    ) -> native::RegionHeartbeatResponse {
        let (input, mut responses) = self.heartbeat_stream().await;
        input.send(request).await.unwrap();
        drop(input);
        let response = next_heartbeat(&mut responses).await;
        assert!(
            responses.message().await.unwrap().is_none(),
            "region heartbeat ends after the input stream closes"
        );
        response
    }
}

async fn next_heartbeat(
    responses: &mut tonic::Streaming<native::RegionHeartbeatResponse>,
) -> native::RegionHeartbeatResponse {
    responses
        .message()
        .await
        .unwrap()
        .expect("region heartbeat stream ended early")
}

fn cluster_header(cluster: u64) -> Option<native::RequestHeader> {
    Some(native::RequestHeader {
        cluster_id: cluster,
    })
}

fn header() -> Option<native::RequestHeader> {
    cluster_header(CLUSTER)
}

fn store_with(store_id: u64, client_address: &str, peer_address: &str) -> native::Store {
    native::Store {
        store_id,
        client_address: client_address.to_owned(),
        peer_address: peer_address.to_owned(),
    }
}

fn store_record(store_id: u64) -> native::Store {
    store_with(
        store_id,
        &format!("10.0.0.{store_id}:2379"),
        &format!("10.0.0.{store_id}:2380"),
    )
}

fn peer_record(peer_id: u64, store_id: u64) -> native::Peer {
    native::Peer { peer_id, store_id }
}

fn region_record(region_id: u64, peer_id: u64, store_id: u64) -> native::Region {
    native::Region {
        region_id,
        range: Some(native::Interval {
            start_key: Bytes::from_static(b"/registry/"),
            end_key: Bytes::from_static(b"/registry0"),
        }),
        epoch: Some(native::RegionEpoch {
            version: 1,
            conf_ver: 1,
        }),
        peers: vec![peer_record(peer_id, store_id)],
    }
}

fn alloc_request(count: u32) -> native::AllocIdRequest {
    native::AllocIdRequest {
        header: header(),
        count,
    }
}

fn put_store_request(store: native::Store) -> native::PutStoreRequest {
    native::PutStoreRequest {
        header: header(),
        store: Some(store),
    }
}

fn get_store_request(store_id: u64) -> native::GetStoreRequest {
    native::GetStoreRequest {
        header: header(),
        store_id,
    }
}

fn store_heartbeat_request(
    store_id: u64,
    capacity_bytes: u64,
    available_bytes: u64,
    replica_count: u32,
) -> native::StoreHeartbeatRequest {
    native::StoreHeartbeatRequest {
        header: header(),
        store_id,
        capacity_bytes,
        available_bytes,
        replica_count,
    }
}

fn region_request(key: &[u8]) -> native::GetRegionRequest {
    native::GetRegionRequest {
        header: header(),
        key: Bytes::copy_from_slice(key),
    }
}

fn region_by_id_request(region_id: u64) -> native::GetRegionByIdRequest {
    native::GetRegionByIdRequest {
        header: header(),
        region_id,
    }
}

fn scan_request(
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    limit: u32,
) -> native::ScanRegionsRequest {
    native::ScanRegionsRequest {
        header: header(),
        start_key: start.map(Bytes::copy_from_slice),
        end_key: end.map(Bytes::copy_from_slice),
        limit,
    }
}

fn bootstrap_request(store_id: u64, region_id: u64, peer_id: u64) -> native::BootstrapRequest {
    native::BootstrapRequest {
        header: header(),
        region: Some(region_record(region_id, peer_id, store_id)),
        store_id,
    }
}

fn heartbeat_request(leader_term: u64) -> native::RegionHeartbeatRequest {
    native::RegionHeartbeatRequest {
        header: header(),
        region: Some(region_record(REGION, PEER, STORE)),
        leader: Some(peer_record(PEER, STORE)),
        leader_term,
        watermark: 0,
        compact_revision: 0,
        leader_last_log_index: Some(leader_term),
        progress: vec![native::PeerProgress {
            peer_id: PEER,
            matched_index: Some(leader_term),
        }],
    }
}

fn tso_peek() -> native::TsoRequest {
    native::TsoRequest {
        header: header(),
        count: 0,
        peek: true,
        min_revision: 0,
    }
}

async fn next_tso(responses: &mut tonic::Streaming<native::TsoResponse>) -> native::TsoResponse {
    tokio::time::timeout(Duration::from_secs(3), responses.message())
        .await
        .expect("tso response arrives within 3s")
        .expect("tso stream io must not fail")
        .expect("tso stream stays open")
}

fn success(header: Option<native::ResponseHeader>) -> native::ResponseHeader {
    let header = header.expect("responses carry a response header");
    assert_eq!(header.cluster_id, CLUSTER);
    assert!(header.error.is_none(), "{:?}", header.error);
    header
}

fn failure(header: Option<native::ResponseHeader>) -> native::Error {
    let header = header.expect("error responses carry a response header");
    assert_eq!(header.cluster_id, CLUSTER);
    header.error.expect("error responses carry an error")
}

fn error_of(header: &Option<native::ResponseHeader>) -> Option<native::Error> {
    let header = header.as_ref().expect("responses carry a response header");
    assert_eq!(header.cluster_id, CLUSTER);
    header.error.clone()
}

fn error_kind(error: &native::Error) -> &ErrorKind {
    error.kind.as_ref().expect("error envelope carries a kind")
}

fn argument_field(error: &native::Error) -> String {
    match error_kind(error) {
        ErrorKind::InvalidRequest(request) => {
            match request
                .cause
                .as_ref()
                .expect("invalid request carries a cause")
            {
                InvalidCause::Argument(argument) => argument.field.clone(),
                other => panic!("expected an invalid argument, got {other:?}"),
            }
        }
        other => panic!("expected an invalid request, got {other:?}"),
    }
}

fn cluster_mismatch(error: &native::Error) -> (u64, u64) {
    match error_kind(error) {
        ErrorKind::InvalidRequest(request) => {
            match request
                .cause
                .as_ref()
                .expect("invalid request carries a cause")
            {
                InvalidCause::ClusterIdMismatch(mismatch) => {
                    (mismatch.expected_cluster_id, mismatch.actual_cluster_id)
                }
                other => panic!("expected a cluster id mismatch, got {other:?}"),
            }
        }
        other => panic!("expected an invalid request, got {other:?}"),
    }
}

fn store_not_found(error: &native::Error) -> u64 {
    match error_kind(error) {
        ErrorKind::StoreNotFound(not_found) => not_found.store_id,
        other => panic!("expected a store not found error, got {other:?}"),
    }
}

fn region_not_found(error: &native::Error) -> u64 {
    match error_kind(error) {
        ErrorKind::RegionNotFound(not_found) => not_found.region_id,
        other => panic!("expected a region not found error, got {other:?}"),
    }
}

fn address_occupied(error: &native::Error) -> (String, u64) {
    match error_kind(error) {
        ErrorKind::AddressOccupied(occupied) => (occupied.address.clone(), occupied.owner_store_id),
        other => panic!("expected an address occupied error, got {other:?}"),
    }
}

fn already_bootstrapped(error: &native::Error) -> (u64, u64, u64) {
    match error_kind(error) {
        ErrorKind::AlreadyBootstrapped(winner) => {
            (winner.store_id, winner.region_id, winner.peer_id)
        }
        other => panic!("expected an already bootstrapped error, got {other:?}"),
    }
}

fn epoch_mismatch(error: &native::Error) -> (u64, (u64, u64), (u64, u64)) {
    match error_kind(error) {
        ErrorKind::EpochMismatch(mismatch) => {
            let requested = mismatch
                .requested_epoch
                .as_ref()
                .expect("epoch mismatch carries the requested epoch");
            let current = mismatch
                .current_epoch
                .as_ref()
                .expect("epoch mismatch carries the current epoch");
            (
                mismatch.region_id,
                (requested.version, requested.conf_ver),
                (current.version, current.conf_ver),
            )
        }
        other => panic!("expected an epoch mismatch error, got {other:?}"),
    }
}

async fn bootstrapped(client: &mut Client) {
    let response = client.alloc_id(alloc_request(4)).await;
    success(response.header);
    assert_eq!((response.first_id, response.count), (1, 4));
    let response = client
        .put_store(put_store_request(store_record(STORE)))
        .await;
    success(response.header);
    let response = client
        .bootstrap(bootstrap_request(STORE, REGION, PEER))
        .await;
    success(response.header);
}

#[tokio::test]
async fn test_members_and_bootstrap_flag() {
    let dir = TempDir::new("members");
    let running = launch(config(dir.path())).await;
    let mut client = Client::connect(running.address).await;

    let response = client.members().await;
    success(response.header.clone());
    assert_eq!(
        response.members,
        vec![native::SchedulerMember {
            id: 1,
            address: ADVERTISE.to_owned(),
        }]
    );
    assert_eq!(response.leader_member_id, Some(1));

    let response = client.is_bootstrapped(header()).await;
    success(response.header);
    assert!(!response.bootstrapped);

    let response = client.is_bootstrapped(cluster_header(CLUSTER + 1)).await;
    assert_eq!(
        cluster_mismatch(&failure(response.header)),
        (CLUSTER, CLUSTER + 1)
    );
    assert!(!response.bootstrapped);

    let response = client.is_bootstrapped(None).await;
    assert_eq!(argument_field(&failure(response.header)), "header");

    running.stop().await.unwrap();
}

#[tokio::test]
async fn test_alloc_id_ranges() {
    let dir = TempDir::new("alloc-ranges");
    let running = launch(config(dir.path())).await;
    let mut client = Client::connect(running.address).await;

    let response = client.alloc_id(alloc_request(1)).await;
    success(response.header);
    assert_eq!((response.first_id, response.count), (1, 1));

    let response = client.alloc_id(alloc_request(1)).await;
    success(response.header);
    assert_eq!((response.first_id, response.count), (2, 1));

    let response = client.alloc_id(alloc_request(3)).await;
    success(response.header);
    assert_eq!((response.first_id, response.count), (3, 3));

    let response = client.alloc_id(alloc_request(0)).await;
    assert_eq!(argument_field(&failure(response.header)), "count");
    assert_eq!((response.first_id, response.count), (0, 0));

    let response = client.alloc_id(alloc_request(10_001)).await;
    assert_eq!(argument_field(&failure(response.header)), "count");
    assert_eq!((response.first_id, response.count), (0, 0));

    let response = client
        .alloc_id(native::AllocIdRequest {
            header: cluster_header(CLUSTER + 1),
            count: 1,
        })
        .await;
    assert_eq!(
        cluster_mismatch(&failure(response.header)),
        (CLUSTER, CLUSTER + 1)
    );

    let response = client
        .alloc_id(native::AllocIdRequest {
            header: None,
            count: 1,
        })
        .await;
    assert_eq!(argument_field(&failure(response.header)), "header");

    let response = client.alloc_id(alloc_request(1)).await;
    success(response.header);
    assert_eq!((response.first_id, response.count), (6, 1));

    running.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_alloc_id_concurrent() {
    let dir = TempDir::new("alloc-concurrent");
    let running = launch(config(dir.path())).await;

    let mut tasks = Vec::new();
    for count in 1..=16u32 {
        let address = running.address;
        tasks.push(tokio::spawn(async move {
            let mut client = Client::connect(address).await;
            let response = client.alloc_id(alloc_request(count)).await;
            success(response.header);
            (response.first_id, response.count)
        }));
    }
    let mut ranges = Vec::new();
    for task in tasks {
        ranges.push(task.await.unwrap());
    }
    ranges.sort_unstable();

    let mut next = 1;
    for (first, count) in &ranges {
        assert_eq!(
            *first, next,
            "allocated ranges must not overlap or leave holes"
        );
        next += u64::from(*count);
    }
    let total: u32 = (1..=16u32).sum();
    assert_eq!(next, 1 + u64::from(total));

    running.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_lifecycle() {
    let dir = TempDir::new("store-lifecycle");
    let running = launch(config(dir.path())).await;
    let mut client = Client::connect(running.address).await;

    let response = client.alloc_id(alloc_request(4)).await;
    success(response.header);
    assert_eq!((response.first_id, response.count), (1, 4));

    let response = client
        .put_store(put_store_request(store_record(STORE)))
        .await;
    success(response.header);
    assert_eq!(response.store, Some(store_record(STORE)));

    let response = client.get_store(get_store_request(STORE)).await;
    success(response.header);
    assert_eq!(response.store, Some(store_record(STORE)));

    let response = client.all_stores(header()).await;
    success(response.header);
    assert_eq!(response.stores, vec![store_record(STORE)]);

    let response = client
        .put_store(put_store_request(store_record(STORE)))
        .await;
    success(response.header);
    assert_eq!(response.store, Some(store_record(STORE)));
    let response = client.all_stores(header()).await;
    success(response.header);
    assert_eq!(response.stores, vec![store_record(STORE)]);

    let relocated = store_with(STORE, "10.0.0.20:2379", "10.0.0.20:2380");
    let response = client.put_store(put_store_request(relocated.clone())).await;
    success(response.header);
    assert_eq!(response.store, Some(relocated.clone()));
    let response = client.get_store(get_store_request(STORE)).await;
    success(response.header);
    assert_eq!(response.store, Some(relocated.clone()));

    let vacated = store_with(3, "10.0.0.2:2379", "10.0.0.2:2380");
    let response = client.put_store(put_store_request(vacated.clone())).await;
    success(response.header);
    assert_eq!(response.store, Some(vacated.clone()));

    let response = client
        .put_store(put_store_request(store_with(
            4,
            "10.0.0.20:2379",
            "10.0.0.4:2380",
        )))
        .await;
    assert_eq!(
        address_occupied(&failure(response.header)),
        ("10.0.0.20:2379".to_owned(), STORE)
    );

    let response = client
        .put_store(put_store_request(store_with(
            4,
            "10.0.0.4:2379",
            "10.0.0.2:2379",
        )))
        .await;
    assert_eq!(
        address_occupied(&failure(response.header)),
        ("10.0.0.2:2379".to_owned(), 3)
    );

    let response = client
        .put_store(put_store_request(store_with(
            4,
            "10.0.0.4:2379",
            "10.0.0.4:2379",
        )))
        .await;
    assert_eq!(argument_field(&failure(response.header)), "client_address");

    let response = client.put_store(put_store_request(store_record(9))).await;
    assert_eq!(argument_field(&failure(response.header)), "id");

    let response = client.put_store(put_store_request(store_record(0))).await;
    assert_eq!(argument_field(&failure(response.header)), "store.store_id");

    let response = client
        .put_store(native::PutStoreRequest {
            header: header(),
            store: None,
        })
        .await;
    assert_eq!(argument_field(&failure(response.header)), "store");

    let response = client
        .put_store(native::PutStoreRequest {
            header: cluster_header(CLUSTER + 1),
            store: Some(store_record(4)),
        })
        .await;
    assert_eq!(
        cluster_mismatch(&failure(response.header)),
        (CLUSTER, CLUSTER + 1)
    );

    let response = client.get_store(get_store_request(9)).await;
    assert_eq!(store_not_found(&failure(response.header)), 9);

    let response = client.get_store(get_store_request(0)).await;
    assert_eq!(argument_field(&failure(response.header)), "store_id");

    let response = client.all_stores(header()).await;
    success(response.header);
    assert_eq!(response.stores, vec![relocated, vacated]);

    running.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_heartbeat() {
    let dir = TempDir::new("store-heartbeat");
    let running = launch(config(dir.path())).await;
    let mut client = Client::connect(running.address).await;

    let response = client
        .store_heartbeat(store_heartbeat_request(3, 100, 40, 2))
        .await;
    assert_eq!(store_not_found(&failure(response.header)), 3);

    let response = client.alloc_id(alloc_request(3)).await;
    success(response.header);
    let response = client.put_store(put_store_request(store_record(3))).await;
    success(response.header);

    let response = client
        .store_heartbeat(store_heartbeat_request(3, 100, 40, 2))
        .await;
    success(response.header);
    assert_eq!(response.store_state, native::StoreState::Up as i32);
    assert!(response.scheduler_time_unix_ms > 0);

    let response = client
        .store_heartbeat(store_heartbeat_request(3, 100, 200, 2))
        .await;
    success(response.header);
    assert_eq!(response.store_state, native::StoreState::Up as i32);
    assert!(response.scheduler_time_unix_ms > 0);

    let response = client
        .store_heartbeat(store_heartbeat_request(0, 100, 40, 2))
        .await;
    assert_eq!(argument_field(&failure(response.header)), "store_id");

    let response = client
        .store_heartbeat(store_heartbeat_request(9, 100, 40, 2))
        .await;
    assert_eq!(store_not_found(&failure(response.header)), 9);

    let response = client.all_stores(header()).await;
    success(response.header);
    assert_eq!(response.stores, vec![store_record(3)]);

    running.stop().await.unwrap();
}

#[tokio::test]
async fn test_bootstrap_queries() {
    let dir = TempDir::new("bootstrap-queries");
    let running = launch(config(dir.path())).await;
    let mut client = Client::connect(running.address).await;

    bootstrapped(&mut client).await;

    let response = client.is_bootstrapped(header()).await;
    success(response.header);
    assert!(response.bootstrapped);

    let response = client.region(region_request(KEY)).await;
    success(response.header);
    let route = response.route.expect("bootstrapped region is routable");
    assert_eq!(route.region, Some(region_record(REGION, PEER, STORE)));
    assert_eq!(route.leader, None);
    assert_eq!(route.leader_term, None);

    let response = client.region(region_request(b"/registry/")).await;
    success(response.header);
    assert!(response.route.is_some());

    let response = client.region(region_request(b"/registry0")).await;
    assert_eq!(region_not_found(&failure(response.header)), 0);
    assert!(response.route.is_none());

    let response = client.region(region_request(b"/a")).await;
    assert_eq!(region_not_found(&failure(response.header)), 0);

    let response = client.region(region_request(b"")).await;
    assert_eq!(argument_field(&failure(response.header)), "key");

    let response = client.region_by_id(region_by_id_request(REGION)).await;
    success(response.header);
    let route = response.route.expect("bootstrapped region is routable");
    assert_eq!(route.region, Some(region_record(REGION, PEER, STORE)));
    assert_eq!(route.leader, None);

    let response = client.region_by_id(region_by_id_request(9)).await;
    assert_eq!(region_not_found(&failure(response.header)), 9);

    let response = client.region_by_id(region_by_id_request(0)).await;
    assert_eq!(argument_field(&failure(response.header)), "region_id");

    let response = client.scan(scan_request(None, None, 10)).await;
    success(response.header);
    assert_eq!(response.routes.len(), 1);
    assert_eq!(
        response.routes[0].region,
        Some(region_record(REGION, PEER, STORE))
    );
    assert!(!response.more);

    let response = client
        .scan(scan_request(Some(b"/registry/a"), Some(b"/registry/z"), 10))
        .await;
    success(response.header);
    assert_eq!(response.routes.len(), 1);

    let response = client
        .scan(scan_request(Some(b"/other"), Some(b"/other2"), 10))
        .await;
    success(response.header);
    assert!(response.routes.is_empty());
    assert!(!response.more);

    let response = client.scan(scan_request(None, None, 0)).await;
    assert_eq!(argument_field(&failure(response.header)), "limit");

    let response = client.scan(scan_request(None, None, 10_001)).await;
    assert_eq!(argument_field(&failure(response.header)), "limit");

    let response = client
        .scan(scan_request(Some(b"/registry/z"), Some(b"/registry/a"), 10))
        .await;
    assert_eq!(argument_field(&failure(response.header)), "end");

    let response = client
        .scan(native::ScanRegionsRequest {
            header: cluster_header(CLUSTER + 1),
            start_key: None,
            end_key: None,
            limit: 1,
        })
        .await;
    assert_eq!(
        cluster_mismatch(&failure(response.header)),
        (CLUSTER, CLUSTER + 1)
    );

    running.stop().await.unwrap();
}

#[tokio::test]
async fn test_bootstrap_idempotent_and_conflict() {
    let dir = TempDir::new("bootstrap-idempotent");
    let running = launch(config(dir.path())).await;
    let mut client = Client::connect(running.address).await;

    let response = client.alloc_id(alloc_request(10)).await;
    success(response.header);
    assert_eq!((response.first_id, response.count), (1, 10));
    let response = client
        .put_store(put_store_request(store_record(STORE)))
        .await;
    success(response.header);

    let response = client
        .bootstrap(bootstrap_request(STORE, REGION, PEER))
        .await;
    success(response.header);
    let response = client
        .bootstrap(bootstrap_request(STORE, REGION, PEER))
        .await;
    success(response.header);

    let response = client.bootstrap(bootstrap_request(STORE, 5, 6)).await;
    assert_eq!(
        already_bootstrapped(&failure(response.header)),
        (STORE, REGION, PEER)
    );

    let response = client.bootstrap(bootstrap_request(7, 5, 6)).await;
    assert_eq!(store_not_found(&failure(response.header)), 7);

    let mut wrong_range = bootstrap_request(STORE, 5, 6);
    wrong_range.region.as_mut().unwrap().range = Some(native::Interval {
        start_key: Bytes::from_static(b"/other/"),
        end_key: Bytes::from_static(b"/other0"),
    });
    let response = client.bootstrap(wrong_range).await;
    assert_eq!(argument_field(&failure(response.header)), "region");

    let mut wrong_epoch = bootstrap_request(STORE, 5, 6);
    wrong_epoch.region.as_mut().unwrap().epoch = Some(native::RegionEpoch {
        version: 2,
        conf_ver: 1,
    });
    let response = client.bootstrap(wrong_epoch).await;
    assert_eq!(argument_field(&failure(response.header)), "region.epoch");

    let mut wrong_peer = bootstrap_request(STORE, 5, 6);
    wrong_peer.region.as_mut().unwrap().peers[0].store_id = 9;
    let response = client.bootstrap(wrong_peer).await;
    assert_eq!(argument_field(&failure(response.header)), "region.peers");

    let response = client.bootstrap(bootstrap_request(STORE, 32, 6)).await;
    assert_eq!(argument_field(&failure(response.header)), "id");

    let response = client
        .bootstrap(native::BootstrapRequest {
            header: header(),
            region: None,
            store_id: STORE,
        })
        .await;
    assert_eq!(argument_field(&failure(response.header)), "region");

    let response = client
        .bootstrap(native::BootstrapRequest {
            header: cluster_header(CLUSTER + 1),
            region: Some(region_record(REGION, PEER, STORE)),
            store_id: STORE,
        })
        .await;
    assert_eq!(
        cluster_mismatch(&failure(response.header)),
        (CLUSTER, CLUSTER + 1)
    );

    running.stop().await.unwrap();
}

#[tokio::test]
async fn test_region_heartbeat_order_and_monotonicity() {
    let dir = TempDir::new("heartbeat-order");
    let running = launch(config(dir.path())).await;
    let mut client = Client::connect(running.address).await;
    bootstrapped(&mut client).await;

    let (input, mut responses) = client.heartbeat_stream().await;

    input.send(heartbeat_request(3)).await.unwrap();
    input.send(heartbeat_request(2)).await.unwrap();
    input
        .send(native::RegionHeartbeatRequest {
            header: header(),
            region: Some(region_record(9, PEER, STORE)),
            leader: Some(peer_record(PEER, STORE)),
            leader_term: 1,
            watermark: 0,
            compact_revision: 0,
            leader_last_log_index: None,
            progress: Vec::new(),
        })
        .await
        .unwrap();
    let mut mismatched = heartbeat_request(1);
    mismatched.header = cluster_header(CLUSTER + 1);
    input.send(mismatched).await.unwrap();
    let mut stale_epoch = heartbeat_request(1);
    stale_epoch.region.as_mut().unwrap().epoch = Some(native::RegionEpoch {
        version: 2,
        conf_ver: 1,
    });
    input.send(stale_epoch).await.unwrap();
    drop(input);

    let first = next_heartbeat(&mut responses).await;
    success(first.header);
    assert_eq!(first.region_id, REGION);

    let second = next_heartbeat(&mut responses).await;
    success(second.header);
    assert_eq!(second.region_id, REGION);

    let third = next_heartbeat(&mut responses).await;
    assert_eq!(third.region_id, 0);
    assert_eq!(region_not_found(&failure(third.header)), 9);

    let fourth = next_heartbeat(&mut responses).await;
    assert_eq!(fourth.region_id, 0);
    assert_eq!(
        cluster_mismatch(&failure(fourth.header)),
        (CLUSTER, CLUSTER + 1)
    );

    let fifth = next_heartbeat(&mut responses).await;
    assert_eq!(fifth.region_id, 0);
    assert_eq!(epoch_mismatch(&failure(fifth.header)), (0, (2, 1), (1, 1)));

    assert!(responses.message().await.unwrap().is_none());

    let response = client.region_by_id(region_by_id_request(REGION)).await;
    success(response.header);
    let route = response.route.unwrap();
    assert_eq!(route.leader, Some(peer_record(PEER, STORE)));
    assert_eq!(route.leader_term, Some(3));

    running.stop().await.unwrap();
}

#[tokio::test]
async fn test_region_heartbeat_backpressure() {
    let dir = TempDir::new("heartbeat-backpressure");
    let running = launch(config(dir.path())).await;
    let mut client = Client::connect(running.address).await;
    bootstrapped(&mut client).await;

    let (input, mut responses) = client.heartbeat_stream().await;
    for term in 1..=32 {
        input.send(heartbeat_request(term)).await.unwrap();
    }
    for _ in 1..=32 {
        let response = next_heartbeat(&mut responses).await;
        success(response.header);
        assert_eq!(response.region_id, REGION);
    }
    for term in 33..=64 {
        input.send(heartbeat_request(term)).await.unwrap();
        let response = next_heartbeat(&mut responses).await;
        success(response.header);
        assert_eq!(response.region_id, REGION);
    }
    drop(input);
    assert!(responses.message().await.unwrap().is_none());

    let response = client.region_by_id(region_by_id_request(REGION)).await;
    success(response.header);
    assert_eq!(response.route.unwrap().leader_term, Some(64));

    running.stop().await.unwrap();
}

#[tokio::test]
async fn test_region_heartbeat_disconnect() {
    let dir = TempDir::new("heartbeat-disconnect");
    let running = launch(config(dir.path())).await;
    let mut client = Client::connect(running.address).await;
    bootstrapped(&mut client).await;

    let (input, mut responses) = client.heartbeat_stream().await;
    for term in 1..=3 {
        input.send(heartbeat_request(term)).await.unwrap();
    }
    let response = next_heartbeat(&mut responses).await;
    success(response.header);
    drop(responses);
    drop(input);

    let (input, mut responses) = client.heartbeat_stream().await;
    input.send(heartbeat_request(1)).await.unwrap();
    drop(input);
    let response = next_heartbeat(&mut responses).await;
    success(response.header);
    assert_eq!(response.region_id, REGION);
    assert!(responses.message().await.unwrap().is_none());

    let response = client.members().await;
    success(response.header);

    running.stop().await.unwrap();
}

#[tokio::test]
async fn test_two_phase_lifecycle() {
    let dir = TempDir::new("two-phase");
    let server = start(config(dir.path())).await.unwrap();
    let address = server.local_addr();
    assert_ne!(address.port(), 0);
    assert!(tokio::net::TcpStream::connect(address).await.is_err());

    let (shutdown, shutdown_receiver) = oneshot::channel();
    let task = tokio::spawn(server.serve(async move {
        let _ = shutdown_receiver.await;
    }));

    let mut client = Client::connect(address).await;
    let response = client.members().await;
    success(response.header);
    drop(client);

    let _ = shutdown.send(());
    tokio::time::timeout(SHUTDOWN_DEADLINE, task)
        .await
        .expect("scheduler must stop within the shutdown deadline")
        .expect("scheduler serve task must not panic")
        .unwrap();

    let rebound = tokio::net::TcpListener::bind(address).await.unwrap();
    assert_eq!(rebound.local_addr().unwrap(), address);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_shutdown_completes_with_open_streams() {
    let dir = TempDir::new("shutdown-streams");
    let running = launch(config(dir.path())).await;
    let mut client = Client::connect(running.address).await;

    let (tso_input, mut tso_responses) = client.tso_stream().await;
    tso_input.send(tso_peek()).await.unwrap();
    success(next_tso(&mut tso_responses).await.header);
    let (_heartbeat_input, mut heartbeat_responses) = client.heartbeat_stream().await;

    let Running {
        address: _,
        shutdown,
        task,
    } = running;
    let _ = shutdown.send(());
    tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .expect("serve completes while long streams are open")
        .expect("scheduler serve task must not panic")
        .expect("serve must succeed");

    assert!(
        matches!(tso_responses.message().await, Ok(None)),
        "tso stream ends after shutdown"
    );
    assert!(
        matches!(heartbeat_responses.message().await, Ok(None)),
        "region heartbeat stream ends after shutdown"
    );
}

#[tokio::test]
async fn test_restart_recovery() {
    let dir = TempDir::new("restart-recovery");

    let running = launch(config(dir.path())).await;
    let mut client = Client::connect(running.address).await;
    bootstrapped(&mut client).await;
    let response = client
        .store_heartbeat(store_heartbeat_request(STORE, 100, 40, 3))
        .await;
    success(response.header);
    let response = client.heartbeat(heartbeat_request(5)).await;
    success(response.header);
    let response = client.region(region_request(KEY)).await;
    success(response.header);
    let route = response.route.unwrap();
    assert_eq!(route.leader, Some(peer_record(PEER, STORE)));
    assert_eq!(route.leader_term, Some(5));
    drop(client);
    running.stop().await.unwrap();

    let running = launch(config(dir.path())).await;
    let mut client = Client::connect(running.address).await;

    let response = client.members().await;
    success(response.header);
    assert_eq!(response.members[0].address, ADVERTISE);

    let response = client.all_stores(header()).await;
    success(response.header);
    assert!(response.stores.is_empty());
    let response = client
        .get_store(native::GetStoreRequest {
            header: header(),
            store_id: STORE,
        })
        .await;
    assert!(
        matches!(failure(response.header).kind, Some(ErrorKind::StoreNotFound(error)) if error.store_id == STORE)
    );

    let response = client.is_bootstrapped(header()).await;
    success(response.header);
    assert!(response.bootstrapped);

    let response = client.region(region_request(KEY)).await;
    success(response.header);
    let route = response.route.expect("bootstrap region is restored");
    assert_eq!(route.region, Some(region_record(REGION, PEER, STORE)));
    assert_eq!(route.leader, None);
    assert_eq!(route.leader_term, None);

    let response = client.alloc_id(alloc_request(1)).await;
    success(response.header);
    assert_eq!((response.first_id, response.count), (5, 1));

    let response = client.heartbeat(heartbeat_request(1)).await;
    success(response.header);
    let response = client.region_by_id(region_by_id_request(REGION)).await;
    success(response.header);
    let route = response.route.unwrap();
    assert_eq!(route.leader, Some(peer_record(PEER, STORE)));
    assert_eq!(route.leader_term, Some(1));
    let response = client
        .put_store(native::PutStoreRequest {
            header: header(),
            store: Some(store_record(STORE)),
        })
        .await;
    success(response.header);
    let response = client
        .get_store(native::GetStoreRequest {
            header: header(),
            store_id: STORE,
        })
        .await;
    success(response.header);
    assert_eq!(response.store, Some(store_record(STORE)));

    running.stop().await.unwrap();
}

const N3_REGION: u64 = 5;
const N3_LEADER: u64 = 7;

fn n3_peers() -> Vec<native::Peer> {
    vec![
        peer_record(6, 2),
        peer_record(N3_LEADER, 3),
        peer_record(8, 4),
    ]
}

fn n3_region() -> native::Region {
    native::Region {
        region_id: N3_REGION,
        range: Some(native::Interval {
            start_key: Bytes::from_static(b"/registry/"),
            end_key: Bytes::from_static(b"/registry0"),
        }),
        epoch: Some(native::RegionEpoch {
            version: 1,
            conf_ver: 1,
        }),
        peers: n3_peers(),
    }
}

fn n3_bootstrap_request() -> native::BootstrapRequest {
    native::BootstrapRequest {
        header: header(),
        region: Some(n3_region()),
        store_id: 2,
    }
}

fn n3_heartbeat_request(term: u64) -> native::RegionHeartbeatRequest {
    native::RegionHeartbeatRequest {
        header: header(),
        region: Some(n3_region()),
        leader: Some(peer_record(N3_LEADER, 3)),
        leader_term: term,
        watermark: i64::try_from(term).unwrap(),
        compact_revision: 0,
        leader_last_log_index: Some(term),
        progress: vec![
            native::PeerProgress {
                peer_id: 6,
                matched_index: Some(term.saturating_sub(1)),
            },
            native::PeerProgress {
                peer_id: 8,
                matched_index: Some(term.saturating_sub(1)),
            },
        ],
    }
}

async fn bootstrapped_n3(client: &mut Client) {
    let response = client.alloc_id(alloc_request(8)).await;
    success(response.header);
    assert_eq!((response.first_id, response.count), (1, 8));
    for store in [2u64, 3, 4] {
        let response = client
            .put_store(put_store_request(store_record(store)))
            .await;
        success(response.header);
    }
    let response = client.bootstrap(n3_bootstrap_request()).await;
    success(response.header);
}

#[tokio::test]
async fn test_bootstrap_n3_and_restart_recovery() {
    let dir = TempDir::new("bootstrap-n3-recovery");
    let running = launch(config(dir.path())).await;
    let mut client = Client::connect(running.address).await;

    bootstrapped_n3(&mut client).await;

    let response = client.is_bootstrapped(header()).await;
    success(response.header);
    assert!(response.bootstrapped);

    let response = client.region(region_request(KEY)).await;
    success(response.header);
    let route = response.route.unwrap();
    assert_eq!(route.region, Some(n3_region()));
    assert_eq!(route.leader, None);

    let response = client.region_by_id(region_by_id_request(N3_REGION)).await;
    success(response.header);
    assert_eq!(response.route.unwrap().region, Some(n3_region()));

    let response = client.heartbeat(n3_heartbeat_request(2)).await;
    success(response.header);
    assert_eq!(response.region_id, N3_REGION);
    let response = client.region(region_request(KEY)).await;
    success(response.header);
    let route = response.route.unwrap();
    assert_eq!(route.leader, Some(peer_record(N3_LEADER, 3)));
    assert_eq!(route.leader_term, Some(2));

    let response = client.bootstrap(bootstrap_request(2, 3, 4)).await;
    assert_eq!(
        already_bootstrapped(&failure(response.header)),
        (2, N3_REGION, 6)
    );
    let response = client.region_by_id(region_by_id_request(N3_REGION)).await;
    success(response.header);
    assert_eq!(response.route.unwrap().region, Some(n3_region()));

    let response = client.bootstrap(bootstrap_request(16, 9, 10)).await;
    assert_eq!(argument_field(&failure(response.header)), "id");

    drop(client);
    running.stop().await.unwrap();

    let running = launch(config(dir.path())).await;
    let mut client = Client::connect(running.address).await;

    let response = client.all_stores(header()).await;
    success(response.header);
    assert!(response.stores.is_empty());
    for id in [2, 3, 4] {
        let response = client
            .get_store(native::GetStoreRequest {
                header: header(),
                store_id: id,
            })
            .await;
        assert!(
            matches!(failure(response.header).kind, Some(ErrorKind::StoreNotFound(error)) if error.store_id == id)
        );
    }
    let response = client.is_bootstrapped(header()).await;
    success(response.header);
    assert!(response.bootstrapped);
    let response = client.region(region_request(KEY)).await;
    success(response.header);
    let route = response.route.unwrap();
    assert_eq!(route.region, Some(n3_region()));
    assert_eq!(route.leader, None);

    let response = client.alloc_id(alloc_request(1)).await;
    success(response.header);
    assert_eq!((response.first_id, response.count), (9, 1));

    let mut reordered = n3_heartbeat_request(1);
    reordered.region.as_mut().unwrap().peers.reverse();
    let response = client.heartbeat(reordered).await;
    success(response.header);
    assert_eq!(response.region_id, N3_REGION);
    let response = client.region_by_id(region_by_id_request(N3_REGION)).await;
    success(response.header);
    assert_eq!(
        response.route.unwrap().leader,
        Some(peer_record(N3_LEADER, 3))
    );
    for id in [2, 3, 4] {
        let response = client
            .put_store(native::PutStoreRequest {
                header: header(),
                store: Some(store_record(id)),
            })
            .await;
        success(response.header);
    }
    let response = client.all_stores(header()).await;
    success(response.header);
    assert_eq!(
        response.stores,
        vec![store_record(2), store_record(3), store_record(4)]
    );

    running.stop().await.unwrap();
}

#[tokio::test]
async fn test_restart_cluster_mismatch() {
    let dir = TempDir::new("restart-mismatch");

    let running = launch(config(dir.path())).await;
    let mut client = Client::connect(running.address).await;
    let response = client.members().await;
    success(response.header);
    drop(client);
    running.stop().await.unwrap();

    let error = match start(config_with_cluster(CLUSTER + 1, dir.path())).await {
        Ok(_) => panic!("a different cluster id must be rejected"),
        Err(error) => error,
    };
    match error {
        StartupError::CorruptState(corrupt) => {
            assert!(
                corrupt.to_string().contains("cluster record differs"),
                "{corrupt}"
            );
        }
        other => panic!("cluster mismatch must reject startup, got {other:?}"),
    }
    assert!(dir.path().exists());

    let running = launch(config(dir.path())).await;
    let mut client = Client::connect(running.address).await;
    let response = client.is_bootstrapped(header()).await;
    success(response.header);
    assert!(!response.bootstrapped);
    running.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_bootstrap_visibility_concurrent() {
    let dir = TempDir::new("bootstrap-visibility");
    let running = launch(config(dir.path())).await;
    let mut client = Client::connect(running.address).await;

    let response = client.alloc_id(alloc_request(4)).await;
    success(response.header);
    let response = client
        .put_store(put_store_request(store_record(STORE)))
        .await;
    success(response.header);
    let response = client.region(region_request(KEY)).await;
    assert_eq!(region_not_found(&failure(response.header)), 0);

    let mut readers = Vec::new();
    for _ in 0..4 {
        let address = running.address;
        readers.push(tokio::spawn(async move {
            let mut client = Client::connect(address).await;
            for _ in 0..64 {
                let response = client.is_bootstrapped(header()).await;
                success(response.header);
                if response.bootstrapped {
                    let response = client.region(region_request(KEY)).await;
                    success(response.header);
                    assert_eq!(
                        response
                            .route
                            .expect("bootstrapped region is routable")
                            .region,
                        Some(region_record(REGION, PEER, STORE)),
                        "the bootstrap flag and the static region must publish together"
                    );
                }
                tokio::task::yield_now().await;
            }
        }));
    }

    tokio::task::yield_now().await;
    let response = client
        .bootstrap(bootstrap_request(STORE, REGION, PEER))
        .await;
    success(response.header);
    for reader in readers {
        reader.await.unwrap();
    }

    let response = client.is_bootstrapped(header()).await;
    success(response.header);
    assert!(response.bootstrapped);
    let response = client.region(region_request(KEY)).await;
    success(response.header);
    assert_eq!(
        response.route.unwrap().region,
        Some(region_record(REGION, PEER, STORE))
    );

    running.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_concurrent_bootstrap_single_winner() {
    let dir = TempDir::new("bootstrap-race");
    let running = launch(config(dir.path())).await;
    let mut client = Client::connect(running.address).await;

    let response = client.alloc_id(alloc_request(7)).await;
    success(response.header);
    assert_eq!((response.first_id, response.count), (1, 7));
    let response = client
        .put_store(put_store_request(store_record(STORE)))
        .await;
    success(response.header);
    let response = client.put_store(put_store_request(store_record(5))).await;
    success(response.header);

    let mut first = Client::connect(running.address).await;
    let mut second = Client::connect(running.address).await;
    let (a, b) = tokio::join!(
        first.bootstrap(bootstrap_request(STORE, REGION, PEER)),
        second.bootstrap(bootstrap_request(5, 6, 7))
    );
    let winner = match (error_of(&a.header), error_of(&b.header)) {
        (None, Some(error)) => {
            assert_eq!(already_bootstrapped(&error), (STORE, REGION, PEER));
            (STORE, REGION, PEER)
        }
        (Some(error), None) => {
            assert_eq!(already_bootstrapped(&error), (5, 6, 7));
            (5, 6, 7)
        }
        _ => panic!("concurrent bootstrap must have exactly one winner"),
    };

    let response = client
        .bootstrap(bootstrap_request(winner.0, winner.1, winner.2))
        .await;
    success(response.header);

    let response = client.is_bootstrapped(header()).await;
    success(response.header);
    assert!(response.bootstrapped);
    let response = client.region_by_id(region_by_id_request(winner.1)).await;
    success(response.header);
    assert_eq!(response.route.unwrap().region.unwrap().region_id, winner.1);
    let loser_region = if winner.1 == REGION { 6 } else { REGION };
    let response = client
        .region_by_id(region_by_id_request(loser_region))
        .await;
    assert_eq!(region_not_found(&failure(response.header)), loser_region);

    running.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_concurrent_put_store_conflict() {
    let dir = TempDir::new("put-store-race");
    let running = launch(config(dir.path())).await;
    let mut client = Client::connect(running.address).await;

    let response = client.alloc_id(alloc_request(2)).await;
    success(response.header);
    assert_eq!((response.first_id, response.count), (1, 2));

    let shared = store_with(0, "10.0.0.99:2379", "10.0.0.99:2380");
    let mut first = Client::connect(running.address).await;
    let mut second = Client::connect(running.address).await;
    let (a, b) = tokio::join!(
        first.put_store(put_store_request(native::Store {
            store_id: 1,
            ..shared.clone()
        })),
        second.put_store(put_store_request(native::Store {
            store_id: 2,
            ..shared.clone()
        }))
    );
    let winner = match (error_of(&a.header), error_of(&b.header)) {
        (None, Some(error)) => {
            assert_eq!(address_occupied(&error), (shared.client_address.clone(), 1));
            1
        }
        (Some(error), None) => {
            assert_eq!(address_occupied(&error), (shared.client_address.clone(), 2));
            2
        }
        _ => panic!("concurrent address claim must have exactly one winner"),
    };

    let response = client.all_stores(header()).await;
    success(response.header);
    assert_eq!(
        response.stores,
        vec![store_with(winner, "10.0.0.99:2379", "10.0.0.99:2380")]
    );

    running.stop().await.unwrap();
}
