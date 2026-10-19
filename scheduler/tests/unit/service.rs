use std::fs;
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use bytes::Bytes;
use tokio::sync::mpsc;
use tonic::Code;
use tonic::codegen::tokio_stream::wrappers::ReceiverStream;

use super::*;
use crate::config::Config;
use crate::error::{FatalState, HardStateOperation, MetaStoreError};
use crate::meta_store::AllocatorRecord;
use crate::model::IssuedId;
use crate::tso::TsoAllocator;

const CLUSTER: u64 = 7;
const ADVERTISE: &str = "127.0.0.1:2379";
const ISSUED_END: u64 = 16;

static DIR_COUNTER: AtomicU32 = AtomicU32::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(tag: &str) -> Self {
        let id = DIR_COUNTER.fetch_add(1, Ordering::SeqCst);
        let path = std::env::temp_dir().join(format!(
            "kubemeta-scheduler-service-{}-{id}-{tag}",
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

struct Fixture {
    scheduler: Scheduler,
    metadata: Arc<Metadata>,
    allocator: Arc<Allocator>,
    tso: Arc<TsoAllocator>,
    fatal: Arc<FatalState>,
}

async fn open(dir: &Path) -> Fixture {
    open_with(
        dir,
        AllocatorRecord {
            issued_end: ISSUED_END,
            reserved_end: ISSUED_END,
        },
    )
    .await
}

async fn open_with(dir: &Path, record: AllocatorRecord) -> Fixture {
    let config = Config::new(
        CLUSTER,
        "127.0.0.1:0".parse().unwrap(),
        ADVERTISE,
        dir.to_path_buf(),
        1_000,
    )
    .unwrap();
    let fatal = FatalState::new();
    let (metadata, _initial, tso_record) =
        Metadata::open(&config, Arc::clone(&fatal)).await.unwrap();
    metadata.persist_allocator(record).await.unwrap();
    let allocator = Allocator::new(Arc::clone(&metadata), record, config.id_window()).unwrap();
    let tso = TsoAllocator::new(Arc::clone(&metadata), tso_record).unwrap();
    let scheduler = Scheduler::new(
        Arc::clone(&metadata),
        Arc::clone(&allocator),
        Arc::clone(&tso),
    );
    Fixture {
        scheduler,
        metadata,
        allocator,
        tso,
        fatal,
    }
}

async fn bootstrapped(fixture: &Fixture) {
    fixture
        .metadata
        .put_store(issued(&fixture.allocator, 2), client(2), peer_address(2))
        .await
        .unwrap();
    fixture
        .metadata
        .bootstrap(BootstrapInput {
            store_id: store_id(2),
            region: region_record(3, 4, 2),
            region_id: issued(&fixture.allocator, 3),
            peer_ids: vec![issued(&fixture.allocator, 4)],
        })
        .await
        .unwrap();
}

fn meta(value: u64) -> MetaId {
    MetaId::try_from(value).unwrap()
}

fn store_id(value: u64) -> StoreId {
    StoreId::from(meta(value))
}

fn region_id(value: u64) -> RegionId {
    RegionId::from(meta(value))
}

fn peer_id(value: u64) -> PeerId {
    PeerId::from(meta(value))
}

fn issued(allocator: &Allocator, value: u64) -> IssuedId {
    allocator.require_issued(meta(value)).unwrap()
}

fn address(value: &str) -> CanonicalAddress {
    CanonicalAddress::parse(value).unwrap()
}

fn client(who: u64) -> CanonicalAddress {
    address(&format!("10.0.0.{who}:2379"))
}

fn peer_address(who: u64) -> CanonicalAddress {
    address(&format!("10.0.0.{who}:2380"))
}

fn store_record(who: u64) -> StoreRecord {
    StoreRecord {
        id: store_id(who),
        client_address: client(who),
        peer_address: peer_address(who),
    }
}

fn region_record(region: u64, peer: u64, store: u64) -> RegionRecord {
    RegionRecord {
        id: region_id(region),
        start_key: Bytes::from_static(b"/registry/"),
        end_key: Bytes::from_static(b"/registry0"),
        epoch: RegionEpoch {
            version: 1,
            conf_ver: 1,
        },
        peers: vec![PeerRecord {
            id: peer_id(peer),
            store_id: store_id(store),
        }],
    }
}

fn route_record(region: u64, peer: u64, store: u64) -> RegionRoute {
    RegionRoute {
        region: region_record(region, peer, store),
        leader: Some(PeerRecord {
            id: peer_id(peer),
            store_id: store_id(store),
        }),
        leader_term: Some(1),
    }
}

fn native_store(who: u64) -> native::Store {
    native::Store {
        store_id: who,
        client_address: format!("10.0.0.{who}:2379"),
        peer_address: format!("10.0.0.{who}:2380"),
    }
}

fn native_region(region: u64, peer: u64, store: u64) -> native::Region {
    native::Region {
        region_id: region,
        range: Some(native::Interval {
            start_key: Bytes::from_static(b"/registry/"),
            end_key: Bytes::from_static(b"/registry0"),
        }),
        epoch: Some(native::RegionEpoch {
            version: 1,
            conf_ver: 1,
        }),
        peers: vec![native::Peer {
            peer_id: peer,
            store_id: store,
        }],
    }
}

fn heartbeat_request(
    region: u64,
    peer: u64,
    store: u64,
    term: u64,
) -> native::RegionHeartbeatRequest {
    native::RegionHeartbeatRequest {
        header: request_header(CLUSTER),
        region: Some(native_region(region, peer, store)),
        leader: Some(native::Peer {
            peer_id: peer,
            store_id: store,
        }),
        leader_term: term,
        watermark: 0,
        compact_revision: 0,
        leader_last_log_index: Some(term),
        progress: vec![native::PeerProgress {
            peer_id: peer,
            matched_index: Some(term),
        }],
    }
}

fn bootstrap_request(store: u64, region: u64, peer: u64) -> native::BootstrapRequest {
    native::BootstrapRequest {
        header: request_header(CLUSTER),
        region: Some(native_region(region, peer, store)),
        store_id: store,
    }
}

fn request_header(cluster: u64) -> Option<native::RequestHeader> {
    Some(native::RequestHeader {
        cluster_id: cluster,
    })
}

fn success_header(header: Option<native::ResponseHeader>) -> native::ResponseHeader {
    let header = header.expect("responses carry a response header");
    assert_eq!(header.cluster_id, CLUSTER);
    assert!(header.error.is_none(), "{:?}", header.error);
    header
}

fn response_error(header: Option<native::ResponseHeader>) -> native::Error {
    let header = header.expect("error responses carry a response header");
    assert_eq!(header.cluster_id, CLUSTER);
    header.error.expect("error responses carry an error")
}

fn argument_field(error: &native::Error) -> String {
    match &error.kind {
        Some(native::error::Kind::InvalidRequest(request)) => match &request.cause {
            Some(native::invalid_request::Cause::Argument(argument)) => argument.field.clone(),
            other => panic!("expected an invalid argument, got {other:?}"),
        },
        other => panic!("expected an invalid request, got {other:?}"),
    }
}

fn cluster_mismatch(error: &native::Error) -> (u64, u64) {
    match &error.kind {
        Some(native::error::Kind::InvalidRequest(request)) => match &request.cause {
            Some(native::invalid_request::Cause::ClusterIdMismatch(mismatch)) => {
                (mismatch.expected_cluster_id, mismatch.actual_cluster_id)
            }
            other => panic!("expected a cluster id mismatch, got {other:?}"),
        },
        other => panic!("expected an invalid request, got {other:?}"),
    }
}

fn store_not_found(error: &native::Error) -> u64 {
    match &error.kind {
        Some(native::error::Kind::StoreNotFound(not_found)) => not_found.store_id,
        other => panic!("expected a store not found error, got {other:?}"),
    }
}

fn region_not_found(error: &native::Error) -> u64 {
    match &error.kind {
        Some(native::error::Kind::RegionNotFound(not_found)) => not_found.region_id,
        other => panic!("expected a region not found error, got {other:?}"),
    }
}

fn address_occupied(error: &native::Error) -> (String, u64) {
    match &error.kind {
        Some(native::error::Kind::AddressOccupied(occupied)) => {
            (occupied.address.clone(), occupied.owner_store_id)
        }
        other => panic!("expected an address occupied error, got {other:?}"),
    }
}

fn decode_field(error: RequestError) -> String {
    argument_field(&request_error(error))
}

fn take_response(
    message: Result<native::RegionHeartbeatResponse, Status>,
) -> native::RegionHeartbeatResponse {
    match message {
        Ok(response) => response,
        Err(status) => panic!("region heartbeat stream failed: {status}"),
    }
}

async fn recv_response(
    rx: &mut mpsc::Receiver<Result<native::RegionHeartbeatResponse, Status>>,
) -> native::RegionHeartbeatResponse {
    for _ in 0..100_000 {
        match rx.try_recv() {
            Ok(message) => return take_response(message),
            Err(_) => tokio::task::yield_now().await,
        }
    }
    panic!("region heartbeat response was not produced");
}

async fn wait_until(mut condition: impl FnMut() -> bool) {
    for _ in 0..100_000 {
        if condition() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("condition was not reached");
}

fn tso_request(cluster: u64, count: u32, peek: bool, min_revision: i64) -> native::TsoRequest {
    native::TsoRequest {
        header: request_header(cluster),
        count,
        peek,
        min_revision,
    }
}

async fn recv_tso_response(
    rx: &mut mpsc::Receiver<Result<native::TsoResponse, Status>>,
) -> Result<native::TsoResponse, Status> {
    for _ in 0..100_000 {
        match rx.try_recv() {
            Ok(message) => return message,
            Err(_) => tokio::task::yield_now().await,
        }
    }
    panic!("TSO response was not produced");
}

#[test]
fn test_decode_metadata_ids() {
    assert_eq!(decode_store_id(2, "store_id").unwrap(), store_id(2));
    assert_eq!(
        decode_field(decode_store_id(0, "store_id").unwrap_err()),
        "store_id"
    );
    assert_eq!(
        decode_field(decode_store_id(u64::MAX, "store_id").unwrap_err()),
        "store_id"
    );
    assert_eq!(decode_region_id(3, "region_id").unwrap(), region_id(3));
    assert_eq!(
        decode_field(decode_region_id(0, "region_id").unwrap_err()),
        "region_id"
    );
    assert_eq!(
        decode_field(decode_region_id(u64::MAX, "region_id").unwrap_err()),
        "region_id"
    );
}

#[test]
fn test_decode_alloc_count() {
    assert_eq!(decode_alloc_count(1).unwrap().get(), 1);
    assert_eq!(
        decode_alloc_count(MAX_ALLOC_COUNT).unwrap().get(),
        MAX_ALLOC_COUNT
    );
    assert_eq!(decode_field(decode_alloc_count(0).unwrap_err()), "count");
    assert_eq!(
        decode_field(decode_alloc_count(MAX_ALLOC_COUNT + 1).unwrap_err()),
        "count"
    );
    assert_eq!(
        decode_field(decode_alloc_count(u32::MAX).unwrap_err()),
        "count"
    );
}

#[test]
fn test_decode_store() {
    assert_eq!(decode_field(decode_store(None).unwrap_err()), "store");

    let zero = native::Store {
        store_id: 0,
        client_address: "10.0.0.2:2379".to_owned(),
        peer_address: "10.0.0.2:2380".to_owned(),
    };
    assert_eq!(
        decode_field(decode_store(Some(zero)).unwrap_err()),
        "store.store_id"
    );

    let mut invalid = native_store(2);
    invalid.client_address = "10.0.0.2".to_owned();
    assert_eq!(
        decode_field(decode_store(Some(invalid)).unwrap_err()),
        "store.client_address"
    );

    let mut invalid = native_store(2);
    invalid.client_address = "ftp://10.0.0.2:2379".to_owned();
    assert_eq!(
        decode_field(decode_store(Some(invalid)).unwrap_err()),
        "store.client_address"
    );

    let mut invalid = native_store(2);
    invalid.peer_address = "10.0.0.2:2380/path".to_owned();
    assert_eq!(
        decode_field(decode_store(Some(invalid)).unwrap_err()),
        "store.peer_address"
    );

    let mut noncanonical = native_store(2);
    noncanonical.client_address = "10.0.0.2:002379".to_owned();
    let (id, decoded_client, decoded_peer) = decode_store(Some(noncanonical)).unwrap();
    assert_eq!(id, meta(2));
    assert_eq!(decoded_client, client(2));
    assert_eq!(decoded_peer, peer_address(2));
}

#[tokio::test]
async fn test_decode_bootstrap() {
    let dir = TempDir::new("decode-bootstrap");
    let fixture = open(dir.path()).await;
    let allocator = &fixture.allocator;

    let input = decode_bootstrap(bootstrap_request(2, 3, 4), allocator).unwrap();
    assert_eq!(input.store_id, store_id(2));
    assert_eq!(input.region, region_record(3, 4, 2));
    assert_eq!(input.region_id.meta_id(), meta(3));
    assert_eq!(
        input
            .peer_ids
            .iter()
            .map(|proof| proof.meta_id())
            .collect::<Vec<_>>(),
        vec![meta(4)]
    );

    let mut n3 = bootstrap_request(2, 5, 8);
    n3.region.as_mut().unwrap().region_id = 5;
    n3.region.as_mut().unwrap().peers = vec![
        native::Peer {
            peer_id: 8,
            store_id: 4,
        },
        native::Peer {
            peer_id: 6,
            store_id: 2,
        },
        native::Peer {
            peer_id: 7,
            store_id: 3,
        },
    ];
    let input = decode_bootstrap(n3, allocator).unwrap();
    assert_eq!(input.store_id, store_id(2));
    assert_eq!(
        input.region.peers,
        vec![
            PeerRecord {
                id: peer_id(6),
                store_id: store_id(2),
            },
            PeerRecord {
                id: peer_id(7),
                store_id: store_id(3),
            },
            PeerRecord {
                id: peer_id(8),
                store_id: store_id(4),
            },
        ]
    );
    assert_eq!(
        input
            .peer_ids
            .iter()
            .map(|proof| proof.meta_id())
            .collect::<Vec<_>>(),
        vec![meta(6), meta(7), meta(8)]
    );

    let mut request = bootstrap_request(2, 3, 4);
    request.region = None;
    assert_eq!(
        decode_field(decode_bootstrap(request, allocator).unwrap_err()),
        "region"
    );

    let mut request = bootstrap_request(2, 3, 4);
    request.store_id = 0;
    assert_eq!(
        decode_field(decode_bootstrap(request, allocator).unwrap_err()),
        "store_id"
    );

    let request = bootstrap_request(32, 3, 4);
    assert_eq!(
        decode_field(decode_bootstrap(request, allocator).unwrap_err()),
        "id"
    );

    let request = bootstrap_request(ISSUED_END, 3, 4);
    assert_eq!(
        decode_field(decode_bootstrap(request, allocator).unwrap_err()),
        "id"
    );

    let mut request = bootstrap_request(2, 3, 4);
    request.region.as_mut().unwrap().region_id = 0;
    assert_eq!(
        decode_field(decode_bootstrap(request, allocator).unwrap_err()),
        "region.region_id"
    );

    let request = bootstrap_request(2, 32, 4);
    assert_eq!(
        decode_field(decode_bootstrap(request, allocator).unwrap_err()),
        "id"
    );

    let request = bootstrap_request(2, ISSUED_END, 4);
    assert_eq!(
        decode_field(decode_bootstrap(request, allocator).unwrap_err()),
        "id"
    );

    let mut request = bootstrap_request(2, 3, 4);
    request.region.as_mut().unwrap().peers.clear();
    assert_eq!(
        decode_field(decode_bootstrap(request, allocator).unwrap_err()),
        "region.peers"
    );

    let mut request = bootstrap_request(2, 3, 4);
    request.region.as_mut().unwrap().peers.push(native::Peer {
        peer_id: 4,
        store_id: 3,
    });
    assert_eq!(
        decode_field(decode_bootstrap(request, allocator).unwrap_err()),
        "region.peers"
    );

    let mut request = bootstrap_request(2, 3, 4);
    request.region.as_mut().unwrap().peers.push(native::Peer {
        peer_id: 5,
        store_id: 2,
    });
    assert_eq!(
        decode_field(decode_bootstrap(request, allocator).unwrap_err()),
        "region.peers"
    );

    let mut request = bootstrap_request(2, 3, 4);
    request.region.as_mut().unwrap().peers[0].peer_id = 0;
    assert_eq!(
        decode_field(decode_bootstrap(request, allocator).unwrap_err()),
        "region.peers"
    );

    let mut request = bootstrap_request(2, 3, 4);
    request.region.as_mut().unwrap().peers[0].peer_id = 32;
    assert_eq!(
        decode_field(decode_bootstrap(request, allocator).unwrap_err()),
        "id"
    );

    let mut request = bootstrap_request(2, 3, 4);
    request.region.as_mut().unwrap().peers[0].peer_id = ISSUED_END;
    assert_eq!(
        decode_field(decode_bootstrap(request, allocator).unwrap_err()),
        "id"
    );

    let mut request = bootstrap_request(2, 3, 4);
    request.region.as_mut().unwrap().peers[0].store_id = 3;
    assert_eq!(
        decode_field(decode_bootstrap(request, allocator).unwrap_err()),
        "region.peers"
    );

    let mut request = bootstrap_request(2, 3, 4);
    request.region.as_mut().unwrap().range = None;
    assert_eq!(
        decode_field(decode_bootstrap(request, allocator).unwrap_err()),
        "region.range"
    );

    let mut request = bootstrap_request(2, 3, 4);
    request.region.as_mut().unwrap().epoch = None;
    assert_eq!(
        decode_field(decode_bootstrap(request, allocator).unwrap_err()),
        "region.epoch"
    );
}

#[test]
fn test_decode_store_heartbeat() {
    let (store, stats) = decode_store_heartbeat(native::StoreHeartbeatRequest {
        header: request_header(CLUSTER),
        store_id: 2,
        capacity_bytes: 100,
        available_bytes: 40,
        replica_count: 3,
    })
    .unwrap();
    assert_eq!(store, store_id(2));
    assert_eq!(stats.capacity_bytes, 100);
    assert_eq!(stats.available_bytes, 40);
    assert_eq!(stats.replica_count, 3);

    let error = decode_store_heartbeat(native::StoreHeartbeatRequest {
        header: request_header(CLUSTER),
        store_id: 0,
        capacity_bytes: 0,
        available_bytes: 0,
        replica_count: 0,
    })
    .unwrap_err();
    assert_eq!(decode_field(error), "store_id");
}

#[test]
fn test_decode_region_heartbeat() {
    let heartbeat = decode_region_heartbeat(heartbeat_request(3, 4, 2, 1)).unwrap();
    assert_eq!(heartbeat.region, region_record(3, 4, 2));
    assert_eq!(
        heartbeat.leader,
        PeerRecord {
            id: peer_id(4),
            store_id: store_id(2),
        }
    );
    assert_eq!(heartbeat.leader_term, 1);
    assert_eq!(heartbeat.watermark, 0);
    assert_eq!(heartbeat.compact_revision, 0);
    assert_eq!(heartbeat.leader_last_log_index, Some(1));
    assert_eq!(
        heartbeat.progress,
        vec![PeerProgressRecord {
            peer_id: peer_id(4),
            matched_index: Some(1),
        }]
    );

    let mut request = heartbeat_request(3, 4, 2, 1);
    request.region = None;
    assert_eq!(
        decode_field(decode_region_heartbeat(request).unwrap_err()),
        "region"
    );

    let mut request = heartbeat_request(3, 4, 2, 1);
    request.region.as_mut().unwrap().region_id = 0;
    assert_eq!(
        decode_field(decode_region_heartbeat(request).unwrap_err()),
        "region.region_id"
    );

    let mut request = heartbeat_request(3, 4, 2, 1);
    request.region.as_mut().unwrap().peers[0].peer_id = 0;
    assert_eq!(
        decode_field(decode_region_heartbeat(request).unwrap_err()),
        "region.peers"
    );

    let mut request = heartbeat_request(3, 4, 2, 1);
    request.region.as_mut().unwrap().peers[0].store_id = u64::MAX;
    assert_eq!(
        decode_field(decode_region_heartbeat(request).unwrap_err()),
        "region.peers"
    );

    let mut request = heartbeat_request(3, 4, 2, 1);
    request.region.as_mut().unwrap().range = None;
    assert_eq!(
        decode_field(decode_region_heartbeat(request).unwrap_err()),
        "region.range"
    );

    let mut request = heartbeat_request(3, 4, 2, 1);
    request.region.as_mut().unwrap().epoch = None;
    assert_eq!(
        decode_field(decode_region_heartbeat(request).unwrap_err()),
        "region.epoch"
    );

    let mut request = heartbeat_request(3, 4, 2, 1);
    request.leader = None;
    assert_eq!(
        decode_field(decode_region_heartbeat(request).unwrap_err()),
        "region.leader"
    );

    let mut request = heartbeat_request(3, 4, 2, 1);
    request.leader.as_mut().unwrap().peer_id = 0;
    assert_eq!(
        decode_field(decode_region_heartbeat(request).unwrap_err()),
        "region.leader"
    );

    let mut request = heartbeat_request(3, 4, 2, 1);
    request.leader.as_mut().unwrap().store_id = 0;
    assert_eq!(
        decode_field(decode_region_heartbeat(request).unwrap_err()),
        "region.leader"
    );

    let mut request = heartbeat_request(3, 4, 2, 1);
    request.progress[0].peer_id = 0;
    assert_eq!(
        decode_field(decode_region_heartbeat(request).unwrap_err()),
        "progress"
    );
}

#[test]
fn test_decode_scan_bounds() {
    let query = decode_scan_bounds(native::ScanRegionsRequest {
        header: request_header(CLUSTER),
        start_key: Some(Bytes::from_static(b"/registry/a")),
        end_key: Some(Bytes::from_static(b"/registry/z")),
        limit: 10,
    })
    .unwrap();
    assert_eq!(query.start, Some(Bytes::from_static(b"/registry/a")));
    assert_eq!(query.end, Some(Bytes::from_static(b"/registry/z")));
    assert_eq!(query.limit.get(), 10);

    let query = decode_scan_bounds(native::ScanRegionsRequest {
        header: request_header(CLUSTER),
        start_key: None,
        end_key: None,
        limit: 1,
    })
    .unwrap();
    assert_eq!(query.start, None);
    assert_eq!(query.end, None);

    let error = decode_scan_bounds(native::ScanRegionsRequest {
        header: request_header(CLUSTER),
        start_key: None,
        end_key: None,
        limit: 0,
    })
    .unwrap_err();
    assert_eq!(decode_field(error), "limit");
}

#[test]
fn test_request_cluster() {
    let cluster = ClusterId::try_from(CLUSTER).unwrap();
    assert!(request_cluster(None, cluster).is_err());
    assert_eq!(
        decode_field(request_cluster(None, cluster).unwrap_err()),
        "header"
    );
    assert!(request_cluster(request_header(CLUSTER), cluster).is_ok());

    let error = request_cluster(request_header(CLUSTER + 1), cluster).unwrap_err();
    match error {
        RequestError::ClusterIdMismatch { expected, actual } => {
            assert_eq!(expected.get(), CLUSTER);
            assert_eq!(actual, CLUSTER + 1);
        }
        other => panic!("expected a cluster id mismatch, got {other:?}"),
    }
}

#[test]
fn test_request_error_kinds() {
    let invalid = request_error(RequestError::InvalidArgument {
        field: "count",
        reason: "alloc count must be in 1..=10000".to_owned(),
    });
    assert_eq!(argument_field(&invalid), "count");
    assert!(invalid.message.contains("count"));

    let mismatch = request_error(RequestError::ClusterIdMismatch {
        expected: ClusterId::try_from(CLUSTER).unwrap(),
        actual: CLUSTER + 1,
    });
    assert_eq!(cluster_mismatch(&mismatch), (CLUSTER, CLUSTER + 1));

    let not_found = request_error(RequestError::StoreNotFound(store_id(9)));
    assert_eq!(store_not_found(&not_found), 9);

    let occupied = request_error(RequestError::AddressOccupied {
        address: client(2),
        owner: store_id(2),
    });
    assert_eq!(address_occupied(&occupied), (client(2).to_string(), 2));

    let winner = request_error(RequestError::AlreadyBootstrapped(BootstrapRecord {
        store_id: store_id(2),
        region: region_record(3, 4, 2),
    }));
    match winner.kind {
        Some(native::error::Kind::AlreadyBootstrapped(winner)) => {
            assert_eq!(
                (winner.store_id, winner.region_id, winner.peer_id),
                (2, 3, 4)
            );
        }
        other => panic!("expected an already bootstrapped error, got {other:?}"),
    }

    let miss = request_error(RequestError::RegionNotFound(None));
    assert_eq!(region_not_found(&miss), 0);
    assert!(miss.message.contains("key"));
    let miss = request_error(RequestError::RegionNotFound(Some(region_id(3))));
    assert_eq!(region_not_found(&miss), 3);

    let epoch = request_error(RequestError::EpochMismatch {
        requested: RegionEpoch {
            version: 2,
            conf_ver: 1,
        },
        current: RegionEpoch {
            version: 1,
            conf_ver: 1,
        },
    });
    match epoch.kind {
        Some(native::error::Kind::EpochMismatch(mismatch)) => {
            assert_eq!(mismatch.region_id, 0);
            assert_eq!(
                mismatch.requested_epoch,
                Some(native::RegionEpoch {
                    version: 2,
                    conf_ver: 1
                })
            );
            assert_eq!(
                mismatch.current_epoch,
                Some(native::RegionEpoch {
                    version: 1,
                    conf_ver: 1
                })
            );
        }
        other => panic!("expected an epoch mismatch error, got {other:?}"),
    }

    let exhausted = request_error(RequestError::IdExhausted);
    assert!(matches!(
        exhausted.kind,
        Some(native::error::Kind::IdExhausted(_))
    ));
}

#[test]
fn test_encode_records() {
    assert_eq!(encode_store(store_record(2)), native_store(2));

    let route = encode_route(route_record(3, 4, 2));
    assert_eq!(route.region, Some(native_region(3, 4, 2)));
    assert_eq!(
        route.leader,
        Some(native::Peer {
            peer_id: 4,
            store_id: 2
        })
    );
    assert_eq!(route.leader_term, Some(1));

    let static_route = encode_route(RegionRoute {
        region: region_record(3, 4, 2),
        leader: None,
        leader_term: None,
    });
    assert_eq!(static_route.region, Some(native_region(3, 4, 2)));
    assert_eq!(static_route.leader, None);
    assert_eq!(static_route.leader_term, None);

    let winner = encode_bootstrap_error(BootstrapRecord {
        store_id: store_id(2),
        region: region_record(3, 4, 2),
    });
    assert_eq!(
        winner,
        native::AlreadyBootstrapped {
            store_id: 2,
            region_id: 3,
            peer_id: 4,
        }
    );
}

#[test]
fn test_encode_alloc_range_and_scan() {
    let range = encode_id_range(IdRange::new(meta(5), NonZeroU32::new(3).unwrap()));
    assert_eq!(range.header, None);
    assert_eq!(range.first_id, 5);
    assert_eq!(range.count, 3);

    let scan = encode_scan(ScanResult {
        routes: vec![route_record(3, 4, 2)],
        more: true,
    });
    assert_eq!(scan.header, None);
    assert_eq!(scan.routes, vec![encode_route(route_record(3, 4, 2))]);
    assert!(scan.more);
}

#[tokio::test]
async fn test_unary_rpcs_missing_header() {
    let dir = TempDir::new("missing-header");
    let fixture = open(dir.path()).await;
    let scheduler = &fixture.scheduler;

    let response = scheduler
        .is_bootstrapped(Request::new(native::IsBootstrappedRequest { header: None }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(argument_field(&response_error(response.header)), "header");
    assert!(!response.bootstrapped);

    let response = scheduler
        .bootstrap(Request::new(native::BootstrapRequest {
            header: None,
            region: None,
            store_id: 0,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(argument_field(&response_error(response.header)), "header");

    let response = scheduler
        .alloc_id(Request::new(native::AllocIdRequest {
            header: None,
            count: 1,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(argument_field(&response_error(response.header)), "header");
    assert_eq!((response.first_id, response.count), (0, 0));

    let response = scheduler
        .put_store(Request::new(native::PutStoreRequest {
            header: None,
            store: None,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(argument_field(&response_error(response.header)), "header");
    assert!(response.store.is_none());

    let response = scheduler
        .get_store(Request::new(native::GetStoreRequest {
            header: None,
            store_id: 2,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(argument_field(&response_error(response.header)), "header");
    assert!(response.store.is_none());

    let response = scheduler
        .get_all_stores(Request::new(native::GetAllStoresRequest { header: None }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(argument_field(&response_error(response.header)), "header");
    assert!(response.stores.is_empty());

    let response = scheduler
        .store_heartbeat(Request::new(native::StoreHeartbeatRequest {
            header: None,
            store_id: 2,
            capacity_bytes: 1,
            available_bytes: 1,
            replica_count: 0,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(argument_field(&response_error(response.header)), "header");
    assert_eq!(response.scheduler_time_unix_ms, 0);
    assert_eq!(response.store_state, native::StoreState::Unspecified as i32);

    let response = scheduler
        .get_region(Request::new(native::GetRegionRequest {
            header: None,
            key: Bytes::from_static(b"/registry/key"),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(argument_field(&response_error(response.header)), "header");
    assert!(response.route.is_none());

    let response = scheduler
        .get_region_by_id(Request::new(native::GetRegionByIdRequest {
            header: None,
            region_id: 3,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(argument_field(&response_error(response.header)), "header");
    assert!(response.route.is_none());

    let response = scheduler
        .scan_regions(Request::new(native::ScanRegionsRequest {
            header: None,
            start_key: None,
            end_key: None,
            limit: 1,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(argument_field(&response_error(response.header)), "header");
    assert!(response.routes.is_empty());
    assert!(!response.more);
}

#[tokio::test]
async fn test_unary_rpcs_cluster_mismatch() {
    let dir = TempDir::new("cluster-mismatch");
    let fixture = open(dir.path()).await;
    let scheduler = &fixture.scheduler;
    let other = request_header(CLUSTER + 1);

    let response = scheduler
        .is_bootstrapped(Request::new(native::IsBootstrappedRequest {
            header: other,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        cluster_mismatch(&response_error(response.header)),
        (CLUSTER, CLUSTER + 1)
    );

    let response = scheduler
        .bootstrap(Request::new(native::BootstrapRequest {
            header: other,
            region: Some(native_region(3, 4, 2)),
            store_id: 2,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        cluster_mismatch(&response_error(response.header)),
        (CLUSTER, CLUSTER + 1)
    );

    let response = scheduler
        .alloc_id(Request::new(native::AllocIdRequest {
            header: other,
            count: 1,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        cluster_mismatch(&response_error(response.header)),
        (CLUSTER, CLUSTER + 1)
    );
    assert_eq!((response.first_id, response.count), (0, 0));

    let response = scheduler
        .put_store(Request::new(native::PutStoreRequest {
            header: other,
            store: Some(native_store(2)),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        cluster_mismatch(&response_error(response.header)),
        (CLUSTER, CLUSTER + 1)
    );
    assert!(response.store.is_none());

    let response = scheduler
        .get_store(Request::new(native::GetStoreRequest {
            header: other,
            store_id: 2,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        cluster_mismatch(&response_error(response.header)),
        (CLUSTER, CLUSTER + 1)
    );
    assert!(response.store.is_none());

    let response = scheduler
        .get_all_stores(Request::new(native::GetAllStoresRequest { header: other }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        cluster_mismatch(&response_error(response.header)),
        (CLUSTER, CLUSTER + 1)
    );
    assert!(response.stores.is_empty());

    let response = scheduler
        .store_heartbeat(Request::new(native::StoreHeartbeatRequest {
            header: other,
            store_id: 2,
            capacity_bytes: 1,
            available_bytes: 1,
            replica_count: 0,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        cluster_mismatch(&response_error(response.header)),
        (CLUSTER, CLUSTER + 1)
    );
    assert_eq!(response.store_state, native::StoreState::Unspecified as i32);

    let response = scheduler
        .get_region(Request::new(native::GetRegionRequest {
            header: other,
            key: Bytes::from_static(b"/registry/key"),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        cluster_mismatch(&response_error(response.header)),
        (CLUSTER, CLUSTER + 1)
    );
    assert!(response.route.is_none());

    let response = scheduler
        .get_region_by_id(Request::new(native::GetRegionByIdRequest {
            header: other,
            region_id: 3,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        cluster_mismatch(&response_error(response.header)),
        (CLUSTER, CLUSTER + 1)
    );
    assert!(response.route.is_none());

    let response = scheduler
        .scan_regions(Request::new(native::ScanRegionsRequest {
            header: other,
            start_key: None,
            end_key: None,
            limit: 1,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        cluster_mismatch(&response_error(response.header)),
        (CLUSTER, CLUSTER + 1)
    );
    assert!(response.routes.is_empty());
}

#[tokio::test]
async fn test_unary_rpcs_poisoned() {
    let dir = TempDir::new("poisoned");
    let fixture = open(dir.path()).await;
    let scheduler = &fixture.scheduler;
    fixture
        .fatal
        .poison(HardStateOperation::Allocate, MetaStoreError::TrailingBytes);

    let status = scheduler
        .get_members(Request::new(native::GetMembersRequest {}))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
    assert!(status.message().contains("hard-state operation"));

    let status = scheduler
        .is_bootstrapped(Request::new(native::IsBootstrappedRequest {
            header: request_header(CLUSTER),
        }))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);

    let status = scheduler
        .bootstrap(Request::new(bootstrap_request(2, 3, 4)))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);

    let status = scheduler
        .alloc_id(Request::new(native::AllocIdRequest {
            header: request_header(CLUSTER),
            count: 1,
        }))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);

    let status = scheduler
        .put_store(Request::new(native::PutStoreRequest {
            header: request_header(CLUSTER),
            store: Some(native_store(2)),
        }))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);

    let status = scheduler
        .get_store(Request::new(native::GetStoreRequest {
            header: request_header(CLUSTER),
            store_id: 2,
        }))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);

    let status = scheduler
        .get_all_stores(Request::new(native::GetAllStoresRequest {
            header: request_header(CLUSTER),
        }))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);

    let status = scheduler
        .store_heartbeat(Request::new(native::StoreHeartbeatRequest {
            header: request_header(CLUSTER),
            store_id: 2,
            capacity_bytes: 1,
            available_bytes: 1,
            replica_count: 0,
        }))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);

    let status = scheduler
        .get_region(Request::new(native::GetRegionRequest {
            header: request_header(CLUSTER),
            key: Bytes::from_static(b"/registry/key"),
        }))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);

    let status = scheduler
        .get_region_by_id(Request::new(native::GetRegionByIdRequest {
            header: request_header(CLUSTER),
            region_id: 3,
        }))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);

    let status = scheduler
        .scan_regions(Request::new(native::ScanRegionsRequest {
            header: request_header(CLUSTER),
            start_key: None,
            end_key: None,
            limit: 1,
        }))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
}

#[tokio::test]
async fn test_get_members_rpc() {
    let dir = TempDir::new("get-members");
    let fixture = open(dir.path()).await;
    let response = fixture
        .scheduler
        .get_members(Request::new(native::GetMembersRequest {}))
        .await
        .unwrap()
        .into_inner();
    success_header(response.header);
    assert_eq!(
        response.members,
        vec![native::SchedulerMember {
            id: 1,
            address: ADVERTISE.to_owned(),
        }]
    );
    assert_eq!(response.leader_member_id, Some(1));
}

#[tokio::test]
async fn test_is_bootstrapped_rpc() {
    let dir = TempDir::new("is-bootstrapped");
    let fixture = open(dir.path()).await;

    let response = fixture
        .scheduler
        .is_bootstrapped(Request::new(native::IsBootstrappedRequest {
            header: request_header(CLUSTER),
        }))
        .await
        .unwrap()
        .into_inner();
    success_header(response.header);
    assert!(!response.bootstrapped);

    bootstrapped(&fixture).await;
    let response = fixture
        .scheduler
        .is_bootstrapped(Request::new(native::IsBootstrappedRequest {
            header: request_header(CLUSTER),
        }))
        .await
        .unwrap()
        .into_inner();
    success_header(response.header);
    assert!(response.bootstrapped);
}

#[tokio::test]
async fn test_alloc_id_rpc() {
    let dir = TempDir::new("alloc-id");
    let fixture = open(dir.path()).await;
    let scheduler = &fixture.scheduler;

    let response = scheduler
        .alloc_id(Request::new(native::AllocIdRequest {
            header: request_header(CLUSTER),
            count: 3,
        }))
        .await
        .unwrap()
        .into_inner();
    success_header(response.header);
    assert_eq!((response.first_id, response.count), (ISSUED_END, 3));

    let response = scheduler
        .alloc_id(Request::new(native::AllocIdRequest {
            header: request_header(CLUSTER),
            count: MAX_ALLOC_COUNT,
        }))
        .await
        .unwrap()
        .into_inner();
    success_header(response.header);
    assert_eq!(
        (response.first_id, response.count),
        (ISSUED_END + 3, MAX_ALLOC_COUNT)
    );

    let response = scheduler
        .alloc_id(Request::new(native::AllocIdRequest {
            header: request_header(CLUSTER),
            count: 0,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(argument_field(&response_error(response.header)), "count");
    assert_eq!((response.first_id, response.count), (0, 0));

    let response = scheduler
        .alloc_id(Request::new(native::AllocIdRequest {
            header: request_header(CLUSTER),
            count: MAX_ALLOC_COUNT + 1,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(argument_field(&response_error(response.header)), "count");
    assert_eq!((response.first_id, response.count), (0, 0));
}

#[tokio::test]
async fn test_alloc_id_exhausted_rpc() {
    let dir = TempDir::new("alloc-id-exhausted");
    let fixture = open_with(
        dir.path(),
        AllocatorRecord {
            issued_end: u64::MAX,
            reserved_end: u64::MAX,
        },
    )
    .await;
    let response = fixture
        .scheduler
        .alloc_id(Request::new(native::AllocIdRequest {
            header: request_header(CLUSTER),
            count: 1,
        }))
        .await
        .unwrap()
        .into_inner();
    let error = response_error(response.header);
    assert!(matches!(
        error.kind,
        Some(native::error::Kind::IdExhausted(_))
    ));
    assert_eq!((response.first_id, response.count), (0, 0));
}

#[tokio::test]
async fn test_put_store_rpc() {
    let dir = TempDir::new("put-store");
    let fixture = open(dir.path()).await;
    let scheduler = &fixture.scheduler;

    let expected = native_store(2);
    let response = scheduler
        .put_store(Request::new(native::PutStoreRequest {
            header: request_header(CLUSTER),
            store: Some(expected.clone()),
        }))
        .await
        .unwrap()
        .into_inner();
    success_header(response.header);
    assert_eq!(response.store, Some(expected));
    assert_eq!(
        fixture.metadata.get_store(store_id(2)).unwrap(),
        store_record(2)
    );

    let response = scheduler
        .put_store(Request::new(native::PutStoreRequest {
            header: request_header(CLUSTER),
            store: Some(native_store(32)),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(argument_field(&response_error(response.header)), "id");
    assert!(response.store.is_none());

    let mut conflicting = native_store(3);
    conflicting.client_address = client(2).to_string();
    let response = scheduler
        .put_store(Request::new(native::PutStoreRequest {
            header: request_header(CLUSTER),
            store: Some(conflicting),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        address_occupied(&response_error(response.header)),
        (client(2).to_string(), 2)
    );
    assert!(response.store.is_none());

    let mut conflicting = native_store(3);
    conflicting.peer_address = peer_address(2).to_string();
    let response = scheduler
        .put_store(Request::new(native::PutStoreRequest {
            header: request_header(CLUSTER),
            store: Some(conflicting),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        address_occupied(&response_error(response.header)),
        (peer_address(2).to_string(), 2)
    );
    assert!(response.store.is_none());

    let response = scheduler
        .put_store(Request::new(native::PutStoreRequest {
            header: request_header(CLUSTER),
            store: None,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(argument_field(&response_error(response.header)), "store");

    let mut invalid = native_store(3);
    invalid.client_address = "10.0.0.3".to_owned();
    let response = scheduler
        .put_store(Request::new(native::PutStoreRequest {
            header: request_header(CLUSTER),
            store: Some(invalid),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        argument_field(&response_error(response.header)),
        "store.client_address"
    );
}

#[tokio::test]
async fn test_get_store_and_all_stores_rpc() {
    let dir = TempDir::new("get-store");
    let fixture = open(dir.path()).await;
    let scheduler = &fixture.scheduler;

    for who in [4, 2, 3] {
        let response = scheduler
            .put_store(Request::new(native::PutStoreRequest {
                header: request_header(CLUSTER),
                store: Some(native_store(who)),
            }))
            .await
            .unwrap()
            .into_inner();
        success_header(response.header);
    }

    let response = scheduler
        .get_store(Request::new(native::GetStoreRequest {
            header: request_header(CLUSTER),
            store_id: 2,
        }))
        .await
        .unwrap()
        .into_inner();
    success_header(response.header);
    assert_eq!(response.store, Some(native_store(2)));

    let response = scheduler
        .get_store(Request::new(native::GetStoreRequest {
            header: request_header(CLUSTER),
            store_id: 9,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(store_not_found(&response_error(response.header)), 9);
    assert!(response.store.is_none());

    let response = scheduler
        .get_store(Request::new(native::GetStoreRequest {
            header: request_header(CLUSTER),
            store_id: 0,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(argument_field(&response_error(response.header)), "store_id");

    let response = scheduler
        .get_all_stores(Request::new(native::GetAllStoresRequest {
            header: request_header(CLUSTER),
        }))
        .await
        .unwrap()
        .into_inner();
    success_header(response.header);
    assert_eq!(
        response.stores,
        vec![native_store(2), native_store(3), native_store(4)]
    );
}

#[tokio::test]
async fn test_bootstrap_rpc() {
    let dir = TempDir::new("bootstrap-rpc");
    let fixture = open(dir.path()).await;
    let scheduler = &fixture.scheduler;

    let response = scheduler
        .put_store(Request::new(native::PutStoreRequest {
            header: request_header(CLUSTER),
            store: Some(native_store(2)),
        }))
        .await
        .unwrap()
        .into_inner();
    success_header(response.header);

    let response = scheduler
        .bootstrap(Request::new(bootstrap_request(2, 3, 4)))
        .await
        .unwrap()
        .into_inner();
    success_header(response.header);
    assert!(fixture.metadata.is_bootstrapped());

    let response = scheduler
        .bootstrap(Request::new(bootstrap_request(2, 3, 4)))
        .await
        .unwrap()
        .into_inner();
    success_header(response.header);

    let response = scheduler
        .bootstrap(Request::new(bootstrap_request(2, 5, 6)))
        .await
        .unwrap()
        .into_inner();
    match response_error(response.header).kind {
        Some(native::error::Kind::AlreadyBootstrapped(winner)) => {
            assert_eq!(
                (winner.store_id, winner.region_id, winner.peer_id),
                (2, 3, 4)
            );
        }
        other => panic!("expected an already bootstrapped error, got {other:?}"),
    }

    let response = scheduler
        .bootstrap(Request::new(bootstrap_request(3, 5, 6)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(store_not_found(&response_error(response.header)), 3);

    let mut request = bootstrap_request(2, 5, 6);
    request.region.as_mut().unwrap().peers[0].store_id = 3;
    let response = scheduler
        .bootstrap(Request::new(request))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        argument_field(&response_error(response.header)),
        "region.peers"
    );

    let mut request = bootstrap_request(2, 5, 6);
    request.region.as_mut().unwrap().peers[0].peer_id = 0;
    let response = scheduler
        .bootstrap(Request::new(request))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        argument_field(&response_error(response.header)),
        "region.peers"
    );

    let request = bootstrap_request(2, 32, 6);
    let response = scheduler
        .bootstrap(Request::new(request))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(argument_field(&response_error(response.header)), "id");

    let mut request = bootstrap_request(2, 3, 4);
    request.region = None;
    let response = scheduler
        .bootstrap(Request::new(request))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(argument_field(&response_error(response.header)), "region");
}

fn n3_bootstrap_request() -> native::BootstrapRequest {
    native::BootstrapRequest {
        header: request_header(CLUSTER),
        region: Some(native::Region {
            region_id: 5,
            range: Some(native::Interval {
                start_key: Bytes::from_static(b"/registry/"),
                end_key: Bytes::from_static(b"/registry0"),
            }),
            epoch: Some(native::RegionEpoch {
                version: 1,
                conf_ver: 1,
            }),
            peers: vec![
                native::Peer {
                    peer_id: 8,
                    store_id: 4,
                },
                native::Peer {
                    peer_id: 6,
                    store_id: 2,
                },
                native::Peer {
                    peer_id: 7,
                    store_id: 3,
                },
            ],
        }),
        store_id: 2,
    }
}

async fn bootstrapped_n3(fixture: &Fixture) {
    for store in [2u64, 3, 4] {
        fixture
            .metadata
            .put_store(
                issued(&fixture.allocator, store),
                client(store),
                peer_address(store),
            )
            .await
            .unwrap();
    }
    fixture
        .metadata
        .bootstrap(decode_bootstrap(n3_bootstrap_request(), &fixture.allocator).unwrap())
        .await
        .unwrap();
}

#[tokio::test]
async fn test_bootstrap_n3_rpc() {
    let dir = TempDir::new("bootstrap-n3-rpc");
    let fixture = open(dir.path()).await;
    let scheduler = &fixture.scheduler;

    for store in [2u64, 3, 4] {
        let response = scheduler
            .put_store(Request::new(native::PutStoreRequest {
                header: request_header(CLUSTER),
                store: Some(native_store(store)),
            }))
            .await
            .unwrap()
            .into_inner();
        success_header(response.header);
    }

    let response = scheduler
        .bootstrap(Request::new(n3_bootstrap_request()))
        .await
        .unwrap()
        .into_inner();
    success_header(response.header);
    assert!(fixture.metadata.is_bootstrapped());

    let response = scheduler
        .get_region(Request::new(native::GetRegionRequest {
            header: request_header(CLUSTER),
            key: Bytes::from_static(b"/registry/key"),
        }))
        .await
        .unwrap()
        .into_inner();
    success_header(response.header);
    let route = response.route.unwrap();
    assert_eq!(route.region.as_ref().unwrap().region_id, 5);
    assert_eq!(
        route.region.as_ref().unwrap().peers,
        vec![
            native::Peer {
                peer_id: 6,
                store_id: 2
            },
            native::Peer {
                peer_id: 7,
                store_id: 3
            },
            native::Peer {
                peer_id: 8,
                store_id: 4
            },
        ]
    );
    assert_eq!(route.leader, None);

    let response = scheduler
        .get_region_by_id(Request::new(native::GetRegionByIdRequest {
            header: request_header(CLUSTER),
            region_id: 5,
        }))
        .await
        .unwrap()
        .into_inner();
    success_header(response.header);
    assert_eq!(response.route.unwrap().region.unwrap().peers.len(), 3);

    let response = scheduler
        .bootstrap(Request::new(bootstrap_request(2, 9, 10)))
        .await
        .unwrap()
        .into_inner();
    match response_error(response.header).kind {
        Some(native::error::Kind::AlreadyBootstrapped(winner)) => {
            assert_eq!(
                (winner.store_id, winner.region_id, winner.peer_id),
                (2, 5, 6)
            );
        }
        other => panic!("expected an already bootstrapped error, got {other:?}"),
    }

    let response = scheduler
        .get_region_by_id(Request::new(native::GetRegionByIdRequest {
            header: request_header(CLUSTER),
            region_id: 5,
        }))
        .await
        .unwrap()
        .into_inner();
    success_header(response.header);
    assert_eq!(response.route.unwrap().region.unwrap().peers.len(), 3);
}

#[tokio::test]
async fn test_region_heartbeat_n3_rpc() {
    let dir = TempDir::new("heartbeat-n3-rpc");
    let fixture = open(dir.path()).await;
    bootstrapped_n3(&fixture).await;

    let mut request = native::RegionHeartbeatRequest {
        header: request_header(CLUSTER),
        region: n3_bootstrap_request().region,
        leader: Some(native::Peer {
            peer_id: 7,
            store_id: 3,
        }),
        leader_term: 1,
        watermark: 4,
        compact_revision: 0,
        leader_last_log_index: Some(4),
        progress: vec![
            native::PeerProgress {
                peer_id: 8,
                matched_index: Some(3),
            },
            native::PeerProgress {
                peer_id: 6,
                matched_index: Some(2),
            },
        ],
    };
    let response = region_heartbeat_response(&fixture.metadata, request.clone());
    success_header(response.header);
    assert_eq!(response.region_id, 5);

    let route = fixture.metadata.get_region_by_id(region_id(5)).unwrap();
    let leader = route.leader.unwrap();
    assert_eq!(leader.id, peer_id(7));
    assert_eq!(leader.store_id, store_id(3));
    assert_eq!(route.leader_term, Some(1));

    request.region.as_mut().unwrap().peers.reverse();
    request.leader_term = 2;
    let response = region_heartbeat_response(&fixture.metadata, request.clone());
    success_header(response.header);

    request.leader_term = 3;
    request.leader = Some(native::Peer {
        peer_id: 9,
        store_id: 2,
    });
    let response = region_heartbeat_response(&fixture.metadata, request.clone());
    assert_eq!(
        argument_field(&response_error(response.header)),
        "region.leader"
    );

    request.leader = Some(native::Peer {
        peer_id: 6,
        store_id: 2,
    });
    request.progress = vec![native::PeerProgress {
        peer_id: 9,
        matched_index: Some(1),
    }];
    let response = region_heartbeat_response(&fixture.metadata, request);
    assert_eq!(argument_field(&response_error(response.header)), "progress");
    let route = fixture.metadata.get_region_by_id(region_id(5)).unwrap();
    assert_eq!(route.leader_term, Some(2));
}

#[tokio::test]
async fn test_store_heartbeat_rpc() {
    let dir = TempDir::new("store-heartbeat");
    let fixture = open(dir.path()).await;
    let scheduler = &fixture.scheduler;

    let response = scheduler
        .put_store(Request::new(native::PutStoreRequest {
            header: request_header(CLUSTER),
            store: Some(native_store(2)),
        }))
        .await
        .unwrap()
        .into_inner();
    success_header(response.header);

    let response = scheduler
        .store_heartbeat(Request::new(native::StoreHeartbeatRequest {
            header: request_header(CLUSTER),
            store_id: 2,
            capacity_bytes: 100,
            available_bytes: 40,
            replica_count: 3,
        }))
        .await
        .unwrap()
        .into_inner();
    success_header(response.header);
    assert_eq!(response.store_state, native::StoreState::Up as i32);
    assert!(response.scheduler_time_unix_ms > 0);

    let response = scheduler
        .store_heartbeat(Request::new(native::StoreHeartbeatRequest {
            header: request_header(CLUSTER),
            store_id: 2,
            capacity_bytes: 100,
            available_bytes: 200,
            replica_count: 3,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        argument_field(&response_error(response.header)),
        "available_bytes"
    );
    assert_eq!(response.scheduler_time_unix_ms, 0);
    assert_eq!(response.store_state, native::StoreState::Unspecified as i32);

    let response = scheduler
        .store_heartbeat(Request::new(native::StoreHeartbeatRequest {
            header: request_header(CLUSTER),
            store_id: 9,
            capacity_bytes: 100,
            available_bytes: 40,
            replica_count: 3,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(store_not_found(&response_error(response.header)), 9);
    assert_eq!(response.store_state, native::StoreState::Unspecified as i32);

    let response = scheduler
        .store_heartbeat(Request::new(native::StoreHeartbeatRequest {
            header: request_header(CLUSTER),
            store_id: 0,
            capacity_bytes: 100,
            available_bytes: 40,
            replica_count: 3,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(argument_field(&response_error(response.header)), "store_id");
}

#[tokio::test]
async fn test_region_query_rpcs() {
    let dir = TempDir::new("region-query");
    let fixture = open(dir.path()).await;
    let scheduler = &fixture.scheduler;

    let response = scheduler
        .get_region(Request::new(native::GetRegionRequest {
            header: request_header(CLUSTER),
            key: Bytes::from_static(b"/registry/key"),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(region_not_found(&response_error(response.header)), 0);
    assert!(response.route.is_none());

    let response = scheduler
        .get_region(Request::new(native::GetRegionRequest {
            header: request_header(CLUSTER),
            key: Bytes::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(argument_field(&response_error(response.header)), "key");

    let response = scheduler
        .get_region_by_id(Request::new(native::GetRegionByIdRequest {
            header: request_header(CLUSTER),
            region_id: 3,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(region_not_found(&response_error(response.header)), 3);
    assert!(response.route.is_none());

    let response = scheduler
        .get_region_by_id(Request::new(native::GetRegionByIdRequest {
            header: request_header(CLUSTER),
            region_id: 0,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        argument_field(&response_error(response.header)),
        "region_id"
    );

    bootstrapped(&fixture).await;

    let response = scheduler
        .get_region(Request::new(native::GetRegionRequest {
            header: request_header(CLUSTER),
            key: Bytes::from_static(b"/registry/key"),
        }))
        .await
        .unwrap()
        .into_inner();
    success_header(response.header);
    let route = response.route.unwrap();
    assert_eq!(route.region, Some(native_region(3, 4, 2)));
    assert_eq!(route.leader, None);
    assert_eq!(route.leader_term, None);

    let response = scheduler
        .get_region_by_id(Request::new(native::GetRegionByIdRequest {
            header: request_header(CLUSTER),
            region_id: 3,
        }))
        .await
        .unwrap()
        .into_inner();
    success_header(response.header);
    assert_eq!(
        response.route,
        Some(encode_route(RegionRoute {
            region: region_record(3, 4, 2),
            leader: None,
            leader_term: None,
        }))
    );

    let response = scheduler
        .get_region(Request::new(native::GetRegionRequest {
            header: request_header(CLUSTER),
            key: Bytes::from_static(b"/registry0"),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(region_not_found(&response_error(response.header)), 0);

    let applied = region_heartbeat_response(&fixture.metadata, heartbeat_request(3, 4, 2, 1));
    success_header(applied.header);
    assert_eq!(applied.region_id, 3);

    let response = scheduler
        .get_region(Request::new(native::GetRegionRequest {
            header: request_header(CLUSTER),
            key: Bytes::from_static(b"/registry/key"),
        }))
        .await
        .unwrap()
        .into_inner();
    success_header(response.header);
    let route = response.route.unwrap();
    assert_eq!(
        route.leader,
        Some(native::Peer {
            peer_id: 4,
            store_id: 2,
        })
    );
    assert_eq!(route.leader_term, Some(1));

    let response = scheduler
        .get_region_by_id(Request::new(native::GetRegionByIdRequest {
            header: request_header(CLUSTER),
            region_id: 9,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(region_not_found(&response_error(response.header)), 9);
}

#[tokio::test]
async fn test_scan_regions_rpc() {
    let dir = TempDir::new("scan-regions");
    let fixture = open(dir.path()).await;
    let scheduler = &fixture.scheduler;

    let response = scheduler
        .scan_regions(Request::new(native::ScanRegionsRequest {
            header: request_header(CLUSTER),
            start_key: None,
            end_key: None,
            limit: 10,
        }))
        .await
        .unwrap()
        .into_inner();
    success_header(response.header);
    assert!(response.routes.is_empty());
    assert!(!response.more);

    let response = scheduler
        .scan_regions(Request::new(native::ScanRegionsRequest {
            header: request_header(CLUSTER),
            start_key: None,
            end_key: None,
            limit: 0,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(argument_field(&response_error(response.header)), "limit");

    let response = scheduler
        .scan_regions(Request::new(native::ScanRegionsRequest {
            header: request_header(CLUSTER),
            start_key: None,
            end_key: None,
            limit: MAX_ALLOC_COUNT + 1,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(argument_field(&response_error(response.header)), "limit");
    assert!(response.routes.is_empty());
    assert!(!response.more);

    let response = scheduler
        .scan_regions(Request::new(native::ScanRegionsRequest {
            header: request_header(CLUSTER),
            start_key: Some(Bytes::from_static(b"/registry0")),
            end_key: Some(Bytes::from_static(b"/registry/")),
            limit: 10,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(argument_field(&response_error(response.header)), "end");

    bootstrapped(&fixture).await;

    let response = scheduler
        .scan_regions(Request::new(native::ScanRegionsRequest {
            header: request_header(CLUSTER),
            start_key: None,
            end_key: None,
            limit: 10,
        }))
        .await
        .unwrap()
        .into_inner();
    success_header(response.header);
    assert_eq!(
        response.routes,
        vec![encode_route(RegionRoute {
            region: region_record(3, 4, 2),
            leader: None,
            leader_term: None,
        })]
    );
    assert!(!response.more);

    let response = scheduler
        .scan_regions(Request::new(native::ScanRegionsRequest {
            header: request_header(CLUSTER),
            start_key: Some(Bytes::from_static(b"/registry0")),
            end_key: None,
            limit: 10,
        }))
        .await
        .unwrap()
        .into_inner();
    success_header(response.header);
    assert!(response.routes.is_empty());

    let response = scheduler
        .scan_regions(Request::new(native::ScanRegionsRequest {
            header: request_header(CLUSTER),
            start_key: Some(Bytes::from_static(b"/registry/a")),
            end_key: Some(Bytes::from_static(b"/registry/b")),
            limit: 10,
        }))
        .await
        .unwrap()
        .into_inner();
    success_header(response.header);
    assert_eq!(response.routes.len(), 1);
}

#[tokio::test]
async fn test_region_heartbeat_responses_match_input_order() {
    let dir = TempDir::new("heartbeat-order");
    let fixture = open(dir.path()).await;
    bootstrapped(&fixture).await;

    let (tx, mut rx) = mpsc::channel(1);
    let (input_tx, input_rx) = mpsc::channel(4);
    let handle = tokio::spawn(run_region_heartbeat(
        Arc::clone(&fixture.metadata),
        fixture.metadata.subscribe_fatal(),
        ReceiverStream::new(input_rx),
        tx,
    ));

    input_tx
        .send(Ok(heartbeat_request(3, 4, 2, 1)))
        .await
        .unwrap();
    let mut mismatched = heartbeat_request(3, 4, 2, 1);
    mismatched.header = request_header(CLUSTER + 1);
    input_tx.send(Ok(mismatched)).await.unwrap();
    input_tx
        .send(Ok(heartbeat_request(9, 4, 2, 1)))
        .await
        .unwrap();
    input_tx
        .send(Ok(heartbeat_request(3, 4, 2, 2)))
        .await
        .unwrap();
    drop(input_tx);

    let first = recv_response(&mut rx).await;
    success_header(first.header);
    assert_eq!(first.region_id, 3);

    let second = recv_response(&mut rx).await;
    assert_eq!(second.region_id, 0);
    assert_eq!(
        cluster_mismatch(&response_error(second.header)),
        (CLUSTER, CLUSTER + 1)
    );

    let third = recv_response(&mut rx).await;
    assert_eq!(third.region_id, 0);
    assert_eq!(region_not_found(&response_error(third.header)), 9);

    let fourth = recv_response(&mut rx).await;
    success_header(fourth.header);
    assert_eq!(fourth.region_id, 3);

    wait_until(|| handle.is_finished()).await;
    handle.await.unwrap();
    assert!(rx.recv().await.is_none());

    let route = fixture.metadata.get_region_by_id(region_id(3)).unwrap();
    assert_eq!(
        route.leader,
        Some(PeerRecord {
            id: peer_id(4),
            store_id: store_id(2),
        })
    );
    assert_eq!(route.leader_term, Some(2));
}

#[tokio::test]
async fn test_region_heartbeat_bounded_output() {
    let dir = TempDir::new("heartbeat-capacity");
    let fixture = open(dir.path()).await;
    bootstrapped(&fixture).await;

    let (tx, mut rx) = mpsc::channel(1);
    let (input_tx, input_rx) = mpsc::channel(4);
    let handle = tokio::spawn(run_region_heartbeat(
        Arc::clone(&fixture.metadata),
        fixture.metadata.subscribe_fatal(),
        ReceiverStream::new(input_rx),
        tx.clone(),
    ));

    for term in 1..=3 {
        input_tx
            .send(Ok(heartbeat_request(3, 4, 2, term)))
            .await
            .unwrap();
    }
    wait_until(|| tx.capacity() == 0 && input_tx.capacity() == 3).await;
    assert_eq!(input_tx.capacity(), 3);
    assert_eq!(rx.len(), 1);

    let first = recv_response(&mut rx).await;
    success_header(first.header);
    assert_eq!(first.region_id, 3);
    let second = recv_response(&mut rx).await;
    success_header(second.header);
    let third = recv_response(&mut rx).await;
    success_header(third.header);
    assert_eq!(input_tx.capacity(), 4);

    drop(input_tx);
    wait_until(|| handle.is_finished()).await;
    handle.await.unwrap();
    drop(tx);
    assert!(rx.recv().await.is_none());

    let route = fixture.metadata.get_region_by_id(region_id(3)).unwrap();
    assert_eq!(route.leader_term, Some(3));
}

#[tokio::test]
async fn test_region_heartbeat_fatal_terminates_idle_stream() {
    let dir = TempDir::new("heartbeat-fatal-idle");
    let fixture = open(dir.path()).await;
    bootstrapped(&fixture).await;

    let (tx, mut rx) = mpsc::channel(1);
    let (_input_tx, input_rx) = mpsc::channel(4);
    let handle = tokio::spawn(run_region_heartbeat(
        Arc::clone(&fixture.metadata),
        fixture.metadata.subscribe_fatal(),
        ReceiverStream::new(input_rx),
        tx,
    ));

    fixture
        .fatal
        .poison(HardStateOperation::Allocate, MetaStoreError::TrailingBytes);
    wait_until(|| handle.is_finished()).await;
    handle.await.unwrap();
    assert!(rx.recv().await.is_none());
}

#[tokio::test]
async fn test_region_heartbeat_fatal_terminates_active_stream() {
    let dir = TempDir::new("heartbeat-fatal-active");
    let fixture = open(dir.path()).await;
    bootstrapped(&fixture).await;

    let (tx, mut rx) = mpsc::channel(1);
    let (input_tx, input_rx) = mpsc::channel(4);
    let handle = tokio::spawn(run_region_heartbeat(
        Arc::clone(&fixture.metadata),
        fixture.metadata.subscribe_fatal(),
        ReceiverStream::new(input_rx),
        tx,
    ));

    input_tx
        .send(Ok(heartbeat_request(3, 4, 2, 1)))
        .await
        .unwrap();
    let first = recv_response(&mut rx).await;
    success_header(first.header);
    assert_eq!(first.region_id, 3);

    fixture
        .fatal
        .poison(HardStateOperation::PutStore, MetaStoreError::TrailingBytes);
    wait_until(|| handle.is_finished()).await;
    handle.await.unwrap();
    assert!(rx.recv().await.is_none());
    assert!(
        input_tx
            .send(Ok(heartbeat_request(3, 4, 2, 2)))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn test_region_heartbeat_input_close_terminates_stream() {
    let dir = TempDir::new("heartbeat-input-close");
    let fixture = open(dir.path()).await;
    bootstrapped(&fixture).await;

    let (tx, mut rx) = mpsc::channel(1);
    let (input_tx, input_rx) = mpsc::channel(4);
    let handle = tokio::spawn(run_region_heartbeat(
        Arc::clone(&fixture.metadata),
        fixture.metadata.subscribe_fatal(),
        ReceiverStream::new(input_rx),
        tx,
    ));

    input_tx
        .send(Ok(heartbeat_request(3, 4, 2, 1)))
        .await
        .unwrap();
    drop(input_tx);
    let first = recv_response(&mut rx).await;
    success_header(first.header);
    assert_eq!(first.region_id, 3);

    wait_until(|| handle.is_finished()).await;
    handle.await.unwrap();
    assert!(rx.recv().await.is_none());
}

#[tokio::test]
async fn test_region_heartbeat_input_error_terminates_stream() {
    let dir = TempDir::new("heartbeat-input-error");
    let fixture = open(dir.path()).await;
    bootstrapped(&fixture).await;

    let (tx, mut rx) = mpsc::channel(1);
    let (input_tx, input_rx) = mpsc::channel(4);
    let handle = tokio::spawn(run_region_heartbeat(
        Arc::clone(&fixture.metadata),
        fixture.metadata.subscribe_fatal(),
        ReceiverStream::new(input_rx),
        tx,
    ));

    input_tx
        .send(Err(Status::internal("transport failed")))
        .await
        .unwrap();
    wait_until(|| handle.is_finished()).await;
    handle.await.unwrap();
    assert!(rx.recv().await.is_none());
}

#[tokio::test]
async fn test_region_heartbeat_output_close_terminates_stream() {
    let dir = TempDir::new("heartbeat-output-close");
    let fixture = open(dir.path()).await;
    bootstrapped(&fixture).await;

    let (tx, rx) = mpsc::channel(1);
    drop(rx);
    let (input_tx, input_rx) = mpsc::channel(4);
    let handle = tokio::spawn(run_region_heartbeat(
        Arc::clone(&fixture.metadata),
        fixture.metadata.subscribe_fatal(),
        ReceiverStream::new(input_rx),
        tx,
    ));

    input_tx
        .send(Ok(heartbeat_request(3, 4, 2, 1)))
        .await
        .unwrap();
    wait_until(|| handle.is_finished()).await;
    handle.await.unwrap();
    assert!(
        input_tx
            .send(Ok(heartbeat_request(3, 4, 2, 2)))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn test_tso_stream_responses_match_input_order() {
    let dir = TempDir::new("tso-order");
    let fixture = open(dir.path()).await;
    let (tx, mut rx) = mpsc::channel(1);
    let (input_tx, input_rx) = mpsc::channel(1);
    let handle = tokio::spawn(run_tso_stream(
        Arc::clone(&fixture.metadata),
        fixture.metadata.subscribe_fatal(),
        Arc::clone(&fixture.tso),
        ReceiverStream::new(input_rx),
        tx,
    ));

    input_tx
        .send(Ok(tso_request(CLUSTER + 1, 1, false, 0)))
        .await
        .unwrap();
    let response = recv_tso_response(&mut rx).await.unwrap();
    assert_eq!(
        cluster_mismatch(&response_error(response.header)),
        (CLUSTER, CLUSTER + 1)
    );
    assert_eq!(
        (
            response.first_revision,
            response.count,
            response.current_revision
        ),
        (0, 0, 0)
    );

    let mut missing_header = tso_request(CLUSTER, 1, false, 0);
    missing_header.header = None;
    input_tx.send(Ok(missing_header)).await.unwrap();
    let response = recv_tso_response(&mut rx).await.unwrap();
    assert_eq!(argument_field(&response_error(response.header)), "header");

    input_tx
        .send(Ok(tso_request(CLUSTER, 1, true, 0)))
        .await
        .unwrap();
    let response = recv_tso_response(&mut rx).await.unwrap();
    assert_eq!(argument_field(&response_error(response.header)), "count");

    input_tx
        .send(Ok(tso_request(CLUSTER, 0, false, 0)))
        .await
        .unwrap();
    let response = recv_tso_response(&mut rx).await.unwrap();
    assert_eq!(argument_field(&response_error(response.header)), "count");

    input_tx
        .send(Ok(tso_request(CLUSTER, 0, true, -1)))
        .await
        .unwrap();
    let response = recv_tso_response(&mut rx).await.unwrap();
    assert_eq!(
        argument_field(&response_error(response.header)),
        "min_revision"
    );

    input_tx
        .send(Ok(tso_request(CLUSTER, 0, true, 0)))
        .await
        .unwrap();
    let response = recv_tso_response(&mut rx).await.unwrap();
    success_header(response.header);
    assert_eq!(
        (
            response.first_revision,
            response.count,
            response.current_revision
        ),
        (0, 0, 1)
    );

    input_tx
        .send(Ok(tso_request(CLUSTER, 0, true, 5)))
        .await
        .unwrap();
    let response = recv_tso_response(&mut rx).await.unwrap();
    success_header(response.header);
    assert_eq!(
        (
            response.first_revision,
            response.count,
            response.current_revision
        ),
        (0, 0, 5)
    );

    input_tx
        .send(Ok(tso_request(CLUSTER, u32::MAX, false, 5)))
        .await
        .unwrap();
    let response = recv_tso_response(&mut rx).await.unwrap();
    success_header(response.header);
    assert_eq!(
        (
            response.first_revision,
            response.count,
            response.current_revision
        ),
        (6, u32::MAX, 5 + i64::from(u32::MAX))
    );

    drop(input_tx);
    wait_until(|| handle.is_finished()).await;
    handle.await.unwrap();
    assert!(rx.recv().await.is_none());
}

#[tokio::test]
async fn test_tso_stream_bounded_output() {
    let dir = TempDir::new("tso-bounded-output");
    let fixture = open(dir.path()).await;
    let (tx, mut rx) = mpsc::channel(1);
    let (input_tx, input_rx) = mpsc::channel(1);
    let handle = tokio::spawn(run_tso_stream(
        Arc::clone(&fixture.metadata),
        fixture.metadata.subscribe_fatal(),
        Arc::clone(&fixture.tso),
        ReceiverStream::new(input_rx),
        tx.clone(),
    ));

    for min_revision in 1..=3 {
        input_tx
            .send(Ok(tso_request(CLUSTER, 0, true, min_revision)))
            .await
            .unwrap();
    }
    wait_until(|| tx.capacity() == 0 && input_tx.capacity() == 0).await;
    assert_eq!(rx.len(), 1);

    for expected_revision in 1..=3 {
        let response = recv_tso_response(&mut rx).await.unwrap();
        success_header(response.header);
        assert_eq!(response.current_revision, expected_revision);
    }

    drop(input_tx);
    wait_until(|| handle.is_finished()).await;
    handle.await.unwrap();
    drop(tx);
    assert!(rx.recv().await.is_none());
}

#[tokio::test]
async fn test_tso_stream_output_close_does_not_reclaim_allocated_revision() {
    let dir = TempDir::new("tso-output-close");
    let fixture = open(dir.path()).await;
    let (tx, rx) = mpsc::channel(1);
    drop(rx);
    let (input_tx, input_rx) = mpsc::channel(1);
    let handle = tokio::spawn(run_tso_stream(
        Arc::clone(&fixture.metadata),
        fixture.metadata.subscribe_fatal(),
        Arc::clone(&fixture.tso),
        ReceiverStream::new(input_rx),
        tx,
    ));

    input_tx
        .send(Ok(tso_request(CLUSTER, 1, false, 0)))
        .await
        .unwrap();
    wait_until(|| handle.is_finished()).await;
    handle.await.unwrap();
    assert_eq!(fixture.tso.peek(0).await.unwrap(), 2);
    assert!(
        input_tx
            .send(Ok(tso_request(CLUSTER, 1, false, 0)))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn test_tso_stream_task_panic_reports_fatal_without_waiter() {
    let dir = TempDir::new("tso-task-panic");
    let fixture = open(dir.path()).await;
    let task = tokio::spawn(async {
        panic!("TSO stream task failed");
    });
    supervise_tso_task(Arc::clone(&fixture.metadata), task);

    wait_until(|| fixture.fatal.error().is_some()).await;
    let error = fixture.fatal.error().unwrap();
    assert!(error.to_string().contains("Tso"));
    assert!(fixture.metadata.ensure_serving().is_err());
}

#[tokio::test]
async fn test_tso_stream_fatal_terminates_idle_stream() {
    let dir = TempDir::new("tso-fatal-idle");
    let fixture = open(dir.path()).await;
    let (tx, mut rx) = mpsc::channel(1);
    let (_input_tx, input_rx) = mpsc::channel(1);
    let handle = tokio::spawn(run_tso_stream(
        Arc::clone(&fixture.metadata),
        fixture.metadata.subscribe_fatal(),
        Arc::clone(&fixture.tso),
        ReceiverStream::new(input_rx),
        tx,
    ));

    fixture
        .fatal
        .poison(HardStateOperation::Tso, MetaStoreError::TrailingBytes);
    wait_until(|| handle.is_finished()).await;
    handle.await.unwrap();
    assert!(rx.recv().await.is_none());
}

#[tokio::test]
async fn test_tso_stream_fatal_unblocks_backpressured_error() {
    let dir = TempDir::new("tso-fatal-backpressure");
    let fixture = open(dir.path()).await;
    let (tx, mut rx) = mpsc::channel(1);
    let (input_tx, input_rx) = mpsc::channel(1);
    let handle = tokio::spawn(run_tso_stream(
        Arc::clone(&fixture.metadata),
        fixture.metadata.subscribe_fatal(),
        Arc::clone(&fixture.tso),
        ReceiverStream::new(input_rx),
        tx.clone(),
    ));

    input_tx
        .send(Ok(tso_request(CLUSTER, 0, true, 0)))
        .await
        .unwrap();
    input_tx
        .send(Err(Status::internal("transport failed")))
        .await
        .unwrap();
    wait_until(|| tx.capacity() == 0 && input_tx.capacity() == 1).await;
    fixture
        .fatal
        .poison(HardStateOperation::Tso, MetaStoreError::TrailingBytes);
    wait_until(|| handle.is_finished()).await;
    handle.await.unwrap();

    assert_eq!(rx.len(), 1);
    let response = recv_tso_response(&mut rx).await.unwrap();
    success_header(response.header);
    assert_eq!(response.current_revision, 1);
    drop(tx);
    assert!(rx.recv().await.is_none());
}
