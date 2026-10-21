use std::fs;
use std::io::ErrorKind;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use kubemeta_proto::kubemeta as native;
use kubemeta_proto::kubemeta::scheduler_client::SchedulerClient;
use tokio::sync::{mpsc, oneshot};
use tonic::codegen::tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Channel, Endpoint};

use super::*;
use crate::error::{HardStateOperation, MetaStoreError};

const CLUSTER: u64 = 7;
const ADVERTISE: &str = "127.0.0.1:2380";

static DIR_COUNTER: AtomicU32 = AtomicU32::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(tag: &str) -> Self {
        let id = DIR_COUNTER.fetch_add(1, Ordering::SeqCst);
        let path = std::env::temp_dir().join(format!(
            "kubemeta-scheduler-server-{}-{id}-{tag}",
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

fn ephemeral_v4() -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn ephemeral_v6() -> SocketAddr {
    SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 0)
}

fn config(address: SocketAddr, dir: &Path) -> Config {
    Config::new(CLUSTER, address, ADVERTISE, dir.to_path_buf()).unwrap()
}

async fn connect(address: SocketAddr) -> tokio::net::TcpStream {
    for _ in 0..100_000 {
        if let Ok(stream) = tokio::net::TcpStream::connect(address).await {
            return stream;
        }
        tokio::task::yield_now().await;
    }
    panic!("scheduler endpoint did not start listening");
}

async fn connect_channel(address: SocketAddr) -> Channel {
    let endpoint = Endpoint::from_shared(format!("http://{address}")).unwrap();
    for _ in 0..100_000 {
        if let Ok(channel) = endpoint.connect().await {
            return channel;
        }
        tokio::task::yield_now().await;
    }
    panic!("scheduler endpoint did not accept gRPC connections");
}

fn tso_request(
    cluster_id: Option<u64>,
    count: u32,
    peek: bool,
    min_revision: i64,
) -> native::TsoRequest {
    native::TsoRequest {
        header: cluster_id.map(|cluster_id| native::RequestHeader { cluster_id }),
        count,
        peek,
        min_revision,
    }
}

fn take_tso_error(response: native::TsoResponse) -> native::Error {
    let header = response.header.expect("TSO responses carry a header");
    assert_eq!(header.cluster_id, CLUSTER);
    let error = header.error.expect("invalid TSO requests carry an error");
    assert_eq!(
        (
            response.first_revision,
            response.count,
            response.current_revision
        ),
        (0, 0, 0)
    );
    error
}

fn tso_argument_field(error: &native::Error) -> String {
    match &error.kind {
        Some(native::error::Kind::InvalidRequest(request)) => match &request.cause {
            Some(native::invalid_request::Cause::Argument(argument)) => argument.field.clone(),
            other => panic!("expected an invalid argument, got {other:?}"),
        },
        other => panic!("expected an invalid request, got {other:?}"),
    }
}

fn tso_cluster_mismatch(error: &native::Error) -> (u64, u64) {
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

#[tokio::test]
async fn test_bind_conflict() {
    let blocker = tokio::net::TcpListener::bind(ephemeral_v4()).await.unwrap();
    let address = blocker.local_addr().unwrap();
    let dir = TempDir::new("bind-conflict");

    let error = match start(config(address, dir.path())).await {
        Ok(_) => panic!("occupied listen address must be rejected"),
        Err(error) => error,
    };
    match error {
        StartupError::Io(source) => assert_eq!(source.kind(), ErrorKind::AddrInUse),
        other => panic!("occupied listen address must fail with a bind I/O error, got {other:?}"),
    }
    assert!(!dir.path().exists());

    drop(blocker);
    let server = start(config(address, dir.path())).await.unwrap();
    assert_eq!(server.local_addr(), address);
}

#[tokio::test]
async fn test_reserve_rebinds_over_time_wait_sockets() {
    let listener = std::net::TcpListener::bind(ephemeral_v4()).unwrap();
    let address = listener.local_addr().unwrap();
    let client = std::net::TcpStream::connect(address).unwrap();
    let (accepted, _) = listener.accept().unwrap();
    drop(listener);
    drop(accepted);
    drop(client);

    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    loop {
        let plain = tokio::net::TcpSocket::new_v4().unwrap();
        match plain.bind(address) {
            Ok(()) => {
                if std::time::Instant::now() >= deadline {
                    panic!("no TIME-WAIT socket appeared on {address} to exercise rebind");
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(error) => {
                assert_eq!(error.kind(), ErrorKind::AddrInUse);
                break;
            }
        }
    }

    let socket = reserve(address);
    assert!(
        socket.is_ok(),
        "reserve must rebind while a TIME-WAIT socket holds the port: {socket:?}"
    );
}

#[tokio::test]
async fn test_local_addr_ipv4() {
    let dir = TempDir::new("local-addr-v4");
    let server = start(config(ephemeral_v4(), dir.path())).await.unwrap();
    let address = server.local_addr();
    assert_eq!(address.ip(), IpAddr::V4(Ipv4Addr::LOCALHOST));
    assert_ne!(address.port(), 0);
}

#[tokio::test]
async fn test_local_addr_ipv6() {
    let dir = TempDir::new("local-addr-v6");
    let server = start(config(ephemeral_v6(), dir.path())).await.unwrap();
    let address = server.local_addr();
    assert_eq!(address.ip(), IpAddr::V6(Ipv6Addr::LOCALHOST));
    assert_ne!(address.port(), 0);
}

#[tokio::test]
async fn test_start_reserves_before_serve() {
    let dir = TempDir::new("reserve");
    let server = start(config(ephemeral_v4(), dir.path())).await.unwrap();
    let address = server.local_addr();
    assert!(tokio::net::TcpStream::connect(address).await.is_err());
    let competitor = tokio::net::TcpSocket::new_v4().unwrap();
    assert!(competitor.bind(address).is_err());
    server.serve(async {}).await.unwrap();
}

#[tokio::test]
async fn test_serve_listen() {
    let dir = TempDir::new("serve-listen");
    let server = start(config(ephemeral_v4(), dir.path())).await.unwrap();
    let address = server.local_addr();
    assert!(tokio::net::TcpStream::connect(address).await.is_err());

    let (shutdown, shutdown_receiver) = oneshot::channel();
    let handle = tokio::spawn(server.serve(async move {
        let _ = shutdown_receiver.await;
    }));

    let connected = connect(address).await;
    assert!(
        tokio::net::TcpListener::bind(address).await.is_err(),
        "an active listener must keep rejecting competing binds"
    );
    drop(connected);
    let _ = shutdown.send(());
    handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn test_serve_exit() {
    let dir = TempDir::new("serve-exit");
    let server = start(config(ephemeral_v4(), dir.path())).await.unwrap();
    let address = server.local_addr();
    server.serve(async {}).await.unwrap();
    let rebound = tokio::net::TcpListener::bind(address).await.unwrap();
    assert_eq!(rebound.local_addr().unwrap(), address);
}

#[tokio::test]
async fn test_serve_fatal() {
    let dir = TempDir::new("serve-fatal");
    let server = start(config(ephemeral_v4(), dir.path())).await.unwrap();
    let first = server
        .fatal
        .poison(HardStateOperation::Allocate, MetaStoreError::TrailingBytes);
    let error = server
        .serve(std::future::pending::<()>())
        .await
        .expect_err("a poisoned instance must stop serving");
    match error {
        ServeError::Fatal(error) => {
            assert!(std::sync::Arc::ptr_eq(&error, &first));
            assert!(error.to_string().contains("Allocate"));
        }
        other => panic!("poisoned instance must serve-fail with the fatal error, got {other:?}"),
    }
}

#[tokio::test]
async fn test_serve_fatal_priority() {
    let dir = TempDir::new("serve-fatal-priority");
    let server = start(config(ephemeral_v4(), dir.path())).await.unwrap();
    let first = server
        .fatal
        .poison(HardStateOperation::Allocate, MetaStoreError::TrailingBytes);
    server
        .fatal
        .poison(HardStateOperation::PutStore, MetaStoreError::TrailingBytes);
    let error = server
        .serve(async {})
        .await
        .expect_err("the first fatal error must outrank external shutdown");
    match error {
        ServeError::Fatal(error) => assert!(std::sync::Arc::ptr_eq(&error, &first)),
        other => panic!("fatal must outrank external shutdown, got {other:?}"),
    }
}

#[tokio::test]
async fn test_serve_tso_stream() {
    let dir = TempDir::new("serve-tso");
    let server = start(config(ephemeral_v4(), dir.path())).await.unwrap();
    let address = server.local_addr();
    let (shutdown, shutdown_receiver) = oneshot::channel();
    let handle = tokio::spawn(server.serve(async move {
        let _ = shutdown_receiver.await;
    }));
    let mut client = SchedulerClient::new(connect_channel(address).await);
    let mut second_client = SchedulerClient::new(connect_channel(address).await);
    let (request_tx, request_rx) = mpsc::channel(1);
    let response = client.tso(ReceiverStream::new(request_rx)).await.unwrap();
    let mut responses = response.into_inner();
    let (second_request_tx, second_request_rx) = mpsc::channel(1);
    let second_response = second_client
        .tso(ReceiverStream::new(second_request_rx))
        .await
        .unwrap();
    let mut second_responses = second_response.into_inner();

    request_tx
        .send(tso_request(Some(CLUSTER + 1), 1, false, 0))
        .await
        .unwrap();
    let rejected = responses.message().await.unwrap().unwrap();
    assert_eq!(
        tso_cluster_mismatch(&take_tso_error(rejected)),
        (CLUSTER, CLUSTER + 1)
    );

    request_tx
        .send(tso_request(None, 1, false, 0))
        .await
        .unwrap();
    assert_eq!(
        tso_argument_field(&take_tso_error(responses.message().await.unwrap().unwrap())),
        "header"
    );

    request_tx
        .send(tso_request(Some(CLUSTER), 1, true, 0))
        .await
        .unwrap();
    assert_eq!(
        tso_argument_field(&take_tso_error(responses.message().await.unwrap().unwrap())),
        "count"
    );

    request_tx
        .send(tso_request(Some(CLUSTER), 0, false, 0))
        .await
        .unwrap();
    assert_eq!(
        tso_argument_field(&take_tso_error(responses.message().await.unwrap().unwrap())),
        "count"
    );

    request_tx
        .send(tso_request(Some(CLUSTER), 0, true, -1))
        .await
        .unwrap();
    assert_eq!(
        tso_argument_field(&take_tso_error(responses.message().await.unwrap().unwrap())),
        "min_revision"
    );

    request_tx
        .send(tso_request(Some(CLUSTER), 0, true, 0))
        .await
        .unwrap();
    let peek = responses.message().await.unwrap().unwrap();
    let peek_header = peek.header.expect("TSO responses carry a header");
    assert_eq!(peek_header.cluster_id, CLUSTER);
    assert!(peek_header.error.is_none());
    assert_eq!(
        (peek.first_revision, peek.count, peek.current_revision),
        (0, 0, 1)
    );

    request_tx
        .send(tso_request(Some(CLUSTER), u32::MAX, false, 1))
        .await
        .unwrap();
    second_request_tx
        .send(tso_request(Some(CLUSTER), 2, false, 1))
        .await
        .unwrap();
    let allocation = responses.message().await.unwrap().unwrap();
    let allocation_header = allocation.header.expect("TSO responses carry a header");
    assert_eq!(allocation_header.cluster_id, CLUSTER);
    assert!(allocation_header.error.is_none());
    let second_allocation = second_responses.message().await.unwrap().unwrap();
    let second_allocation_header = second_allocation
        .header
        .expect("TSO responses carry a header");
    assert_eq!(second_allocation_header.cluster_id, CLUSTER);
    assert!(second_allocation_header.error.is_none());
    assert_eq!(allocation.count, u32::MAX);
    assert_eq!(second_allocation.count, 2);
    assert_eq!(
        allocation.current_revision,
        allocation.first_revision + i64::from(allocation.count) - 1
    );
    assert_eq!(
        second_allocation.current_revision,
        second_allocation.first_revision + i64::from(second_allocation.count) - 1
    );
    assert!(
        allocation.current_revision < second_allocation.first_revision
            || second_allocation.current_revision < allocation.first_revision
    );

    drop(request_tx);
    drop(second_request_tx);
    assert!(responses.message().await.unwrap().is_none());
    assert!(second_responses.message().await.unwrap().is_none());
    let _ = shutdown.send(());
    handle.await.unwrap().unwrap();
}
