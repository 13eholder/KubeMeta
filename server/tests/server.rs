use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};

use prost::Message;
use proto::etcdserverpb::compare::{CompareResult, CompareTarget, TargetUnion};
use proto::etcdserverpb::kv_client::KvClient;
use proto::etcdserverpb::lease_client::LeaseClient;
use proto::etcdserverpb::maintenance_client::MaintenanceClient;
use proto::etcdserverpb::request_op::Request as RequestUnion;
use proto::etcdserverpb::response_op::Response as ResponseUnion;
use proto::etcdserverpb::watch_client::WatchClient;
use proto::etcdserverpb::{
    Compare, LeaseGrantRequest, PutRequest, RangeRequest, RequestHeader, RequestOp, StatusRequest,
    TxnRequest, WatchRequest,
};
use server::{Config, Server};
use tokio::sync::oneshot;
use tonic::Code;
use tonic::codegen::tokio_stream;
use tonic::transport::{Channel, Endpoint};

const KEY: &[u8] = b"/registry/pods/default/pod-a";
const EXPLICIT_ROUTING_METADATA: &str = "explicit routing metadata is not supported";

/// 测试使用唯一目录，满足当前可信配置与 pristine data_dir 前置条件。
static DIR_COUNTER: AtomicU32 = AtomicU32::new(0);

fn unique_dir(tag: &str) -> PathBuf {
    let id = DIR_COUNTER.fetch_add(1, Ordering::SeqCst);
    std::env::temp_dir().join(format!("kubemeta-it-{}-{id}-{tag}", std::process::id()))
}

fn compare(mod_revision: i64) -> Compare {
    Compare {
        result: CompareResult::Equal as i32,
        target: CompareTarget::Mod as i32,
        key: KEY.to_vec(),
        target_union: Some(TargetUnion::ModRevision(mod_revision)),
        ..Default::default()
    }
}

fn put(value: &[u8]) -> RequestOp {
    RequestOp {
        request: Some(RequestUnion::RequestPut(PutRequest {
            key: KEY.to_vec(),
            value: value.to_vec(),
            ..Default::default()
        })),
    }
}

fn get() -> RequestOp {
    RequestOp {
        request: Some(RequestUnion::RequestRange(RangeRequest {
            key: KEY.to_vec(),
            ..Default::default()
        })),
    }
}

fn txn(compare_revision: i64, value: &[u8], failure: Vec<RequestOp>) -> TxnRequest {
    TxnRequest {
        compare: vec![compare(compare_revision)],
        success: vec![put(value)],
        failure,
        header: None,
    }
}

fn request_header(cluster_id: u64, member_id: u64, region_id: u64) -> RequestHeader {
    RequestHeader {
        cluster_id,
        member_id,
        region_id,
    }
}

struct TestConfig {
    config: Config,
    data_dir: PathBuf,
    snap_dir: PathBuf,
}

fn server_config(listen_address: SocketAddr) -> TestConfig {
    let data_dir = unique_dir("data");
    let snap_dir = unique_dir("snap");
    let config = Config::new(listen_address, data_dir.clone(), snap_dir.clone(), 1, 1);
    TestConfig {
        config,
        data_dir,
        snap_dir,
    }
}

async fn start_server() -> (
    Channel,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<anyhow::Result<()>>,
) {
    let config = server_config(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0));
    let server = Server::bind(config.config).await.unwrap();
    let address = server.local_addr();
    assert_ne!(address.port(), 0);

    let (shutdown, shutdown_receiver) = oneshot::channel();
    let server_task = tokio::spawn(server.serve(async move {
        let _ = shutdown_receiver.await;
    }));

    let channel = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    (channel, shutdown, server_task)
}

#[tokio::test]
async fn test_bind_conflict_preserves_fresh_directories() {
    let blocker =
        tokio::net::TcpListener::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
            .await
            .unwrap();
    let address = blocker.local_addr().unwrap();
    let TestConfig {
        config,
        data_dir,
        snap_dir,
    } = server_config(address);

    let error = match Server::bind(config.clone()).await {
        Ok(_) => panic!("occupied listener address must be rejected"),
        Err(error) => error,
    };
    assert!(
        error
            .downcast_ref::<std::io::Error>()
            .is_some_and(|source| source.kind() == std::io::ErrorKind::AddrInUse)
    );
    assert!(!data_dir.exists());
    assert!(!snap_dir.exists());

    drop(blocker);
    let server = Server::bind(config).await.unwrap();
    assert_eq!(server.local_addr(), address);
}

fn assert_routing_rejected(status: tonic::Status) {
    assert_eq!(status.code(), Code::Unimplemented);
    assert_eq!(status.message(), EXPLICIT_ROUTING_METADATA);
}

async fn key_exists(kv: &mut KvClient<Channel>, key: &[u8]) -> bool {
    kv.range(RangeRequest {
        key: key.to_vec(),
        count_only: true,
        ..Default::default()
    })
    .await
    .unwrap()
    .into_inner()
    .count
        > 0
}

#[tokio::test]
async fn test_server_txn_range() {
    let (channel, shutdown, server_task) = start_server().await;
    let mut kv = KvClient::new(channel.clone());

    let created = kv
        .txn(txn(0, b"v1", Vec::new()))
        .await
        .unwrap()
        .into_inner();
    assert!(created.succeeded);
    let created_revision = created.header.as_ref().unwrap().revision;
    assert!(created_revision > 0);
    let Some(ResponseUnion::ResponsePut(response)) = created.responses[0].response.as_ref() else {
        panic!("create must return a put response");
    };
    assert_eq!(response.header.as_ref().unwrap().revision, created_revision);

    let range = kv
        .range(RangeRequest {
            key: KEY.to_vec(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(range.header.as_ref().unwrap().revision, created_revision);
    assert_eq!(range.header.as_ref().unwrap().region_id, 1);
    assert_eq!(range.kvs.len(), 1);
    assert_eq!(range.kvs[0].value, b"v1");

    let failed = kv
        .txn(txn(created_revision.saturating_add(10), b"v2", vec![get()]))
        .await
        .unwrap()
        .into_inner();
    assert!(!failed.succeeded);
    assert_eq!(failed.header.as_ref().unwrap().revision, created_revision);
    let Some(ResponseUnion::ResponseRange(response)) = failed.responses[0].response.as_ref() else {
        panic!("compare failure must return a range response");
    };
    assert_eq!(response.header.as_ref().unwrap().revision, created_revision);
    assert_eq!(response.kvs[0].value, b"v1");

    let future = kv
        .range(RangeRequest {
            key: KEY.to_vec(),
            revision: created_revision.saturating_add(1),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(future.code(), Code::OutOfRange);
    assert_eq!(
        future.message(),
        "etcdserver: mvcc: required revision is a future revision"
    );

    let mut leased = txn(created_revision, b"v2", vec![get()]);
    let Some(RequestUnion::RequestPut(put)) = leased.success[0].request.as_mut() else {
        panic!("leased transaction must contain put");
    };
    put.lease = 7;
    let lease_put_error = kv.txn(leased).await.unwrap_err();
    assert_eq!(lease_put_error.code(), Code::InvalidArgument);

    let updated = kv
        .txn(txn(created_revision, b"v2", vec![get()]))
        .await
        .unwrap()
        .into_inner();
    assert!(updated.succeeded);
    let updated_revision = updated.header.as_ref().unwrap().revision;
    assert!(updated_revision > created_revision);

    let historical = kv
        .range(RangeRequest {
            key: KEY.to_vec(),
            revision: created_revision,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        historical.header.as_ref().unwrap().revision,
        updated_revision
    );
    assert_eq!(historical.count, 1);
    assert!(!historical.more);
    assert_eq!(historical.kvs, range.kvs);

    let current = kv
        .range(RangeRequest {
            key: KEY.to_vec(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(current.header.as_ref().unwrap().revision, updated_revision);
    assert_eq!(current.kvs.len(), 1);
    assert_eq!(current.kvs[0].value, b"v2");
    assert_eq!(current.kvs[0].create_revision, created_revision);
    assert_eq!(current.kvs[0].mod_revision, updated_revision);
    assert_eq!(current.kvs[0].version, 2);

    let put_error = kv.put(PutRequest::default()).await.unwrap_err();
    assert_eq!(put_error.code(), Code::Unimplemented);

    let mut lease = LeaseClient::new(channel.clone());
    let lease_error = lease
        .lease_grant(LeaseGrantRequest {
            ttl: 60,
            id: 0,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(lease_error.code(), Code::Unimplemented);

    let mut maintenance = MaintenanceClient::new(channel.clone());
    let maintenance_error = maintenance
        .status(StatusRequest::default())
        .await
        .unwrap_err();
    assert_eq!(maintenance_error.code(), Code::Unimplemented);

    let mut watch = WatchClient::new(channel);
    let watch_error = watch
        .watch(tokio_stream::iter(Vec::<WatchRequest>::new()))
        .await
        .unwrap_err();
    assert_eq!(watch_error.code(), Code::Unimplemented);

    shutdown.send(()).unwrap();
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn test_server_rejects_explicit_routing_metadata() {
    let (channel, shutdown, server_task) = start_server().await;
    let mut kv = KvClient::new(channel);

    // 固定外部字段号（header=1、key=2）而不是用同一生成类型构造后自证编码：
    // 若请求头未移到首位或 key 未顺延，这里会解码出错误的字段。
    let mut wire = vec![0x0A, 0x02, 0x18, 0x01, 0x12];
    wire.push(u8::try_from(KEY.len()).unwrap());
    wire.extend_from_slice(KEY);
    let decoded = RangeRequest::decode(wire.as_slice()).unwrap();
    assert_eq!(decoded.key, KEY);
    assert_routing_rejected(kv.range(decoded).await.unwrap_err());
    assert!(!key_exists(&mut kv, KEY).await);

    // 每个身份字段单独设置为非零值都必须被拒绝，不能静默忽略后照常执行。
    for header in [
        request_header(1, 0, 0),
        request_header(0, 1, 0),
        request_header(0, 0, 1),
        request_header(1, 2, 3),
    ] {
        let error = kv
            .range(RangeRequest {
                key: KEY.to_vec(),
                header: Some(header),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_routing_rejected(error);
    }

    // 定向元数据优先于业务校验：serializable 本身会返回 InvalidArgument。
    let error = kv
        .range(RangeRequest {
            key: KEY.to_vec(),
            serializable: true,
            header: Some(request_header(0, 0, 1)),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_routing_rejected(error);

    let mut rooted = txn(0, b"v1", Vec::new());
    rooted.header = Some(request_header(1, 0, 0));
    assert_routing_rejected(kv.txn(rooted).await.unwrap_err());
    assert!(!key_exists(&mut kv, KEY).await);

    // Txn 成功分支内的显式目标
    let mut success_branch = txn(0, b"v1", Vec::new());
    let Some(RequestUnion::RequestPut(put_request)) = success_branch.success[0].request.as_mut()
    else {
        panic!("transaction must contain put");
    };
    put_request.header = Some(request_header(0, 1, 0));
    assert_routing_rejected(kv.txn(success_branch).await.unwrap_err());
    assert!(!key_exists(&mut kv, KEY).await);

    // compare 命中时失败分支不会执行，但其中的显式目标仍必须被拒绝。
    let mut failure_branch = txn(0, b"v1", vec![get()]);
    let Some(RequestUnion::RequestRange(range_request)) =
        failure_branch.failure[0].request.as_mut()
    else {
        panic!("transaction failure must contain range");
    };
    range_request.header = Some(request_header(0, 0, 3));
    assert_routing_rejected(kv.txn(failure_branch).await.unwrap_err());
    assert!(!key_exists(&mut kv, KEY).await);

    // 嵌套 Txn 由形状校验无条件拒绝（InvalidArgument）；
    // 分支内携带的显式路由目标随请求一并被拒绝，不产生写入。
    for nested_in_success in [true, false] {
        let nested = TxnRequest {
            compare: vec![compare(0)],
            success: vec![put(b"v1")],
            failure: Vec::new(),
            header: Some(request_header(0, 4, 0)),
        };
        let operations = vec![RequestOp {
            request: Some(RequestUnion::RequestTxn(nested)),
        }];
        let (success, failure) = if nested_in_success {
            (operations, Vec::new())
        } else {
            (vec![put(b"v1")], operations)
        };
        let outer = TxnRequest {
            compare: vec![compare(0)],
            success,
            failure,
            header: None,
        };
        let error = kv.txn(outer).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument);
        assert!(!key_exists(&mut kv, KEY).await);
    }

    // 非法业务形状同样不能掩盖定向元数据：compare 数量不合法本身会返回 InvalidArgument。
    let error = kv
        .txn(TxnRequest {
            compare: Vec::new(),
            success: vec![put(b"v1")],
            failure: Vec::new(),
            header: Some(request_header(0, 0, 5)),
        })
        .await
        .unwrap_err();
    assert_routing_rejected(error);

    // 无 header 的请求仍能读写，且响应不伪造 Region 身份。
    let created = kv
        .txn(txn(0, b"v1", Vec::new()))
        .await
        .unwrap()
        .into_inner();
    assert!(created.succeeded);
    let created_header = created.header.as_ref().unwrap();
    assert_eq!(created_header.region_id, 1);
    // 空状态的第一次成功写入是 revision 1：此前被拒绝的请求都没有推进 MVCC。
    assert_eq!(created_header.revision, 1);

    let read = kv
        .range(RangeRequest {
            key: KEY.to_vec(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(read.kvs.len(), 1);
    assert_eq!(read.kvs[0].value, b"v1");
    let read_header = read.header.as_ref().unwrap();
    assert_eq!(read_header.region_id, 1);
    assert_eq!(read_header.revision, created_header.revision);

    // 空 header（三字段均为零）保持现有请求行为。
    let empty_header = kv
        .range(RangeRequest {
            key: KEY.to_vec(),
            header: Some(RequestHeader::default()),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(empty_header.kvs, read.kvs);

    shutdown.send(()).unwrap();
    server_task.await.unwrap().unwrap();
}

fn create_txn(key: &[u8], value: &[u8]) -> TxnRequest {
    TxnRequest {
        compare: vec![compare_on(key, 0)],
        success: vec![RequestOp {
            request: Some(RequestUnion::RequestPut(PutRequest {
                key: key.to_vec(),
                value: value.to_vec(),
                ..Default::default()
            })),
        }],
        failure: Vec::new(),
        header: None,
    }
}

fn compare_on(key: &[u8], mod_revision: i64) -> Compare {
    Compare {
        result: CompareResult::Equal as i32,
        target: CompareTarget::Mod as i32,
        key: key.to_vec(),
        target_union: Some(TargetUnion::ModRevision(mod_revision)),
        ..Default::default()
    }
}

/// 业务回归（ADR-030 验收）：16 并发条件写全部成功、revision 唯一；
/// 时延比例仅作观测记录，不作门禁（形状证明在 crate 内 gate 单测）。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_concurrent_txn_pipelined() {
    let (channel, shutdown, server_task) = start_server().await;
    let mut kv = KvClient::new(channel);

    let keys = (0..16)
        .map(|i| format!("/registry/pods/default/pod-{i}").into_bytes())
        .collect::<Vec<_>>();

    // 预热：建立连接并完成首次 fsync，使观测比例反映稳态而非冷启动。
    let warmed = kv
        .txn(create_txn(b"/registry/pods/default/pod-warm", b"warm"))
        .await
        .unwrap()
        .into_inner();
    assert!(warmed.succeeded);

    let concurrent_started = std::time::Instant::now();
    let mut tasks = Vec::new();
    for (index, key) in keys.iter().enumerate() {
        let mut kv = kv.clone();
        let key = key.clone();
        tasks.push(tokio::spawn(async move {
            let created = kv.txn(create_txn(&key, b"v1")).await.unwrap().into_inner();
            assert!(created.succeeded);
            (index, created.header.as_ref().unwrap().revision)
        }));
    }
    let mut revisions = Vec::new();
    for task in tasks {
        revisions.push(task.await.unwrap().1);
    }
    let concurrent_elapsed = concurrent_started.elapsed();
    assert_eq!(revisions.len(), 16);
    let mut unique = revisions.clone();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(
        unique.len(),
        16,
        "concurrent writes must own unique revisions"
    );

    let serial_started = std::time::Instant::now();
    for (index, key) in keys.iter().enumerate() {
        // 并发创建使各 key 的 mod_revision 唯一但不恒为 1：先读回实际值再条件更新。
        let current = kv
            .range(RangeRequest {
                key: key.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        let mod_revision = current.kvs[0].mod_revision;
        let updated = kv
            .txn(TxnRequest {
                compare: vec![compare_on(key, mod_revision)],
                success: vec![RequestOp {
                    request: Some(RequestUnion::RequestPut(PutRequest {
                        key: key.clone(),
                        value: format!("v2-{index}").into_bytes(),
                        ..Default::default()
                    })),
                }],
                // k8s 更新形状：失败分支回读同一 key（convert 形状表）。
                failure: vec![RequestOp {
                    request: Some(RequestUnion::RequestRange(RangeRequest {
                        key: key.clone(),
                        ..Default::default()
                    })),
                }],
                header: None,
            })
            .await
            .unwrap()
            .into_inner();
        assert!(updated.succeeded);
    }
    let serial_elapsed = serial_started.elapsed();

    // 观测数据：并发总时相对串行总时的比例（非门禁）。
    eprintln!(
        "concurrent={} serial={} ratio={:.2}",
        concurrent_elapsed.as_micros(),
        serial_elapsed.as_micros(),
        concurrent_elapsed.as_secs_f64() / serial_elapsed.as_secs_f64()
    );

    shutdown.send(()).unwrap();
    server_task.await.unwrap().unwrap();
}

/// 业务回归：8 写 + 8 读并发全部成功；一致性断言在写全部完成后进行
/// （与写重叠的读允许返回旧值，ADR-030 验收）。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_concurrent_mixed_rw_consistent() {
    let (channel, shutdown, server_task) = start_server().await;
    let mut kv = KvClient::new(channel);

    let keys = (0..8)
        .map(|i| format!("/registry/pods/default/pod-{i}").into_bytes())
        .collect::<Vec<_>>();

    let mut tasks = Vec::new();
    for key in &keys {
        let mut kv = kv.clone();
        let key = key.clone();
        tasks.push(tokio::spawn(async move {
            let created = kv
                .txn(create_txn(&key, b"mixed"))
                .await
                .unwrap()
                .into_inner();
            assert!(created.succeeded);
        }));
    }
    for key in &keys {
        let mut kv = kv.clone();
        let key = key.clone();
        tasks.push(tokio::spawn(async move {
            // 重叠读只断言成功，不断言值。
            kv.range(RangeRequest {
                key: key.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }

    // 写全部完成后读回，必须一致。
    for key in &keys {
        let read = kv
            .range(RangeRequest {
                key: key.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(read.kvs.len(), 1);
        assert_eq!(read.kvs[0].value, b"mixed");
    }

    shutdown.send(()).unwrap();
    server_task.await.unwrap().unwrap();
}
