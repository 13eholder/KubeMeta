use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use bytes::Bytes;
use proto::kubemetapb::cas_condition::Kind as ConditionKind;
use proto::kubemetapb::cas_mutation::Kind as MutationKind;
use proto::kubemetapb::cas_result::Kind as CasResultKind;
use proto::kubemetapb::error::Kind as ErrorKind;
use proto::kubemetapb::key_range::Kind as KeyKind;
use proto::kubemetapb::kv_client::KvClient;
use proto::kubemetapb::{
    CasCondition, CasFailure, CasMutation, CasRequest, CasResponse, DeleteMutation, Error,
    ExecutionMeta, KeyInterval, KeyRange, RangeRequest, RangeResponse, RangeResult, RegionContext,
    RegionEpoch, RequestHeader,
};
use server::{Config, StartupError, start};
use tokio::sync::oneshot;
use tonic::transport::{Channel, Endpoint};

const KEY: &[u8] = b"/registry/pods/default/pod-a";
const CLUSTER_ID: u64 = 1;
const REGION_ID: u64 = 1;
const EPOCH_VERSION: u64 = 1;
const EPOCH_CONF_VER: u64 = 1;

/// 测试使用唯一目录，满足当前可信配置与 pristine data_dir 前置条件。
static DIR_COUNTER: AtomicU32 = AtomicU32::new(0);

fn unique_dir(tag: &str) -> PathBuf {
    let id = DIR_COUNTER.fetch_add(1, Ordering::SeqCst);
    std::env::temp_dir().join(format!("kubemeta-it-{}-{id}-{tag}", std::process::id()))
}

fn header() -> RequestHeader {
    RequestHeader {
        cluster_id: CLUSTER_ID,
    }
}

fn context() -> RegionContext {
    RegionContext {
        region_id: REGION_ID,
        epoch: Some(RegionEpoch {
            version: EPOCH_VERSION,
            conf_ver: EPOCH_CONF_VER,
        }),
    }
}

fn point(key: &[u8]) -> KeyRange {
    KeyRange {
        kind: Some(KeyKind::PointKey(Bytes::copy_from_slice(key))),
    }
}

fn interval(start: &[u8], end: &[u8]) -> KeyRange {
    KeyRange {
        kind: Some(KeyKind::Interval(KeyInterval {
            start_key: Bytes::copy_from_slice(start),
            end_key: Some(Bytes::copy_from_slice(end)),
        })),
    }
}

fn cas(
    key: &[u8],
    condition: ConditionKind,
    mutation: MutationKind,
    failure: CasFailure,
) -> CasRequest {
    CasRequest {
        header: Some(header()),
        context: Some(context()),
        key: Bytes::copy_from_slice(key),
        condition: Some(CasCondition {
            kind: Some(condition),
        }),
        mutation: Some(CasMutation {
            kind: Some(mutation),
        }),
        failure: failure as i32,
    }
}

fn create(key: &[u8], value: &[u8]) -> CasRequest {
    cas(
        key,
        ConditionKind::ModRevision(0),
        MutationKind::PutValue(Bytes::copy_from_slice(value)),
        CasFailure::Nothing,
    )
}

fn update(key: &[u8], mod_revision: i64, value: &[u8]) -> CasRequest {
    cas(
        key,
        ConditionKind::ModRevision(mod_revision),
        MutationKind::PutValue(Bytes::copy_from_slice(value)),
        CasFailure::ReadCurrent,
    )
}

fn version_update(key: &[u8], version: i64, value: &[u8]) -> CasRequest {
    cas(
        key,
        ConditionKind::Version(version),
        MutationKind::PutValue(Bytes::copy_from_slice(value)),
        CasFailure::ReadCurrent,
    )
}

fn delete_at(key: &[u8], mod_revision: i64) -> CasRequest {
    cas(
        key,
        ConditionKind::ModRevision(mod_revision),
        MutationKind::Delete(DeleteMutation {}),
        CasFailure::ReadCurrent,
    )
}

fn range(key_range: KeyRange, revision: i64) -> RangeRequest {
    RangeRequest {
        header: Some(header()),
        context: Some(context()),
        range: Some(key_range),
        revision,
        limit: 0,
        keys_only: false,
        count_only: false,
    }
}

fn cas_error(response: &CasResponse) -> &Error {
    response
        .header
        .as_ref()
        .expect("response header must be present")
        .error
        .as_ref()
        .expect("error response must carry the typed error")
}

fn range_error(response: &RangeResponse) -> &Error {
    response
        .header
        .as_ref()
        .expect("response header must be present")
        .error
        .as_ref()
        .expect("error response must carry the typed error")
}

fn error_kind(error: &Error) -> &ErrorKind {
    error
        .kind
        .as_ref()
        .expect("typed error kind must be present")
}

fn execution(response: &CasResponse) -> &ExecutionMeta {
    response
        .execution
        .as_ref()
        .expect("success response must carry execution meta")
}

fn cas_kind(response: &CasResponse) -> &CasResultKind {
    response
        .result
        .as_ref()
        .expect("success response must carry a result")
        .kind
        .as_ref()
        .expect("cas result kind must be present")
}

fn range_result(response: &RangeResponse) -> &RangeResult {
    response
        .result
        .as_ref()
        .expect("success response must carry a result")
}

fn range_execution(response: &RangeResponse) -> &ExecutionMeta {
    response
        .execution
        .as_ref()
        .expect("success response must carry execution meta")
}

async fn cas_call(kv: &mut KvClient<Channel>, request: CasRequest) -> CasResponse {
    kv.compare_and_mutate(request).await.unwrap().into_inner()
}

async fn range_call(kv: &mut KvClient<Channel>, request: RangeRequest) -> RangeResponse {
    kv.range(request).await.unwrap().into_inner()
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
    let server = start(config.config).await.unwrap();
    let address = server.local_addr();
    assert_ne!(address.port(), 0);

    let (shutdown, shutdown_receiver) = oneshot::channel();
    let server_task = tokio::spawn(server.serve(async move {
        let _ = shutdown_receiver.await;
    }));

    let channel = connect_channel(address).await;
    (channel, shutdown, server_task)
}

async fn connect_channel(address: SocketAddr) -> Channel {
    let endpoint = Endpoint::from_shared(format!("http://{address}")).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(channel) = endpoint.connect().await {
                break channel;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("server should become connectable before the startup deadline")
}

#[tokio::test]
async fn test_start_before_serve() {
    let config = server_config(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0));
    let server = start(config.config).await.unwrap();
    let address = server.local_addr();

    let error = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::net::TcpStream::connect(address),
    )
    .await
    .expect("a bound but unserved address should reject TCP connections")
    .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::ConnectionRefused);

    let (shutdown, shutdown_receiver) = oneshot::channel();
    let server_task = tokio::spawn(server.serve(async move {
        let _ = shutdown_receiver.await;
    }));
    let channel = connect_channel(address).await;
    let mut kv = KvClient::new(channel);

    let created = cas_call(&mut kv, create(KEY, b"served")).await;
    assert!(created.header.as_ref().unwrap().error.is_none());
    assert_eq!(execution(&created).revision, 1);

    let read = range_call(&mut kv, range(point(KEY), 0)).await;
    assert!(read.header.as_ref().unwrap().error.is_none());
    assert_eq!(range_execution(&read).revision, 1);
    assert_eq!(range_result(&read).kvs.len(), 1);
    assert_eq!(range_result(&read).kvs[0].value.as_ref(), b"served");

    shutdown.send(()).unwrap();
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn test_bind_conflict() {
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

    let error = match start(config.clone()).await {
        Ok(_) => panic!("occupied listener address must be rejected"),
        Err(error) => error,
    };
    let source = match error {
        StartupError::Io(source) => source,
        other => panic!("occupied listener address must fail with StartupError::Io, got {other:?}"),
    };
    assert_eq!(source.kind(), std::io::ErrorKind::AddrInUse);
    assert!(!data_dir.exists());
    assert!(!snap_dir.exists());

    drop(blocker);
    let server = start(config).await.unwrap();
    assert_eq!(server.local_addr(), address);
}

/// 手册 6.1：四行 CAS 模板真实执行、失败在同次 compare 内回读、
/// revision 只随真实 keyspace change 前进；ExecutionMeta 身份与 write 同源。
#[tokio::test]
async fn test_server_cas_matrix() {
    let (channel, shutdown, server_task) = start_server().await;
    let mut kv = KvClient::new(channel);

    // 1. MOD=0 Put v1 Nothing → AppliedPut，revision 1。
    let created = cas_call(&mut kv, create(KEY, b"v1")).await;
    assert!(created.header.as_ref().unwrap().error.is_none());
    let created_execution = *execution(&created);
    assert_eq!(created_execution.store_id, 1);
    assert_eq!(created_execution.region_id, REGION_ID);
    assert_eq!(created_execution.revision, 1);
    let term = created_execution.raft_term;
    assert!(term >= 1, "single voter must publish a real term");
    let CasResultKind::AppliedPut(applied) = cas_kind(&created) else {
        panic!("create must report an applied put");
    };
    let current = applied
        .current
        .as_ref()
        .expect("applied put must carry the written record");
    assert_eq!(current.value.as_ref(), b"v1");
    assert_eq!(current.create_revision, 1);
    assert_eq!(current.mod_revision, 1);
    assert_eq!(current.version, 1);

    // 2. 再次 MOD=0 Put nothing 失败：FailedNothing，revision 仍 1。
    let duplicate = cas_call(&mut kv, create(KEY, b"bad")).await;
    assert_eq!(execution(&duplicate).revision, 1);
    assert!(matches!(
        cas_kind(&duplicate),
        CasResultKind::FailedNothing(_)
    ));

    // 3. MOD=1 Put v2 ReadCurrent → AppliedPut，revision 2。
    let updated = cas_call(&mut kv, update(KEY, 1, b"v2")).await;
    assert_eq!(execution(&updated).revision, 2);
    assert!(matches!(cas_kind(&updated), CasResultKind::AppliedPut(_)));

    // 4. 陈旧 MOD=1 回读判定时的 current，revision 仍 2。
    let stale = cas_call(&mut kv, update(KEY, 1, b"bad")).await;
    assert_eq!(execution(&stale).revision, 2);
    let CasResultKind::FailedReadCurrent(failed) = cas_kind(&stale) else {
        panic!("stale compare must report the failed read");
    };
    let current = failed
        .current
        .as_ref()
        .expect("failed read must carry the current record");
    assert_eq!(current.value.as_ref(), b"v2");
    assert_eq!(current.mod_revision, 2);

    // 5. VERSION=2 Put v3 ReadCurrent → AppliedPut，revision 3。
    let versioned = cas_call(&mut kv, version_update(KEY, 2, b"v3")).await;
    assert_eq!(execution(&versioned).revision, 3);

    // 6. MOD=3 Delete ReadCurrent → AppliedDelete(previous=v3)，revision 4。
    let deleted = cas_call(&mut kv, delete_at(KEY, 3)).await;
    assert_eq!(execution(&deleted).revision, 4);
    let CasResultKind::AppliedDelete(applied) = cas_kind(&deleted) else {
        panic!("matching delete must report an applied delete");
    };
    assert_eq!(applied.previous.as_ref().unwrap().value.as_ref(), b"v3");

    // 7. 删除已不存在的 key 不是 RPC 错误：compare 不成立、current absent、 revision 不前进。
    let missing = cas_call(&mut kv, delete_at(KEY, 3)).await;
    assert!(missing.header.as_ref().unwrap().error.is_none());
    assert_eq!(execution(&missing).revision, 4);
    let CasResultKind::FailedReadCurrent(failed) = cas_kind(&missing) else {
        panic!("missing delete target must report the failed read");
    };
    assert!(failed.current.is_none());

    // 读回：H 与写一致，term 来自同一发布视图，key 确实不存在。
    let read = range_call(&mut kv, range(point(KEY), 0)).await;
    assert_eq!(range_execution(&read).revision, 4);
    assert_eq!(range_execution(&read).raft_term, term);
    let result = range_result(&read);
    assert!(result.kvs.is_empty());
    assert_eq!(result.count, 0);
    assert!(!result.more);

    shutdown.send(()).unwrap();
    server_task.await.unwrap().unwrap();
}

/// 手册 6.2：历史 R 与当前 H 分离、continue 分页不重不漏、count/projection。
#[tokio::test]
async fn test_server_history_and_pagination() {
    const A: &[u8] = b"/registry/pods/default/a";
    const B: &[u8] = b"/registry/pods/default/b";
    const C: &[u8] = b"/registry/pods/default/c";

    let (channel, shutdown, server_task) = start_server().await;
    let mut kv = KvClient::new(channel);

    assert_eq!(
        execution(&cas_call(&mut kv, create(A, b"v1")).await).revision,
        1
    );
    assert_eq!(
        execution(&cas_call(&mut kv, update(A, 1, b"v2")).await).revision,
        2
    );
    assert_eq!(
        execution(&cas_call(&mut kv, create(B, b"vB")).await).revision,
        3
    );
    assert_eq!(
        execution(&cas_call(&mut kv, create(C, b"vC")).await).revision,
        4
    );

    // 历史 R=1 读 A：KV 历史取旧版本，execution.revision 仍是当前 H=4。
    let historical = range_call(&mut kv, range(point(A), 1)).await;
    assert!(historical.header.as_ref().unwrap().error.is_none());
    assert_eq!(range_execution(&historical).revision, 4);
    let result = range_result(&historical);
    assert_eq!(result.kvs.len(), 1);
    assert_eq!(result.kvs[0].value.as_ref(), b"v1");
    assert_eq!(result.kvs[0].mod_revision, 1);

    // 分页：固定 H=4、limit=1，Continue 替换 start 不改变 end。
    let mut page = range(
        interval(b"/registry/pods/default/", b"/registry/pods/default0"),
        4,
    );
    page.limit = 1;
    let first = range_call(&mut kv, page).await;
    let result = range_result(&first);
    assert_eq!(result.kvs.len(), 1);
    assert_eq!(result.kvs[0].key.as_ref(), A);
    assert_eq!(result.count, 3);
    assert!(result.more);

    let mut continue_a = A.to_vec();
    continue_a.push(0);
    let mut page = range(interval(&continue_a, b"/registry/pods/default0"), 4);
    page.limit = 1;
    let second = range_call(&mut kv, page).await;
    let result = range_result(&second);
    assert_eq!(result.kvs.len(), 1);
    assert_eq!(result.kvs[0].key.as_ref(), B);
    assert_eq!(result.count, 2);
    assert!(result.more);

    let mut continue_b = B.to_vec();
    continue_b.push(0);
    let mut page = range(interval(&continue_b, b"/registry/pods/default0"), 4);
    page.limit = 1;
    let third = range_call(&mut kv, page).await;
    let result = range_result(&third);
    assert_eq!(result.kvs.len(), 1);
    assert_eq!(result.kvs[0].key.as_ref(), C);
    assert_eq!(result.count, 1);
    assert!(!result.more);

    // count_only 优先于 keys_only/limit：空 kvs、总 count、more=false。
    let mut count = range(
        interval(b"/registry/pods/default/", b"/registry/pods/default0"),
        4,
    );
    count.count_only = true;
    count.keys_only = true;
    count.limit = 1;
    let count = range_call(&mut kv, count).await;
    let result = range_result(&count);
    assert!(result.kvs.is_empty());
    assert_eq!(result.count, 3);
    assert!(!result.more);

    // keys_only 只清空 value，保留 key 与版本元数据。
    let mut keys = range(
        interval(b"/registry/pods/default/", b"/registry/pods/default0"),
        4,
    );
    keys.keys_only = true;
    let keys = range_call(&mut kv, keys).await;
    let result = range_result(&keys);
    assert_eq!(result.kvs.len(), 3);
    assert!(result.kvs.iter().all(|kv| kv.value.is_empty()));
    assert_eq!(result.kvs[0].key.as_ref(), A);
    assert_eq!(result.kvs[0].create_revision, 1);
    assert_eq!(result.kvs[0].mod_revision, 2);
    assert_eq!(result.kvs[0].version, 2);
    assert_eq!(result.kvs[1].key.as_ref(), B);
    assert_eq!(result.kvs[1].mod_revision, 3);
    assert_eq!(result.kvs[2].key.as_ref(), C);
    assert_eq!(result.kvs[2].mod_revision, 4);

    // 未命中不是错误：空 kvs/count 0/more false。
    let missing = range_call(&mut kv, range(point(b"/registry/pods/default/missing"), 0)).await;
    assert!(missing.header.as_ref().unwrap().error.is_none());
    let result = range_result(&missing);
    assert!(result.kvs.is_empty());
    assert_eq!(result.count, 0);
    assert!(!result.more);

    // future R：typed requested/current，不等待也不伪装追上，无 execution/result。
    let future = range_call(&mut kv, range(point(A), 5)).await;
    let ErrorKind::FutureRevision(future_error) = error_kind(range_error(&future)) else {
        panic!("future revision must be typed");
    };
    assert_eq!(future_error.requested_revision, 5);
    assert_eq!(future_error.current_revision, 4);
    assert!(future.execution.is_none());
    assert!(future.result.is_none());

    shutdown.send(()).unwrap();
    server_task.await.unwrap().unwrap();
}

/// 手册 6.3：header/context/epoch/cluster/Region 身份拒绝都经响应头错误，
/// gRPC 保持 OK，拒绝无副作用。
#[tokio::test]
async fn test_server_envelope_rejections() {
    let (channel, shutdown, server_task) = start_server().await;
    let mut kv = KvClient::new(channel);

    // cluster 不匹配：结构化 expected/actual，响应头保持服务端 cluster。
    let mut wrong_cluster = range(point(KEY), 0);
    wrong_cluster.header = Some(RequestHeader { cluster_id: 2 });
    let rejected = range_call(&mut kv, wrong_cluster).await;
    let rejected_header = rejected.header.as_ref().unwrap();
    assert_eq!(rejected_header.cluster_id, CLUSTER_ID);
    let ErrorKind::InvalidRequest(invalid) = error_kind(range_error(&rejected)) else {
        panic!("cluster mismatch must be InvalidRequest");
    };
    let Some(proto::kubemetapb::invalid_request::Cause::ClusterIdMismatch(mismatch)) =
        &invalid.cause
    else {
        panic!("cluster mismatch must keep structured expected/actual");
    };
    assert_eq!(mismatch.expected_cluster_id, CLUSTER_ID);
    assert_eq!(mismatch.actual_cluster_id, 2);

    // 拒绝写同样不产生副作用。
    let mut rejected_write = create(KEY, b"x");
    rejected_write.header = Some(RequestHeader { cluster_id: 2 });
    assert!(
        cas_error(&cas_call(&mut kv, rejected_write).await)
            .kind
            .is_some()
    );

    // 缺 header/context/epoch 都是 InvalidRequest。
    for (name, request) in [
        ("missing header", {
            let mut request = range(point(KEY), 0);
            request.header = None;
            request
        }),
        ("missing context", {
            let mut request = range(point(KEY), 0);
            request.context = None;
            request
        }),
        ("missing epoch", {
            let mut request = range(point(KEY), 0);
            request.context = Some(RegionContext {
                region_id: REGION_ID,
                epoch: None,
            });
            request
        }),
    ] {
        let rejected = range_call(&mut kv, request).await;
        assert!(
            matches!(
                error_kind(range_error(&rejected)),
                ErrorKind::InvalidRequest(_)
            ),
            "{name}"
        );
        assert!(rejected.execution.is_none(), "{name}");
        assert!(rejected.result.is_none(), "{name}");
    }

    // region 0/9 形状合法但未注册：RegionNotFound，没有默认 Region。
    for region_id in [0, 9] {
        let mut unknown = range(point(KEY), 0);
        unknown.context = Some(RegionContext {
            region_id,
            epoch: Some(RegionEpoch {
                version: EPOCH_VERSION,
                conf_ver: EPOCH_CONF_VER,
            }),
        });
        let rejected = range_call(&mut kv, unknown).await;
        let ErrorKind::RegionNotFound(not_found) = error_kind(range_error(&rejected)) else {
            panic!("unregistered region must be RegionNotFound");
        };
        assert_eq!(not_found.region_id, region_id);
    }

    // epoch 与不可变描述不等：typed requested/current，不降级接受。
    let mut wrong_epoch = range(point(KEY), 0);
    wrong_epoch.context = Some(RegionContext {
        region_id: REGION_ID,
        epoch: Some(RegionEpoch {
            version: 2,
            conf_ver: EPOCH_CONF_VER,
        }),
    });
    let rejected = range_call(&mut kv, wrong_epoch).await;
    let ErrorKind::EpochMismatch(mismatch) = error_kind(range_error(&rejected)) else {
        panic!("epoch mismatch must be typed");
    };
    assert_eq!(mismatch.region_id, REGION_ID);
    assert_eq!(
        mismatch.requested_epoch,
        Some(RegionEpoch {
            version: 2,
            conf_ver: EPOCH_CONF_VER
        })
    );
    assert_eq!(
        mismatch.current_epoch,
        Some(RegionEpoch {
            version: EPOCH_VERSION,
            conf_ver: EPOCH_CONF_VER
        })
    );

    // 全部拒绝无副作用：首次合法创建仍是本组 revision 1。
    let created = cas_call(&mut kv, create(KEY, b"v1")).await;
    assert_eq!(execution(&created).revision, 1);
    assert_eq!(
        range_result(&range_call(&mut kv, range(point(KEY), 0)).await).kvs[0]
            .value
            .as_ref(),
        b"v1"
    );

    shutdown.send(()).unwrap();
    server_task.await.unwrap().unwrap();
}

/// 手册 6.3：业务 shape 拒绝（空 key、负数、非法模板、无界形状）不写数据。
#[tokio::test]
async fn test_server_shape_rejections() {
    let (channel, shutdown, server_task) = start_server().await;
    let mut kv = KvClient::new(channel);

    let unsupported_cas = [
        (
            "mod revision > 0 with nothing failure",
            cas(
                KEY,
                ConditionKind::ModRevision(1),
                MutationKind::PutValue(Bytes::from_static(b"x")),
                CasFailure::Nothing,
            ),
        ),
        (
            "version with delete",
            cas(
                KEY,
                ConditionKind::Version(1),
                MutationKind::Delete(DeleteMutation {}),
                CasFailure::ReadCurrent,
            ),
        ),
        (
            "mod revision 0 delete",
            cas(
                KEY,
                ConditionKind::ModRevision(0),
                MutationKind::Delete(DeleteMutation {}),
                CasFailure::ReadCurrent,
            ),
        ),
        (
            "empty key",
            cas(
                b"",
                ConditionKind::ModRevision(0),
                MutationKind::PutValue(Bytes::from_static(b"x")),
                CasFailure::Nothing,
            ),
        ),
    ];
    for (name, request) in unsupported_cas {
        let rejected = cas_call(&mut kv, request).await;
        assert!(
            matches!(
                error_kind(cas_error(&rejected)),
                ErrorKind::InvalidRequest(_)
            ),
            "{name}"
        );
        assert!(rejected.execution.is_none(), "{name}");
        assert!(rejected.result.is_none(), "{name}");
    }

    let mut negative_limit = range(point(KEY), 0);
    negative_limit.limit = -1;
    assert!(matches!(
        error_kind(range_error(&range_call(&mut kv, negative_limit).await)),
        ErrorKind::InvalidRequest(_)
    ));

    let negative_revision = range(point(KEY), -1);
    assert!(matches!(
        error_kind(range_error(&range_call(&mut kv, negative_revision).await)),
        ErrorKind::InvalidRequest(_)
    ));

    // 无界区间（absent end）不是受支持的有限形状。
    let unbounded = RangeRequest {
        header: Some(header()),
        context: Some(context()),
        range: Some(KeyRange {
            kind: Some(KeyKind::Interval(KeyInterval {
                start_key: Bytes::from_static(b"/registry/pods/"),
                end_key: None,
            })),
        }),
        revision: 0,
        limit: 0,
        keys_only: false,
        count_only: false,
    };
    assert!(matches!(
        error_kind(range_error(&range_call(&mut kv, unbounded).await)),
        ErrorKind::InvalidRequest(_)
    ));

    // 跨资源区间（同资源边界之外）同样拒绝。
    assert!(matches!(
        error_kind(range_error(
            &range_call(
                &mut kv,
                range(interval(b"/registry/pods/", b"/registry/secrets0"), 0)
            )
            .await
        )),
        ErrorKind::InvalidRequest(_)
    ));

    // 全部拒绝无副作用：首次合法创建仍是本组 revision 1。
    let created = cas_call(&mut kv, create(KEY, b"v1")).await;
    assert_eq!(execution(&created).revision, 1);

    shutdown.send(()).unwrap();
    server_task.await.unwrap().unwrap();
}

/// Region 范围门禁：[/registry/, /registry0) 之外的写/读在 admission 前
/// 拒绝并携带真实请求形状与描述范围；拒绝不推进 revision。
#[tokio::test]
async fn test_server_region_bounds() {
    let (channel, shutdown, server_task) = start_server().await;
    let mut kv = KvClient::new(channel);

    // 越界写：右界点、右界之后、左界之前均拒绝且无副作用。
    for key in [b"/registry0".as_slice(), b"/secrets/s", b"/regist"] {
        let rejected = cas_call(&mut kv, create(key, b"x")).await;
        let ErrorKind::KeyOutOfRegion(out) = error_kind(cas_error(&rejected)) else {
            panic!("out-of-region write must be KeyOutOfRegion");
        };
        assert_eq!(out.region_id, REGION_ID);
        assert_eq!(
            out.requested_range,
            Some(point(key)),
            "requested range comes from the rejected request"
        );
        assert_eq!(
            out.current_range,
            Some(proto::kubemetapb::RegionRange {
                start_key: Some(Bytes::from_static(b"/registry/")),
                end_key: Some(Bytes::from_static(b"/registry0")),
            })
        );
    }
    // 越界点读同样拒绝。
    for key in [b"/registry0".as_slice(), b"/regist"] {
        let rejected = range_call(&mut kv, range(point(key), 0)).await;
        assert!(matches!(
            error_kind(range_error(&rejected)),
            ErrorKind::KeyOutOfRegion(_)
        ));
    }

    // 拒绝写不产生副作用：首个合法写 revision 1。
    let created = cas_call(&mut kv, create(KEY, b"v1")).await;
    assert_eq!(execution(&created).revision, 1);

    // 合法 CAS 更新推进 revision；期间越界写仍无副作用。
    let updated = cas_call(&mut kv, update(KEY, 1, b"v2")).await;
    assert_eq!(execution(&updated).revision, 2);
    let rejected = cas_call(&mut kv, create(b"/secrets/s", b"x")).await;
    assert!(matches!(
        error_kind(cas_error(&rejected)),
        ErrorKind::KeyOutOfRegion(_)
    ));

    let read = range_call(&mut kv, range(point(KEY), 0)).await;
    assert_eq!(range_execution(&read).revision, 2);
    let result = range_result(&read);
    assert_eq!(result.count, 1);
    assert_eq!(result.kvs[0].value.as_ref(), b"v2");

    shutdown.send(()).unwrap();
    server_task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_concurrent_txn_pipelined() {
    let (channel, shutdown, server_task) = start_server().await;
    let mut kv = KvClient::new(channel);

    let keys = (0..16)
        .map(|i| format!("/registry/pods/default/pod-{i}").into_bytes())
        .collect::<Vec<_>>();

    // 预热：建立连接并完成首次 fsync，使观测比例反映稳态而非冷启动。
    let warmed = cas_call(&mut kv, create(b"/registry/pods/default/pod-warm", b"warm")).await;
    assert!(matches!(cas_kind(&warmed), CasResultKind::AppliedPut(_)));

    let concurrent_started = std::time::Instant::now();
    let mut tasks = Vec::new();
    for (index, key) in keys.iter().enumerate() {
        let mut kv = kv.clone();
        let key = key.clone();
        tasks.push(tokio::spawn(async move {
            let created = cas_call(&mut kv, create(&key, b"v1")).await;
            let revision = execution(&created).revision;
            (index, revision)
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
        let current = range_call(&mut kv, range(point(key), 0)).await;
        let mod_revision = range_result(&current).kvs[0].mod_revision;
        let updated = cas_call(
            &mut kv,
            update(key, mod_revision, format!("v2-{index}").as_bytes()),
        )
        .await;
        assert!(matches!(cas_kind(&updated), CasResultKind::AppliedPut(_)));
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_concurrent_mixed_rw_consistent() {
    let (channel, shutdown, server_task) = start_server().await;
    let mut kv = KvClient::new(channel);

    let keys = (0..8)
        .map(|i| format!("/registry/pods/default/mixed-{i}").into_bytes())
        .collect::<Vec<_>>();

    let mut tasks = Vec::new();
    for key in &keys {
        let mut kv = kv.clone();
        let key = key.clone();
        tasks.push(tokio::spawn(async move {
            let created = cas_call(&mut kv, create(&key, b"mixed")).await;
            assert!(matches!(cas_kind(&created), CasResultKind::AppliedPut(_)));
        }));
    }
    for key in &keys {
        let mut kv = kv.clone();
        let key = key.clone();
        tasks.push(tokio::spawn(async move {
            // 重叠读只断言成功，不断言值。
            let read = range_call(&mut kv, range(point(&key), 0)).await;
            assert!(read.header.as_ref().unwrap().error.is_none());
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }

    // 写全部完成后读回，必须一致。
    for key in &keys {
        let read = range_call(&mut kv, range(point(key), 0)).await;
        let result = range_result(&read);
        assert_eq!(result.kvs.len(), 1);
        assert_eq!(result.kvs[0].value.as_ref(), b"mixed");
    }

    shutdown.send(()).unwrap();
    server_task.await.unwrap().unwrap();
}
