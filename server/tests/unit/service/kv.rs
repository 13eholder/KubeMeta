use bytes::Bytes;
use kubemeta_proto::kubemeta::cas_condition::Kind as ConditionKind;
use kubemeta_proto::kubemeta::cas_mutation::Kind as MutationKind;
use kubemeta_proto::kubemeta::cas_result::Kind as CasResultKind;
use kubemeta_proto::kubemeta::key_range::Kind as KeyKind;
use tonic::Request;

use super::*;
use crate::context::{NodeContext, StoreMeta};

const KEY: &[u8] = b"/registry/pods/default/pod-a";
const KEY_B: &[u8] = b"/registry/pods/default/pod-b";
const CLUSTER_ID: u64 = 1;
const EPOCH: (u64, u64) = (1, 1);

fn header(cluster_id: u64) -> native::RequestHeader {
    native::RequestHeader { cluster_id }
}

fn context(region_id: u64) -> native::RegionContext {
    native::RegionContext {
        region_id,
        epoch: Some(native::RegionEpoch {
            version: EPOCH.0,
            conf_ver: EPOCH.1,
        }),
    }
}

fn point(key: &[u8]) -> native::KeyRange {
    native::KeyRange {
        kind: Some(KeyKind::PointKey(Bytes::copy_from_slice(key))),
    }
}

fn interval(start: &[u8], end: &[u8]) -> native::KeyRange {
    native::KeyRange {
        kind: Some(KeyKind::Interval(native::KeyInterval {
            start_key: Bytes::copy_from_slice(start),
            end_key: Some(Bytes::copy_from_slice(end)),
        })),
    }
}

fn cas(
    key: &[u8],
    condition: Option<ConditionKind>,
    mutation: Option<MutationKind>,
    failure: native::CasFailure,
) -> native::CasRequest {
    native::CasRequest {
        header: Some(header(CLUSTER_ID)),
        context: Some(context(1)),
        key: Bytes::copy_from_slice(key),
        condition: condition.map(|kind| native::CasCondition { kind: Some(kind) }),
        mutation: mutation.map(|kind| native::CasMutation { kind: Some(kind) }),
        failure: failure as i32,
    }
}

fn put(value: &[u8]) -> Option<MutationKind> {
    Some(MutationKind::PutValue(Bytes::copy_from_slice(value)))
}

fn delete() -> Option<MutationKind> {
    Some(MutationKind::Delete(native::DeleteMutation {}))
}

fn create(key: &[u8], value: &[u8]) -> native::CasRequest {
    cas(
        key,
        Some(ConditionKind::ModRevision(0)),
        put(value),
        native::CasFailure::Nothing,
    )
}

fn update(key: &[u8], mod_revision: i64, value: &[u8]) -> native::CasRequest {
    cas(
        key,
        Some(ConditionKind::ModRevision(mod_revision)),
        put(value),
        native::CasFailure::ReadCurrent,
    )
}

fn version_update(key: &[u8], version: i64, value: &[u8]) -> native::CasRequest {
    cas(
        key,
        Some(ConditionKind::Version(version)),
        put(value),
        native::CasFailure::ReadCurrent,
    )
}

fn delete_at(key: &[u8], mod_revision: i64) -> native::CasRequest {
    cas(
        key,
        Some(ConditionKind::ModRevision(mod_revision)),
        delete(),
        native::CasFailure::ReadCurrent,
    )
}

fn range(key_range: native::KeyRange, revision: i64) -> native::RangeRequest {
    native::RangeRequest {
        header: Some(header(CLUSTER_ID)),
        context: Some(context(1)),
        range: Some(key_range),
        revision,
        limit: 0,
        keys_only: false,
        count_only: false,
    }
}

async fn call_cas(store: &KvStore, request: native::CasRequest) -> native::CasResponse {
    Kv::compare_and_mutate(store, Request::new(request))
        .await
        .unwrap()
        .into_inner()
}

async fn call_range(store: &KvStore, request: native::RangeRequest) -> native::RangeResponse {
    Kv::range(store, Request::new(request))
        .await
        .unwrap()
        .into_inner()
}

fn error(response: &native::ResponseHeader) -> &native::Error {
    response
        .error
        .as_ref()
        .expect("error response must carry the typed error")
}

fn error_kind(error: &native::Error) -> &native::error::Kind {
    error
        .kind
        .as_ref()
        .expect("typed error kind must be present")
}

fn argument(error: &native::Error) -> (&str, &str) {
    let Some(native::error::Kind::InvalidRequest(invalid)) = &error.kind else {
        panic!("expected InvalidRequest");
    };
    let Some(native::invalid_request::Cause::Argument(argument)) = &invalid.cause else {
        panic!("expected InvalidRequest.argument");
    };
    (argument.field.as_str(), argument.reason.as_str())
}

fn cas_kind(response: &native::CasResponse) -> &native::cas_result::Kind {
    response
        .result
        .as_ref()
        .expect("success response must carry a result")
        .kind
        .as_ref()
        .expect("cas result kind must be present")
}

fn execution(response: &native::CasResponse) -> &native::ResultMeta {
    response
        .execution
        .as_ref()
        .expect("success response must carry result metadata")
}

fn range_result(response: &native::RangeResponse) -> &native::RangeResult {
    response
        .result
        .as_ref()
        .expect("success response must carry a result")
}

struct StoreFixture {
    tso: crate::node::test_support::TsoFixture,
    node: std::sync::Arc<crate::node::NodeStorage>,
}

impl StoreFixture {
    async fn close(self) {
        self.node.begin_stop();
        self.tso.close().await;
        self.node.stop().await.unwrap();
        self.node.finish_stop();
    }
}

async fn store() -> (KvStore, StoreFixture) {
    let config = crate::node::test_support::configs();
    let mut store_meta = StoreMeta::new(CLUSTER_ID, 1);
    store_meta.add_region(crate::command::Region {
        region_id: 1,
        range: crate::command::Interval {
            start_key: Bytes::from_static(b"/registry/pods/"),
            end_key: Bytes::from_static(b"/registry/pods0"),
        },
        epoch: crate::command::RegionEpoch::default(),
        peers: vec![crate::command::Peer {
            peer_id: 1,
            store_id: store_meta.store_id,
        }],
    });
    let fixture = crate::node::test_support::tso_fixture(CLUSTER_ID).await;
    let storage = crate::raft::SharedStorage::open(&config.storage.data_dir).unwrap();
    let snapshots = crate::raft::SnapshotManager::new(config.storage.snap_dir.clone());
    let (scheduler, revision_rx, address_rx) = crate::context::test_scheduler_ports();
    let node = Arc::new(NodeStorage::new(
        Arc::new(NodeContext {
            config,
            store_meta,
            scheduler,
        }),
        storage,
        snapshots,
        fixture.heartbeats(),
        fixture.scheduler(),
        crate::command::Store {
            store_id: 1,
            client_address: String::from("127.0.0.1:0"),
            peer_address: String::from("127.0.0.1:0"),
        },
        crate::node::SchedulerPorts {
            revisions: revision_rx,
            addresses: address_rx,
        },
    ));
    node.start(fixture.stop_receiver()).await.unwrap();
    (
        KvStore::new(node.clone()),
        StoreFixture { tso: fixture, node },
    )
}

#[tokio::test]
async fn test_kv_create_update_delete() {
    let (store, fixture) = store().await;

    let created = call_cas(&store, create(KEY, b"v1")).await;
    assert!(created.header.as_ref().unwrap().error.is_none());
    let created_execution = *execution(&created);
    let created_revision = created_execution.revision;
    assert_eq!(created_execution.store_id, 1);
    assert_eq!(created_execution.region_id, 1);
    assert!(created_revision > 1);
    let term = created_execution.raft_term;
    let CasResultKind::AppliedPut(applied) = cas_kind(&created) else {
        panic!("create must report an applied put");
    };
    let current = applied
        .current
        .as_ref()
        .expect("applied put must carry the written record");
    assert_eq!(current.value, b"v1".as_slice());
    assert_eq!(current.create_revision, created_revision);
    assert_eq!(current.mod_revision, created_revision);
    assert_eq!(current.version, 1);

    let updated = call_cas(&store, update(KEY, created_revision, b"v2")).await;
    let updated_execution = *execution(&updated);
    let updated_revision = updated_execution.revision;
    assert!(updated_revision > created_revision);
    assert_eq!(updated_execution.raft_term, term);
    let CasResultKind::AppliedPut(applied) = cas_kind(&updated) else {
        panic!("update must report an applied put");
    };
    let current = applied.current.as_ref().unwrap();
    assert_eq!(current.value, b"v2".as_slice());
    assert_eq!(current.mod_revision, updated_revision);
    assert_eq!(current.version, 2);

    let read = call_range(&store, range(point(KEY), 0)).await;
    assert!(read.header.as_ref().unwrap().error.is_none());
    assert_eq!(read.execution.as_ref().unwrap().revision, updated_revision);
    let result = range_result(&read);
    assert_eq!(result.kvs.len(), 1);
    assert_eq!(result.count, 1);
    assert!(!result.more);
    assert_eq!(result.kvs[0].value, b"v2".as_slice());

    let deleted = call_cas(&store, delete_at(KEY, updated_revision)).await;
    let deleted_revision = execution(&deleted).revision;
    assert!(deleted_revision > updated_revision);
    let CasResultKind::AppliedDelete(applied) = cas_kind(&deleted) else {
        panic!("delete must report an applied delete");
    };
    assert_eq!(
        applied.previous.as_ref().unwrap().value,
        b"v2".as_slice(),
        "previous comes from the same compare"
    );

    let missing = call_cas(&store, delete_at(KEY, updated_revision)).await;
    let missing_revision = execution(&missing).revision;
    assert!(missing_revision > deleted_revision);
    let CasResultKind::FailedReadCurrent(failed) = cas_kind(&missing) else {
        panic!("stale delete must report the failed read");
    };
    assert!(failed.current.is_none());

    let read = call_range(&store, range(point(KEY), 0)).await;
    assert_eq!(read.execution.as_ref().unwrap().revision, missing_revision);
    let result = range_result(&read);
    assert!(result.kvs.is_empty());
    assert_eq!(result.count, 0);
    assert!(!result.more);
    fixture.close().await;
}

#[tokio::test]
async fn test_kv_range_projection_and_limit() {
    let (store, fixture) = store().await;
    let first = call_cas(&store, create(KEY, b"v1")).await;
    let first_revision = execution(&first).revision;
    let second = call_cas(&store, create(KEY_B, b"v2")).await;
    let second_revision = execution(&second).revision;
    assert!(second_revision > first_revision);

    // limit 不改变 count；more 表示仍有未返回项。
    let mut limited = range(
        interval(b"/registry/pods/", b"/registry/pods0"),
        second_revision,
    );
    limited.limit = 1;
    let limited = call_range(&store, limited).await;
    assert_eq!(
        limited.execution.as_ref().unwrap().revision,
        second_revision
    );
    let result = range_result(&limited);
    assert_eq!(result.kvs.len(), 1);
    assert_eq!(result.kvs[0].key, KEY);
    assert_eq!(result.count, 2);
    assert!(result.more);

    // count_only 优先于 keys_only/limit：空 kvs、总 count、more=false。
    let mut count = range(
        interval(b"/registry/pods/", b"/registry/pods0"),
        second_revision,
    );
    count.count_only = true;
    count.keys_only = true;
    count.limit = 1;
    let count = call_range(&store, count).await;
    let result = range_result(&count);
    assert!(result.kvs.is_empty());
    assert_eq!(result.count, 2);
    assert!(!result.more);

    // keys_only 只清空 value，保留 key 与版本元数据。
    let mut keys = range(
        interval(b"/registry/pods/", b"/registry/pods0"),
        second_revision,
    );
    keys.keys_only = true;
    let keys = call_range(&store, keys).await;
    let result = range_result(&keys);
    assert_eq!(result.kvs.len(), 2);
    assert!(result.kvs.iter().all(|kv| kv.value.is_empty()));
    assert_eq!(result.kvs[0].key, KEY);
    assert_eq!(result.kvs[0].create_revision, first_revision);
    assert_eq!(result.kvs[0].mod_revision, first_revision);
    assert_eq!(result.kvs[0].version, 1);
    assert_eq!(result.kvs[1].key, KEY_B);
    fixture.close().await;
}

#[tokio::test]
async fn test_kv_failed_read_current_reports_current() {
    let (store, fixture) = store().await;
    let created = call_cas(&store, create(KEY, b"v1")).await;
    let created_revision = execution(&created).revision;

    let failed = call_cas(&store, update(KEY, created_revision + 1, b"v2")).await;
    let failed_execution = *execution(&failed);
    assert!(failed_execution.revision > created_revision);
    let CasResultKind::FailedReadCurrent(failed) = cas_kind(&failed) else {
        panic!("stale compare must report the failed read");
    };
    let current = failed
        .current
        .as_ref()
        .expect("failed read must report the current record");
    assert_eq!(current.value, b"v1".as_slice());
    assert_eq!(current.mod_revision, created_revision);

    // 拒绝不改变数据。
    let read = call_range(&store, range(point(KEY), 0)).await;
    assert_eq!(range_result(&read).kvs[0].value, b"v1".as_slice());
    assert_eq!(
        read.execution.as_ref().unwrap().revision,
        failed_execution.revision
    );
    fixture.close().await;
}

#[tokio::test]
async fn test_kv_version_condition() {
    let (store, fixture) = store().await;
    let created = call_cas(&store, create(KEY, b"v1")).await;
    let created_revision = execution(&created).revision;

    let updated = call_cas(&store, version_update(KEY, 1, b"v2")).await;
    let updated_revision = execution(&updated).revision;
    assert!(updated_revision > created_revision);
    let CasResultKind::AppliedPut(applied) = cas_kind(&updated) else {
        panic!("version match must apply put");
    };
    assert_eq!(applied.current.as_ref().unwrap().version, 2);

    let stale = call_cas(&store, version_update(KEY, 1, b"v3")).await;
    assert!(execution(&stale).revision > updated_revision);
    let CasResultKind::FailedReadCurrent(stale) = cas_kind(&stale) else {
        panic!("stale version must report the failed read");
    };
    let current = stale.current.as_ref().unwrap();
    assert_eq!(current.value, b"v2".as_slice());
    assert_eq!(current.version, 2);
    fixture.close().await;
}

#[tokio::test]
async fn test_kv_range_error_kinds() {
    let (store, fixture) = store().await;

    // 空视图的 future revision：typed requested/current，无 execution/result。
    let future = call_range(&store, range(point(KEY), 2)).await;
    let future_header = future.header.as_ref().unwrap();
    let native::error::Kind::FutureRevision(future_error) = error_kind(error(future_header)) else {
        panic!("future revision must be typed");
    };
    assert_eq!(future_error.requested_revision, 2);
    assert_eq!(future_error.current_revision, 1);
    assert!(future.execution.is_none());
    assert!(future.result.is_none());

    // 跨资源区间 wire 完整且落在 Region 范围内，但无法正规化为单资源视图。
    let cross = call_range(
        &store,
        range(interval(b"/registry/pods/", b"/registry/secrets0"), 0),
    )
    .await;
    assert!(matches!(
        error_kind(error(cross.header.as_ref().unwrap())),
        native::error::Kind::UnrepresentableRange(_)
    ));
    assert!(cross.execution.is_none());
    assert!(cross.result.is_none());
    fixture.close().await;
}

#[tokio::test]
async fn test_kv_cas_wire_rejections() {
    let (store, fixture) = store().await;

    let missing = [
        (
            "missing condition",
            cas(KEY, None, put(b"x"), native::CasFailure::ReadCurrent),
        ),
        (
            "missing mutation",
            cas(
                KEY,
                Some(ConditionKind::ModRevision(0)),
                None,
                native::CasFailure::Nothing,
            ),
        ),
        (
            "unspecified failure",
            cas(
                KEY,
                Some(ConditionKind::ModRevision(0)),
                put(b"x"),
                native::CasFailure::Unspecified,
            ),
        ),
    ];

    for (name, request) in missing {
        let response = call_cas(&store, request).await;
        let header = response.header.as_ref().unwrap();
        assert!(
            matches!(
                error_kind(error(header)),
                native::error::Kind::InvalidRequest(_)
            ),
            "{name}"
        );
        assert!(response.execution.is_none(), "{name}");
        assert!(response.result.is_none(), "{name}");
    }

    let response = call_cas(
        &store,
        cas(KEY, None, put(b"x"), native::CasFailure::ReadCurrent),
    )
    .await;
    assert_eq!(
        argument(error(response.header.as_ref().unwrap())),
        ("condition", "cas condition kind is required")
    );

    let created = call_cas(&store, create(KEY, b"v1")).await;
    assert!(execution(&created).revision > 1);
    fixture.close().await;
}

#[tokio::test]
async fn test_kv_envelope_rejections() {
    let (store, fixture) = store().await;

    // cluster 不匹配：结构化 expected/actual，响应头保持服务端 cluster。
    let mut wrong_cluster = range(point(KEY), 0);
    wrong_cluster.header = Some(header(2));
    let cluster = call_range(&store, wrong_cluster).await;
    let cluster_header = cluster.header.as_ref().unwrap();
    assert_eq!(cluster_header.cluster_id, CLUSTER_ID);
    let native::error::Kind::InvalidRequest(invalid) = error_kind(error(cluster_header)) else {
        panic!("cluster mismatch must be InvalidRequest");
    };
    let Some(native::invalid_request::Cause::ClusterIdMismatch(mismatch)) = &invalid.cause else {
        panic!("cluster mismatch must keep structured expected/actual");
    };
    assert_eq!(mismatch.expected_cluster_id, CLUSTER_ID);
    assert_eq!(mismatch.actual_cluster_id, 2);

    // epoch 与不可变描述不等：保留 requested/current。
    let mut wrong_epoch = range(point(KEY), 0);
    wrong_epoch.context = Some(native::RegionContext {
        region_id: 1,
        epoch: Some(native::RegionEpoch {
            version: 2,
            conf_ver: EPOCH.1,
        }),
    });
    let epoch = call_range(&store, wrong_epoch).await;
    let native::error::Kind::EpochMismatch(mismatch) =
        error_kind(error(epoch.header.as_ref().unwrap()))
    else {
        panic!("epoch mismatch must be typed");
    };
    assert_eq!(mismatch.region_id, 1);
    assert_eq!(
        mismatch.current_epoch,
        Some(native::RegionEpoch {
            version: EPOCH.0,
            conf_ver: EPOCH.1
        })
    );

    // 未注册 Region：region 0 与 9 都是精确 miss，没有默认 Region。
    for region_id in [0, 9] {
        let mut unknown = range(point(KEY), 0);
        unknown.context = Some(context(region_id));
        let response = call_range(&store, unknown).await;
        let native::error::Kind::RegionNotFound(not_found) =
            error_kind(error(response.header.as_ref().unwrap()))
        else {
            panic!("unregistered region must be RegionNotFound");
        };
        assert_eq!(not_found.region_id, region_id);
    }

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
            request.context = Some(native::RegionContext {
                region_id: 1,
                epoch: None,
            });
            request
        }),
    ] {
        let response = call_range(&store, request).await;
        assert!(
            matches!(
                error_kind(error(response.header.as_ref().unwrap())),
                native::error::Kind::InvalidRequest(_)
            ),
            "{name}"
        );
    }

    let created = call_cas(&store, create(KEY, b"v1")).await;
    assert!(execution(&created).revision > 1);
    fixture.close().await;
}

#[tokio::test]
async fn test_multiple_regions_response_identity() {
    const KEY2: &[u8] = b"/registry/services/default/svc-a";

    let config = crate::node::test_support::configs();
    let mut store_meta = StoreMeta::new(CLUSTER_ID, 1);
    store_meta.add_region(crate::command::Region {
        region_id: 1,
        range: crate::command::Interval {
            start_key: Bytes::from_static(b"/registry/pods/"),
            end_key: Bytes::from_static(b"/registry/pods0"),
        },
        epoch: crate::command::RegionEpoch::default(),
        peers: vec![crate::command::Peer {
            peer_id: 1,
            store_id: store_meta.store_id,
        }],
    });
    store_meta.add_region(crate::command::Region {
        region_id: 2,
        range: crate::command::Interval {
            start_key: Bytes::from_static(b"/registry/services/"),
            end_key: Bytes::from_static(b"/registry/services0"),
        },
        epoch: crate::command::RegionEpoch::default(),
        peers: vec![crate::command::Peer {
            peer_id: 2,
            store_id: store_meta.store_id,
        }],
    });
    let fixture = crate::node::test_support::tso_fixture(CLUSTER_ID).await;
    let storage = crate::raft::SharedStorage::open(&config.storage.data_dir).unwrap();
    let snapshots = crate::raft::SnapshotManager::new(config.storage.snap_dir.clone());
    let (scheduler, revision_rx, address_rx) = crate::context::test_scheduler_ports();
    let node = Arc::new(NodeStorage::new(
        Arc::new(NodeContext {
            config,
            store_meta,
            scheduler,
        }),
        storage,
        snapshots,
        fixture.heartbeats(),
        fixture.scheduler(),
        crate::command::Store {
            store_id: 1,
            client_address: String::from("127.0.0.1:0"),
            peer_address: String::from("127.0.0.1:0"),
        },
        crate::node::SchedulerPorts {
            revisions: revision_rx,
            addresses: address_rx,
        },
    ));
    node.start(fixture.stop_receiver()).await.unwrap();
    let fixture = StoreFixture {
        tso: fixture,
        node: node.clone(),
    };
    let store = KvStore::new(node.clone());

    let mut create_region2 = create(KEY2, b"v1");
    create_region2.context = Some(context(2));
    let created = call_cas(&store, create_region2).await;
    let created_execution = *execution(&created);
    let region2_created_revision = created_execution.revision;
    assert_eq!(created_execution.store_id, 1);
    assert_eq!(created_execution.region_id, 2);
    assert!(region2_created_revision > 1);

    let pod = call_cas(&store, create(KEY, b"v1")).await;
    let region1_created_revision = execution(&pod).revision;
    assert_eq!(execution(&pod).region_id, 1);
    assert!(region1_created_revision > region2_created_revision);

    let updated = call_cas(&store, update(KEY, region1_created_revision, b"v2")).await;
    let region1_updated_revision = execution(&updated).revision;
    assert_eq!(execution(&updated).region_id, 1);
    assert!(region1_updated_revision > region1_created_revision);

    let mut stale = update(KEY2, 0, b"v2");
    stale.context = Some(context(2));
    let stale = call_cas(&store, stale).await;
    let stale_execution = *execution(&stale);
    let region2_failed_revision = stale_execution.revision;
    assert_eq!(stale_execution.region_id, 2);
    assert!(region2_failed_revision > region2_created_revision + 1);
    assert!(region2_failed_revision > region1_updated_revision);
    let CasResultKind::FailedReadCurrent(stale) = cas_kind(&stale) else {
        panic!("stale compare must report the failed read");
    };
    assert_eq!(stale.current.as_ref().unwrap().value, b"v1".as_slice());

    let mut services_range = range(interval(b"/registry/services/", b"/registry/services0"), 0);
    services_range.context = Some(context(2));
    let services = call_range(&store, services_range).await;
    assert_eq!(services.execution.as_ref().unwrap().region_id, 2);
    assert_eq!(
        services.execution.as_ref().unwrap().revision,
        region2_failed_revision
    );
    assert_eq!(range_result(&services).count, 1);
    assert_eq!(range_result(&services).kvs[0].key, KEY2);

    let mut misdirected = create(KEY, b"x");
    misdirected.context = Some(context(2));
    let misdirected = call_cas(&store, misdirected).await;
    let native::error::Kind::KeyOutOfRegion(out) =
        error_kind(error(misdirected.header.as_ref().unwrap()))
    else {
        panic!("misdirected key must be KeyOutOfRegion");
    };
    assert_eq!(out.region_id, 2);
    assert_eq!(
        out.current_range,
        Some(native::Interval {
            start_key: Bytes::from_static(b"/registry/services/"),
            end_key: Bytes::from_static(b"/registry/services0"),
        })
    );

    let pod_after = call_range(&store, range(point(KEY), 0)).await;
    assert_eq!(pod_after.execution.as_ref().unwrap().region_id, 1);
    assert_eq!(
        pod_after.execution.as_ref().unwrap().revision,
        region2_failed_revision
    );
    assert_eq!(range_result(&pod_after).kvs[0].value, b"v2".as_slice());
    assert_eq!(
        range_result(&pod_after).kvs[0].mod_revision,
        region1_updated_revision
    );
    let mut services_after = range(interval(b"/registry/services/", b"/registry/services0"), 0);
    services_after.context = Some(context(2));
    services_after.count_only = true;
    let services_after = call_range(&store, services_after).await;
    assert_eq!(
        services_after.execution.as_ref().unwrap().revision,
        region2_failed_revision
    );
    assert_eq!(range_result(&services_after).count, 1);

    let mut unknown = range(point(KEY), 0);
    unknown.context = Some(context(9));
    let unknown = call_range(&store, unknown).await;
    let native::error::Kind::RegionNotFound(not_found) =
        error_kind(error(unknown.header.as_ref().unwrap()))
    else {
        panic!("unregistered region must be RegionNotFound");
    };
    assert_eq!(not_found.region_id, 9);
    fixture.close().await;
}
