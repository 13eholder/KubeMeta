use std::sync::Arc;

use proto::etcdserverpb::kv_server::Kv;
use proto::etcdserverpb::response_op::Response as ResponseUnion;
use proto::etcdserverpb::{
    CompactionRequest, CompactionResponse, DeleteRangeRequest, DeleteRangeResponse, PutRequest,
    PutResponse, RangeRequest, RangeResponse, ResponseOp, TxnRequest, TxnResponse,
};
use proto::mvccpb::KeyValue as ProtoKeyValue;
use tonic::{Request, Response, Status};

use crate::command::{KeyValue, RangeCommand, RangeOutcome, TxnCommand, TxnOutcome, TxnResult};
use crate::node::{NodeStorage, StoreMeta};
use crate::service::{command_meta, peer_status, response_header};

mod convert;

pub struct KvStore {
    node: Arc<NodeStorage>,
}

impl KvStore {
    pub(crate) fn new(node: Arc<NodeStorage>) -> Self {
        Self { node }
    }
}

#[tonic::async_trait]
impl Kv for KvStore {
    async fn range(
        &self,
        request: Request<RangeRequest>,
    ) -> Result<Response<RangeResponse>, Status> {
        let mut request = request.into_inner();
        let meta = command_meta(request.header.take());
        let command = RangeCommand::try_from(request)?;
        let region_id = meta.region_id;
        let outcome = self.node.range(meta, command).await.map_err(peer_status)?;
        Ok(Response::new(range_response(
            self.node.store_meta(),
            region_id,
            outcome,
        )))
    }

    async fn put(&self, _request: Request<PutRequest>) -> Result<Response<PutResponse>, Status> {
        Err(Status::unimplemented("KV Put is not implemented"))
    }

    async fn delete_range(
        &self,
        _request: Request<DeleteRangeRequest>,
    ) -> Result<Response<DeleteRangeResponse>, Status> {
        Err(Status::unimplemented("KV DeleteRange is not implemented"))
    }

    async fn txn(&self, request: Request<TxnRequest>) -> Result<Response<TxnResponse>, Status> {
        let mut request = request.into_inner();
        let meta = command_meta(request.header.take());
        let command = TxnCommand::try_from(request)?;
        let region_id = meta.region_id;
        let outcome = self.node.txn(meta, command).await.map_err(peer_status)?;
        Ok(Response::new(txn_response(
            self.node.store_meta(),
            region_id,
            outcome,
        )))
    }

    async fn compact(
        &self,
        _request: Request<CompactionRequest>,
    ) -> Result<Response<CompactionResponse>, Status> {
        Err(Status::unimplemented("KV Compact is not implemented"))
    }
}

fn proto_key_value(value: KeyValue) -> ProtoKeyValue {
    ProtoKeyValue {
        key: value.key.to_vec(),
        create_revision: value.create_revision,
        mod_revision: value.mod_revision,
        value: value.value.unwrap_or_default().to_vec(),
        version: value.version,
        lease: 0,
    }
}

fn range_response(store_meta: &StoreMeta, region_id: u64, outcome: RangeOutcome) -> RangeResponse {
    RangeResponse {
        header: Some(response_header(
            store_meta,
            region_id,
            outcome.revision,
            outcome.raft_term,
        )),
        kvs: outcome
            .result
            .kvs
            .into_iter()
            .map(proto_key_value)
            .collect(),
        more: outcome.result.more,
        count: outcome.result.count,
    }
}

fn txn_response(store_meta: &StoreMeta, region_id: u64, outcome: TxnOutcome) -> TxnResponse {
    let header = response_header(store_meta, region_id, outcome.revision, outcome.raft_term);
    let (succeeded, responses) = match outcome.result {
        TxnResult::AppliedPut(_) => (
            true,
            vec![ResponseOp {
                response: Some(ResponseUnion::ResponsePut(PutResponse {
                    header: Some(header),
                    prev_kv: None,
                })),
            }],
        ),
        TxnResult::AppliedDelete(_) => (
            true,
            vec![ResponseOp {
                response: Some(ResponseUnion::ResponseDeleteRange(DeleteRangeResponse {
                    header: Some(header),
                    deleted: 1,
                    prev_kvs: Vec::new(),
                })),
            }],
        ),
        TxnResult::FailedNothing => (false, Vec::new()),
        TxnResult::FailedReadCurrent(current) => {
            let count = i64::from(current.is_some());
            (
                false,
                vec![ResponseOp {
                    response: Some(ResponseUnion::ResponseRange(RangeResponse {
                        header: Some(header),
                        kvs: current.into_iter().map(proto_key_value).collect(),
                        more: false,
                        count,
                    })),
                }],
            )
        }
    };
    TxnResponse {
        header: Some(header),
        succeeded,
        responses,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use proto::etcdserverpb::compare::{CompareResult, CompareTarget, TargetUnion};
    use proto::etcdserverpb::request_op::Request as RequestUnion;
    use proto::etcdserverpb::response_op::Response as ResponseUnion;
    use proto::etcdserverpb::{
        Compare as ProtoCompare, DeleteRangeRequest, PutRequest, RangeRequest, RequestHeader,
        RequestOp, TxnRequest,
    };
    use tonic::{Code, Request};

    use super::*;
    use crate::node::{GlobalCtx, RegionMeta, bootstrap};

    const KEY: &[u8] = b"/registry/pods/default/pod-a";
    const KEY_B: &[u8] = b"/registry/pods/default/pod-b";

    /// 测试默认请求头：单测 store 的生产装配固定 Region 1。
    fn header() -> RequestHeader {
        RequestHeader {
            region_id: 1,
            ..Default::default()
        }
    }

    fn compare(mod_revision: i64) -> ProtoCompare {
        ProtoCompare {
            result: CompareResult::Equal as i32,
            target: CompareTarget::Mod as i32,
            key: KEY.to_vec(),
            target_union: Some(TargetUnion::ModRevision(mod_revision)),
            ..Default::default()
        }
    }

    fn version_compare(version: i64) -> ProtoCompare {
        ProtoCompare {
            result: CompareResult::Equal as i32,
            target: CompareTarget::Version as i32,
            key: KEY.to_vec(),
            target_union: Some(TargetUnion::Version(version)),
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

    fn delete() -> RequestOp {
        RequestOp {
            request: Some(RequestUnion::RequestDeleteRange(DeleteRangeRequest {
                key: KEY.to_vec(),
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

    fn txn(compare_revision: i64, success: RequestOp, failure: Vec<RequestOp>) -> TxnRequest {
        TxnRequest {
            compare: vec![compare(compare_revision)],
            success: vec![success],
            failure,
            header: Some(header()),
        }
    }

    fn version_txn(version: i64, value: &[u8]) -> TxnRequest {
        TxnRequest {
            compare: vec![version_compare(version)],
            success: vec![put(value)],
            failure: vec![get()],
            header: Some(header()),
        }
    }

    fn create(key: &[u8], value: &[u8]) -> TxnRequest {
        TxnRequest {
            compare: vec![ProtoCompare {
                result: CompareResult::Equal as i32,
                target: CompareTarget::Mod as i32,
                key: key.to_vec(),
                target_union: Some(TargetUnion::ModRevision(0)),
                ..Default::default()
            }],
            success: vec![RequestOp {
                request: Some(RequestUnion::RequestPut(PutRequest {
                    key: key.to_vec(),
                    value: value.to_vec(),
                    ..Default::default()
                })),
            }],
            failure: Vec::new(),
            header: Some(header()),
        }
    }

    /// 指定 Region 的请求头：单测装配的多组 Store，路由身份取 region_id。
    fn region_header(region_id: u64) -> RequestHeader {
        RequestHeader {
            region_id,
            ..Default::default()
        }
    }

    fn create_in(region_id: u64, key: &[u8], value: &[u8]) -> TxnRequest {
        TxnRequest {
            compare: vec![ProtoCompare {
                result: CompareResult::Equal as i32,
                target: CompareTarget::Mod as i32,
                key: key.to_vec(),
                target_union: Some(TargetUnion::ModRevision(0)),
                ..Default::default()
            }],
            success: vec![RequestOp {
                request: Some(RequestUnion::RequestPut(PutRequest {
                    key: key.to_vec(),
                    value: value.to_vec(),
                    ..Default::default()
                })),
            }],
            failure: Vec::new(),
            header: Some(region_header(region_id)),
        }
    }

    async fn store() -> KvStore {
        // bootstrap 打开真实 RocksDB 并装配真实 Raft；单测用唯一临时
        // 目录与非零身份，共享前自行添加与生产一致的固定描述。
        let config = crate::node::test_support::configs();
        let mut store_meta = StoreMeta::new(config.node.cluster_id, config.node.member_id);
        store_meta
            .add_region(
                1,
                RegionMeta::interval(
                    Bytes::from_static(b"/registry/"),
                    Bytes::from_static(b"/registry0"),
                ),
            )
            .unwrap();
        let ctx = Arc::new(GlobalCtx { config, store_meta });
        let node = Arc::new(bootstrap(ctx).await.unwrap());
        KvStore::new(node)
    }

    #[tokio::test]
    async fn test_kv_txn_range() {
        let store = store().await;

        let created = Kv::txn(&store, Request::new(txn(0, put(b"v1"), Vec::new())))
            .await
            .unwrap()
            .into_inner();
        assert!(created.succeeded);
        // 响应身份来自 StoreMeta（请求头未提供 cluster/member）且与执行 Region 一致。
        let created_header = created.header.as_ref().unwrap();
        assert_eq!(created_header.cluster_id, 1);
        assert_eq!(created_header.member_id, 1);
        assert_eq!(created_header.region_id, 1);
        let created_revision = created_header.revision;
        assert!(created_revision > 0);
        let Some(ResponseUnion::ResponsePut(response)) = created.responses[0].response.as_ref()
        else {
            panic!("create must return a put response");
        };
        assert_eq!(response.header.as_ref().unwrap(), created_header);

        let duplicate = Kv::txn(&store, Request::new(txn(0, put(b"duplicate"), Vec::new())))
            .await
            .unwrap()
            .into_inner();
        assert!(!duplicate.succeeded);
        assert_eq!(
            duplicate.header.as_ref().unwrap().revision,
            created_revision
        );
        assert!(duplicate.responses.is_empty());

        let updated = Kv::txn(
            &store,
            Request::new(txn(created_revision, put(b"v2"), vec![get()])),
        )
        .await
        .unwrap()
        .into_inner();
        assert!(updated.succeeded);
        let updated_revision = updated.header.as_ref().unwrap().revision;
        assert!(updated_revision > created_revision);

        let range = Kv::range(
            &store,
            Request::new(RangeRequest {
                header: Some(header()),
                key: KEY.to_vec(),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(range.header.as_ref().unwrap().revision, updated_revision);
        assert_eq!(range.kvs[0].value, b"v2");

        let deleted = Kv::txn(
            &store,
            Request::new(txn(updated_revision, delete(), vec![get()])),
        )
        .await
        .unwrap()
        .into_inner();
        assert!(deleted.succeeded);
        let deleted_revision = deleted.header.as_ref().unwrap().revision;
        assert!(deleted_revision > updated_revision);
        let Some(ResponseUnion::ResponseDeleteRange(response)) =
            deleted.responses[0].response.as_ref()
        else {
            panic!("delete must return a delete response");
        };
        assert_eq!(response.header.as_ref().unwrap().revision, deleted_revision);
        assert_eq!(response.deleted, 1);
    }

    #[tokio::test]
    async fn test_kv_range_options() {
        let store = store().await;
        let first = Kv::txn(&store, Request::new(create(KEY, b"v1")))
            .await
            .unwrap()
            .into_inner();
        let second = Kv::txn(&store, Request::new(create(KEY_B, b"v2")))
            .await
            .unwrap()
            .into_inner();
        let revision = second.header.as_ref().unwrap().revision;
        assert!(revision > first.header.as_ref().unwrap().revision);

        let limited = Kv::range(
            &store,
            Request::new(RangeRequest {
                header: Some(header()),
                key: b"/registry/pods/".to_vec(),
                range_end: b"/registry/pods0".to_vec(),
                limit: 1,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(limited.header.as_ref().unwrap().revision, revision);
        assert_eq!(limited.kvs.len(), 1);
        assert_eq!(limited.count, 2);
        assert!(limited.more);

        let count = Kv::range(
            &store,
            Request::new(RangeRequest {
                header: Some(header()),
                key: b"/registry/pods/".to_vec(),
                range_end: b"/registry/pods0".to_vec(),
                count_only: true,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(count.header.as_ref().unwrap().revision, revision);
        assert!(count.kvs.is_empty());
        assert_eq!(count.count, 2);
        assert!(!count.more);

        let keys = Kv::range(
            &store,
            Request::new(RangeRequest {
                header: Some(header()),
                key: b"/registry/pods/".to_vec(),
                range_end: b"/registry/pods0".to_vec(),
                keys_only: true,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(keys.header.as_ref().unwrap().revision, revision);
        assert_eq!(keys.kvs.len(), 2);
        assert!(keys.kvs.iter().all(|value| value.value.is_empty()));
    }
    #[tokio::test]
    async fn test_kv_compare_failed_revision() {
        let store = store().await;
        let created = Kv::txn(&store, Request::new(txn(0, put(b"v1"), Vec::new())))
            .await
            .unwrap()
            .into_inner();
        let revision = created.header.as_ref().unwrap().revision;

        let failed = Kv::txn(
            &store,
            Request::new(txn(revision.saturating_add(10), put(b"v2"), vec![get()])),
        )
        .await
        .unwrap()
        .into_inner();

        assert!(!failed.succeeded);
        assert_eq!(failed.header.as_ref().unwrap().revision, revision);
        let Some(ResponseUnion::ResponseRange(response)) = failed.responses[0].response.as_ref()
        else {
            panic!("compare failure must return a range response");
        };
        assert_eq!(response.header.as_ref().unwrap().revision, revision);
        assert_eq!(response.kvs[0].value, b"v1");
    }

    #[tokio::test]
    async fn test_kv_txn_upsert() {
        let store = store().await;

        let created = Kv::txn(&store, Request::new(txn(0, put(b"v1"), vec![get()])))
            .await
            .unwrap()
            .into_inner();
        assert!(created.succeeded);

        let failed = Kv::txn(&store, Request::new(txn(0, put(b"v2"), vec![get()])))
            .await
            .unwrap()
            .into_inner();
        assert!(!failed.succeeded);
        assert_eq!(
            failed.header.as_ref().unwrap().revision,
            created.header.as_ref().unwrap().revision
        );
        let Some(ResponseUnion::ResponseRange(response)) = failed.responses[0].response.as_ref()
        else {
            panic!("upsert failure must return a range response");
        };
        assert_eq!(
            response.header.as_ref().unwrap().revision,
            failed.header.as_ref().unwrap().revision
        );
        assert_eq!(response.kvs[0].value, b"v1");
    }

    #[tokio::test]
    async fn test_kv_txn_version() {
        let store = store().await;
        Kv::txn(&store, Request::new(create(KEY, b"v1")))
            .await
            .unwrap();

        let updated = Kv::txn(&store, Request::new(version_txn(1, b"v2")))
            .await
            .unwrap()
            .into_inner();
        assert!(updated.succeeded);

        let failed = Kv::txn(&store, Request::new(version_txn(1, b"v3")))
            .await
            .unwrap()
            .into_inner();
        assert!(!failed.succeeded);
        assert_eq!(
            failed.header.as_ref().unwrap().revision,
            updated.header.as_ref().unwrap().revision
        );
        let Some(ResponseUnion::ResponseRange(response)) = failed.responses[0].response.as_ref()
        else {
            panic!("stale version must return a range response");
        };
        assert_eq!(
            response.header.as_ref().unwrap().revision,
            failed.header.as_ref().unwrap().revision
        );
        assert_eq!(response.kvs[0].value, b"v2");
        assert_eq!(response.kvs[0].version, 2);
    }

    #[tokio::test]
    async fn test_kv_range_errors() {
        let store = store().await;

        let future = Kv::range(
            &store,
            Request::new(RangeRequest {
                header: Some(header()),
                key: KEY.to_vec(),
                revision: 1,
                ..Default::default()
            }),
        )
        .await
        .unwrap_err();
        assert_eq!(future.code(), Code::OutOfRange);

        let invalid = Kv::range(
            &store,
            Request::new(RangeRequest {
                header: Some(header()),
                key: b"/registry/pods/".to_vec(),
                range_end: b"/registry/secrets0".to_vec(),
                ..Default::default()
            }),
        )
        .await
        .unwrap_err();
        assert_eq!(invalid.code(), Code::InvalidArgument);
    }

    /// 两组响应身份：共享 StoreMeta 的两个不重叠 Region 经真实 bootstrap
    /// 装配；外层与嵌套响应头身份取自 StoreMeta 与实际执行组，两组
    /// revision 独立，错投在 admission 前拒绝且无副作用。
    #[tokio::test]
    async fn test_multiple_regions_response_identity() {
        const KEY2: &[u8] = b"/registry/services/default/svc-a";

        let config = crate::node::test_support::configs();
        let mut store_meta = StoreMeta::new(config.node.cluster_id, config.node.member_id);
        store_meta
            .add_region(
                1,
                RegionMeta::interval(
                    Bytes::from_static(b"/registry/pods/"),
                    Bytes::from_static(b"/registry/pods0"),
                ),
            )
            .unwrap();
        store_meta
            .add_region(
                2,
                RegionMeta::interval(
                    Bytes::from_static(b"/registry/services/"),
                    Bytes::from_static(b"/registry/services0"),
                ),
            )
            .unwrap();
        let ctx = Arc::new(GlobalCtx { config, store_meta });
        let node = Arc::new(bootstrap(ctx).await.unwrap());
        let store = KvStore::new(node.clone());

        // Region 2 首笔：revision 1；身份来自 StoreMeta，与请求头未提供的
        // cluster/member 无关，region 为实际执行组。
        let created = Kv::txn(&store, Request::new(create_in(2, KEY2, b"v1")))
            .await
            .unwrap()
            .into_inner();
        assert!(created.succeeded);
        let created_header = created.header.as_ref().unwrap();
        assert_eq!(created_header.cluster_id, 1);
        assert_eq!(created_header.member_id, 1);
        assert_eq!(created_header.region_id, 2);
        assert_eq!(created_header.revision, 1);
        let Some(ResponseUnion::ResponsePut(response)) = created.responses[0].response.as_ref()
        else {
            panic!("create must return a put response");
        };
        assert_eq!(response.header.as_ref().unwrap(), created_header);

        // Region 1 首笔 revision 同为 1：两组 revision 独立。
        let pod = Kv::txn(&store, Request::new(create_in(1, KEY, b"v1")))
            .await
            .unwrap()
            .into_inner();
        assert!(pod.succeeded);
        assert_eq!(pod.header.as_ref().unwrap().region_id, 1);
        assert_eq!(pod.header.as_ref().unwrap().revision, 1);

        // Region 1 合法 CAS 更新推进本组 revision。
        let updated = Kv::txn(&store, Request::new(txn(1, put(b"v2"), vec![get()])))
            .await
            .unwrap()
            .into_inner();
        assert!(updated.succeeded);
        assert_eq!(updated.header.as_ref().unwrap().region_id, 1);
        assert_eq!(updated.header.as_ref().unwrap().revision, 2);

        // Region 2 条件失败：ReadCurrent 回读，嵌套头与外层一致且 revision
        // 不前进。
        let stale = TxnRequest {
            compare: vec![ProtoCompare {
                result: CompareResult::Equal as i32,
                target: CompareTarget::Mod as i32,
                key: KEY2.to_vec(),
                target_union: Some(TargetUnion::ModRevision(0)),
                ..Default::default()
            }],
            success: vec![RequestOp {
                request: Some(RequestUnion::RequestPut(PutRequest {
                    key: KEY2.to_vec(),
                    value: b"v2".to_vec(),
                    ..Default::default()
                })),
            }],
            failure: vec![RequestOp {
                request: Some(RequestUnion::RequestRange(RangeRequest {
                    key: KEY2.to_vec(),
                    ..Default::default()
                })),
            }],
            header: Some(region_header(2)),
        };
        let failed = Kv::txn(&store, Request::new(stale))
            .await
            .unwrap()
            .into_inner();
        assert!(!failed.succeeded);
        assert_eq!(failed.header.as_ref().unwrap().region_id, 2);
        assert_eq!(failed.header.as_ref().unwrap().revision, 1);
        let Some(ResponseUnion::ResponseRange(response)) = failed.responses[0].response.as_ref()
        else {
            panic!("stale compare must return a range response");
        };
        assert_eq!(
            response.header.as_ref().unwrap(),
            failed.header.as_ref().unwrap()
        );
        assert_eq!(response.kvs[0].value, b"v1");

        // Region 2 区间读：身份与数据均来自本组。
        let services = Kv::range(
            &store,
            Request::new(RangeRequest {
                header: Some(region_header(2)),
                key: b"/registry/services/".to_vec(),
                range_end: b"/registry/services0".to_vec(),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(services.header.as_ref().unwrap().region_id, 2);
        assert_eq!(services.header.as_ref().unwrap().revision, 1);
        assert_eq!(services.count, 1);
        assert_eq!(services.kvs[0].key, KEY2);
        assert_eq!(services.kvs[0].value, b"v1");

        // 错投：Region 2 头携带 Region 1 的 key，admission 前拒绝。
        let misdirected = Kv::txn(&store, Request::new(create_in(2, KEY, b"x")))
            .await
            .unwrap_err();
        assert_eq!(misdirected.code(), Code::FailedPrecondition);
        // 无副作用：Region 1 revision 仍为 2、值 v2；Region 2 仍只有一笔。
        let pod_after = Kv::range(
            &store,
            Request::new(RangeRequest {
                header: Some(region_header(1)),
                key: KEY.to_vec(),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(pod_after.header.as_ref().unwrap().region_id, 1);
        assert_eq!(pod_after.header.as_ref().unwrap().revision, 2);
        assert_eq!(pod_after.count, 1);
        assert_eq!(pod_after.kvs[0].value, b"v2");
        let services_after = Kv::range(
            &store,
            Request::new(RangeRequest {
                header: Some(region_header(2)),
                key: b"/registry/services/".to_vec(),
                range_end: b"/registry/services0".to_vec(),
                count_only: true,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(services_after.header.as_ref().unwrap().revision, 1);
        assert_eq!(services_after.count, 1);

        // 未描述 Region：精确匹配 miss。
        let unknown = Kv::range(
            &store,
            Request::new(RangeRequest {
                header: Some(region_header(9)),
                key: KEY.to_vec(),
                ..Default::default()
            }),
        )
        .await
        .unwrap_err();
        assert_eq!(unknown.code(), Code::Unavailable);
    }
}
