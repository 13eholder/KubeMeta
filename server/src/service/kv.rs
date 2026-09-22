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
use crate::node::{NodeStorage, StoreIdentity};
use crate::service::{command_meta, peer_status, response_header};

mod convert;

pub struct KvStore {
    node: Arc<NodeStorage>,
    /// 节点身份为静态分配记录，构造时缓存一次。
    identity: StoreIdentity,
}

impl KvStore {
    pub(crate) fn new(node: Arc<NodeStorage>) -> Self {
        let identity = node.identity();
        Self { node, identity }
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
        let outcome = self.node.range(meta, command).await.map_err(peer_status)?;
        Ok(Response::new(range_response(&self.identity, outcome)))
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
        let outcome = self.node.txn(meta, command).await.map_err(peer_status)?;
        Ok(Response::new(txn_response(&self.identity, outcome)))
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

fn range_response(identity: &StoreIdentity, outcome: RangeOutcome) -> RangeResponse {
    RangeResponse {
        header: Some(response_header(
            identity,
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

fn txn_response(identity: &StoreIdentity, outcome: TxnOutcome) -> TxnResponse {
    let header = response_header(identity, outcome.revision, outcome.raft_term);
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

    use proto::etcdserverpb::compare::{CompareResult, CompareTarget, TargetUnion};
    use proto::etcdserverpb::request_op::Request as RequestUnion;
    use proto::etcdserverpb::response_op::Response as ResponseUnion;
    use proto::etcdserverpb::{
        Compare as ProtoCompare, DeleteRangeRequest, PutRequest, RangeRequest, RequestHeader,
        RequestOp, TxnRequest,
    };
    use tonic::{Code, Request};

    use super::*;
    use crate::node::NodeStorage;

    const KEY: &[u8] = b"/registry/pods/default/pod-a";
    const KEY_B: &[u8] = b"/registry/pods/default/pod-b";

    /// 测试默认请求头：单测 store 的 Region 由装配计数器分配为 1。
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

    async fn store() -> KvStore {
        // NodeStorage 打开真实 RocksDB 并装配真实 Raft；
        // 单测用唯一临时目录与非零身份。
        let (node_config, storage_config) = crate::node::test_support::configs();
        let node = Arc::new(NodeStorage::new(node_config, storage_config).await.unwrap());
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
        let created_revision = created.header.as_ref().unwrap().revision;
        assert!(created_revision > 0);
        let Some(ResponseUnion::ResponsePut(response)) = created.responses[0].response.as_ref()
        else {
            panic!("create must return a put response");
        };
        assert_eq!(response.header.as_ref().unwrap().revision, created_revision);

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
        assert_eq!(
            future.message(),
            "etcdserver: mvcc: required revision is a future revision"
        );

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
}
