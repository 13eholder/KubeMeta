use std::sync::Arc;

use bytes::Bytes;
use proto::etcdserverpb::kv_server::Kv;
use proto::etcdserverpb::response_op::Response as ResponseUnion;
use proto::etcdserverpb::{
    CompactionRequest, CompactionResponse, DeleteRangeRequest, DeleteRangeResponse, PutRequest,
    PutResponse, RangeRequest, RangeResponse, ResponseHeader, ResponseOp, TxnRequest, TxnResponse,
};
use proto::mvccpb::KeyValue as ProtoKeyValue;
use tonic::{Request, Response, Status};

use crate::command::{
    KeyValue, RangeCommand, RangeOutcome, TxnCommand, TxnFailure, TxnOutcome, TxnResponseKind,
    TxnResult,
};
use crate::peer::PeerError;
use crate::router::Router;

mod convert;

pub struct KvStore {
    router: Arc<Router>,
}

impl KvStore {
    pub(crate) fn new(router: Arc<Router>) -> Self {
        Self { router }
    }
}

#[tonic::async_trait]
impl Kv for KvStore {
    async fn range(
        &self,
        request: Request<RangeRequest>,
    ) -> Result<Response<RangeResponse>, Status> {
        let command = RangeCommand::try_from(request.into_inner())?;
        let outcome = self.router.range(command).map_err(peer_status)?;
        Ok(Response::new(range_response(outcome)))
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
        let command = TxnCommand::try_from(request.into_inner())?;
        let response_kind = command.response_kind();
        let failure = command.failure;
        let outcome = self.router.txn(command).map_err(peer_status)?;
        Ok(Response::new(txn_response(outcome, response_kind, failure)))
    }

    async fn compact(
        &self,
        _request: Request<CompactionRequest>,
    ) -> Result<Response<CompactionResponse>, Status> {
        Err(Status::unimplemented("KV Compact is not implemented"))
    }
}

fn peer_status(error: PeerError) -> Status {
    match error {
        PeerError::Unavailable => Status::unavailable("peer is unavailable"),
        PeerError::FutureRevision => Status::out_of_range(error.to_string()),
    }
}

fn response_header(revision: i64) -> ResponseHeader {
    ResponseHeader {
        cluster_id: 0,
        member_id: 0,
        revision,
        raft_term: 0,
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

fn range_response(outcome: RangeOutcome) -> RangeResponse {
    RangeResponse {
        header: Some(response_header(outcome.revision)),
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

fn txn_response(
    outcome: TxnOutcome,
    response_kind: TxnResponseKind,
    failure: TxnFailure,
) -> TxnResponse {
    let revision = outcome.revision;
    let header = response_header(revision);
    let (succeeded, responses) = match outcome.result {
        TxnResult::Applied(_) => {
            let response = match response_kind {
                TxnResponseKind::Put => ResponseUnion::ResponsePut(PutResponse {
                    header: Some(header),
                    prev_kv: None,
                }),
                TxnResponseKind::Delete => {
                    ResponseUnion::ResponseDeleteRange(DeleteRangeResponse {
                        header: Some(header),
                        deleted: 1,
                        prev_kvs: Vec::new(),
                    })
                }
            };
            (
                true,
                vec![ResponseOp {
                    response: Some(response),
                }],
            )
        }
        TxnResult::CompareFailed(current) => {
            let responses = match failure {
                TxnFailure::Nothing => Vec::new(),
                TxnFailure::ReadCurrent => {
                    let count = i64::from(current.is_some());
                    vec![ResponseOp {
                        response: Some(ResponseUnion::ResponseRange(RangeResponse {
                            header: Some(header),
                            kvs: current.into_iter().map(proto_key_value).collect(),
                            more: false,
                            count,
                        })),
                    }]
                }
            };
            (false, responses)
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
    mod service {
        mod kv {
            use std::sync::Arc;

            use proto::etcdserverpb::compare::{CompareResult, CompareTarget, TargetUnion};
            use proto::etcdserverpb::request_op::Request as RequestUnion;
            use proto::etcdserverpb::response_op::Response as ResponseUnion;
            use proto::etcdserverpb::{
                Compare as ProtoCompare, DeleteRangeRequest, PutRequest, RangeRequest, RequestOp,
                TxnRequest,
            };
            use tonic::{Code, Request};

            use super::super::super::*;
            use crate::peer::Peer;

            const KEY: &[u8] = b"/registry/pods/default/pod-a";
            const KEY_B: &[u8] = b"/registry/pods/default/pod-b";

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

            fn txn(
                compare_revision: i64,
                success: RequestOp,
                failure: Vec<RequestOp>,
            ) -> TxnRequest {
                TxnRequest {
                    compare: vec![compare(compare_revision)],
                    success: vec![success],
                    failure,
                }
            }

            fn version_txn(version: i64, value: &[u8]) -> TxnRequest {
                TxnRequest {
                    compare: vec![version_compare(version)],
                    success: vec![put(value)],
                    failure: vec![get()],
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
                }
            }

            fn store() -> (KvStore, Arc<Router>) {
                let router = Arc::new(Router::new(Peer::new()));
                (KvStore::new(Arc::clone(&router)), router)
            }

            #[tokio::test]
            async fn test_kv_txn_range() {
                let (store, router) = store();

                let created = Kv::txn(&store, Request::new(txn(0, put(b"v1"), Vec::new())))
                    .await
                    .unwrap()
                    .into_inner();
                assert!(created.succeeded);
                let created_revision = created.header.as_ref().unwrap().revision;
                assert!(created_revision > 0);
                let Some(ResponseUnion::ResponsePut(response)) =
                    created.responses[0].response.as_ref()
                else {
                    panic!("create must return a put response");
                };
                assert_eq!(response.header.as_ref().unwrap().revision, created_revision);

                let duplicate =
                    Kv::txn(&store, Request::new(txn(0, put(b"duplicate"), Vec::new())))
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

                router.shutdown().unwrap();
            }

            #[tokio::test]
            async fn test_kv_range_options() {
                let (store, router) = store();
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

                router.shutdown().unwrap();
            }
            #[tokio::test]
            async fn test_kv_compare_failed_revision() {
                let (store, router) = store();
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
                let Some(ResponseUnion::ResponseRange(response)) =
                    failed.responses[0].response.as_ref()
                else {
                    panic!("compare failure must return a range response");
                };
                assert_eq!(response.header.as_ref().unwrap().revision, revision);
                assert_eq!(response.kvs[0].value, b"v1");
                router.shutdown().unwrap();
            }

            #[tokio::test]
            async fn test_kv_txn_upsert() {
                let (store, router) = store();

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
                let Some(ResponseUnion::ResponseRange(response)) =
                    failed.responses[0].response.as_ref()
                else {
                    panic!("upsert failure must return a range response");
                };
                assert_eq!(
                    response.header.as_ref().unwrap().revision,
                    failed.header.as_ref().unwrap().revision
                );
                assert_eq!(response.kvs[0].value, b"v1");
                router.shutdown().unwrap();
            }

            #[tokio::test]
            async fn test_kv_txn_version() {
                let (store, router) = store();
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
                let Some(ResponseUnion::ResponseRange(response)) =
                    failed.responses[0].response.as_ref()
                else {
                    panic!("stale version must return a range response");
                };
                assert_eq!(
                    response.header.as_ref().unwrap().revision,
                    failed.header.as_ref().unwrap().revision
                );
                assert_eq!(response.kvs[0].value, b"v2");
                assert_eq!(response.kvs[0].version, 2);
                router.shutdown().unwrap();
            }

            #[tokio::test]
            async fn test_kv_range_errors() {
                let (store, router) = store();

                let future = Kv::range(
                    &store,
                    Request::new(RangeRequest {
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
                        key: b"/registry/pods/".to_vec(),
                        range_end: b"/registry/secrets0".to_vec(),
                        ..Default::default()
                    }),
                )
                .await
                .unwrap_err();
                assert_eq!(invalid.code(), Code::InvalidArgument);

                router.shutdown().unwrap();
            }
        }
    }
}
