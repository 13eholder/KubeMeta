#![allow(dead_code)]
#![allow(unused_variables)]

use bytes::Bytes;
use proto::etcdserverpb::compare::{CompareResult, CompareTarget, TargetUnion};
use proto::etcdserverpb::kv_server::Kv;
use proto::etcdserverpb::range_request::{SortOrder, SortTarget};
use proto::etcdserverpb::request_op::Request as RequestUnion;
use proto::etcdserverpb::{
    CompactionRequest, CompactionResponse, Compare as ProtoCompare, DeleteRangeRequest,
    DeleteRangeResponse, PutRequest, PutResponse, RangeRequest, RangeResponse, RequestOp,
    TxnRequest, TxnResponse,
};
use tonic::{Request, Response, Status};

use crate::command::{
    CompactCommand, Compare, DeleteCommand, KvCommand, PutCommand, RangeCommand, TxnCommand,
    TxnFailure, TxnSuccess,
};

pub struct KvStore {
    // state: Arc<State>,
    // rev_alloc: Arc<RevisionAllocator>,
}

#[tonic::async_trait]
impl Kv for KvStore {
    async fn range(
        &self,
        _request: Request<RangeRequest>,
    ) -> Result<Response<RangeResponse>, Status> {
        // K8S读取操作不使用 sort/mod/create_rev/prev_kv/serializable
        // 使用 prefix/limit/rev/count_only/keys_only
        unimplemented!()
    }

    async fn put(&self, _request: Request<PutRequest>) -> Result<Response<PutResponse>, Status> {
        // 收敛到txn操作
        unimplemented!()
    }

    async fn delete_range(
        &self,
        _request: Request<DeleteRangeRequest>,
    ) -> Result<Response<DeleteRangeResponse>, Status> {
        // 收敛到txn操作
        unimplemented!()
    }

    async fn txn(&self, _request: Request<TxnRequest>) -> Result<Response<TxnResponse>, Status> {
        unimplemented!()
    }

    async fn compact(
        &self,
        _request: Request<CompactionRequest>,
    ) -> Result<Response<CompactionResponse>, Status> {
        unimplemented!()
    }
}

impl TryFrom<RangeRequest> for RangeCommand {
    type Error = Status;

    fn try_from(request: RangeRequest) -> Result<Self, Self::Error> {
        if request.key.is_empty() {
            return Err(Status::invalid_argument("range key must not be empty"));
        }
        if request.limit < 0 {
            return Err(Status::invalid_argument("range limit must not be negative"));
        }
        if request.revision < 0 {
            return Err(Status::invalid_argument(
                "range revision must not be negative",
            ));
        }
        if request.sort_order != SortOrder::None as i32
            || request.sort_target != SortTarget::Key as i32
        {
            return Err(Status::invalid_argument("range sorting is not supported"));
        }
        if request.serializable {
            return Err(Status::invalid_argument(
                "serializable range is not supported",
            ));
        }
        if request.min_mod_revision != 0
            || request.max_mod_revision != 0
            || request.min_create_revision != 0
            || request.max_create_revision != 0
        {
            return Err(Status::invalid_argument(
                "range revision filters are not supported",
            ));
        }

        Ok(Self {
            key: Bytes::from(request.key),
            range_end: Bytes::from(request.range_end),
            limit: request.limit,
            revision: request.revision,
            count_only: request.count_only,
            keys_only: request.keys_only,
        })
    }
}

impl TryFrom<RangeRequest> for KvCommand {
    type Error = Status;

    fn try_from(request: RangeRequest) -> Result<Self, Self::Error> {
        RangeCommand::try_from(request).map(Self::Range)
    }
}

impl TryFrom<DeleteRangeRequest> for DeleteCommand {
    type Error = Status;

    fn try_from(request: DeleteRangeRequest) -> Result<Self, Self::Error> {
        if request.key.is_empty() {
            return Err(Status::invalid_argument("delete key must not be empty"));
        }
        if !request.range_end.is_empty() || request.prev_kv {
            return Err(Status::invalid_argument("delete only accepts a single key"));
        }

        Ok(Self {
            key: Bytes::from(request.key),
        })
    }
}

impl TryFrom<TxnRequest> for TxnCommand {
    type Error = Status;

    fn try_from(request: TxnRequest) -> Result<Self, Self::Error> {
        if request.compare.len() != 1 {
            return Err(Status::invalid_argument(
                "txn must contain exactly one compare",
            ));
        }
        if request.success.len() != 1 {
            return Err(Status::invalid_argument(
                "txn must contain exactly one success operation",
            ));
        }
        // failure可以为空,对应创建操作
        if request.failure.len() > 1 {
            return Err(Status::invalid_argument(
                "txn must contain at most one failure operation",
            ));
        }

        let (key, compare) = convert_compare(request.compare.into_iter().next().unwrap())?;
        let success = convert_success(request.success.into_iter().next().unwrap(), key.as_ref())?;
        let failure = convert_failure(request.failure, key.as_ref())?;

        let supported_shape = match (&compare, &success, failure) {
            (Compare::ModRevision(0), TxnSuccess::Put(_), TxnFailure::Nothing) => true,
            (Compare::ModRevision(_), TxnSuccess::Put(_), TxnFailure::ReadCurrent) => true,
            (Compare::ModRevision(revision), TxnSuccess::Delete(_), TxnFailure::ReadCurrent) => {
                *revision > 0
            }
            (Compare::Version(_), TxnSuccess::Put(_), TxnFailure::ReadCurrent) => true,
            _ => false,
        };
        if !supported_shape {
            return Err(Status::invalid_argument(
                "txn does not match a Kubernetes write shape",
            ));
        }

        Ok(Self {
            key,
            compare,
            success,
            failure,
        })
    }
}

impl TryFrom<TxnRequest> for KvCommand {
    type Error = Status;

    fn try_from(request: TxnRequest) -> Result<Self, Self::Error> {
        TxnCommand::try_from(request).map(Self::Txn)
    }
}

impl TryFrom<CompactionRequest> for CompactCommand {
    type Error = Status;

    fn try_from(request: CompactionRequest) -> Result<Self, Self::Error> {
        if request.revision <= 0 {
            return Err(Status::invalid_argument(
                "compaction revision must be positive",
            ));
        }
        if request.physical {
            return Err(Status::invalid_argument(
                "physical compaction is not supported",
            ));
        }

        Ok(Self {
            revision: request.revision,
        })
    }
}

impl TryFrom<CompactionRequest> for KvCommand {
    type Error = Status;

    fn try_from(request: CompactionRequest) -> Result<Self, Self::Error> {
        CompactCommand::try_from(request).map(Self::Compact)
    }
}

fn convert_compare(compare: ProtoCompare) -> Result<(Bytes, Compare), Status> {
    if compare.result != CompareResult::Equal as i32 {
        return Err(Status::invalid_argument(
            "txn only supports equality compare",
        ));
    }
    if compare.key.is_empty() {
        return Err(Status::invalid_argument(
            "txn compare key must not be empty",
        ));
    }
    if !compare.range_end.is_empty() {
        return Err(Status::invalid_argument(
            "txn range compare is not supported",
        ));
    }

    let command = match (compare.target, compare.target_union) {
        (target, Some(TargetUnion::ModRevision(revision)))
            if target == CompareTarget::Mod as i32 && revision >= 0 =>
        {
            Compare::ModRevision(revision)
        }
        (target, Some(TargetUnion::Version(version)))
            if target == CompareTarget::Version as i32 && version >= 0 =>
        {
            Compare::Version(version)
        }
        _ => {
            return Err(Status::invalid_argument(
                "txn compare must contain a matching mod revision or version target",
            ));
        }
    };

    Ok((Bytes::from(compare.key), command))
}

fn convert_success(operation: RequestOp, key: &[u8]) -> Result<TxnSuccess, Status> {
    match operation.request {
        Some(RequestUnion::RequestPut(put)) => {
            if put.key != key {
                return Err(Status::invalid_argument(
                    "txn success key must match compare key",
                ));
            }
            if put.prev_kv || put.ignore_value || put.ignore_lease {
                return Err(Status::invalid_argument(
                    "txn put options are not supported",
                ));
            }

            Ok(TxnSuccess::Put(PutCommand {
                value: Bytes::from(put.value),
                lease_id: put.lease,
            }))
        }
        Some(RequestUnion::RequestDeleteRange(delete)) => {
            let delete = DeleteCommand::try_from(delete)?;
            if delete.key.as_ref() != key {
                return Err(Status::invalid_argument(
                    "txn success key must match compare key",
                ));
            }

            Ok(TxnSuccess::Delete(delete))
        }
        _ => Err(Status::invalid_argument(
            "txn success must be put or delete",
        )),
    }
}

fn convert_failure(failure: Vec<RequestOp>, key: &[u8]) -> Result<TxnFailure, Status> {
    let Some(operation) = failure.into_iter().next() else {
        return Ok(TxnFailure::Nothing);
    };
    let Some(RequestUnion::RequestRange(range)) = operation.request else {
        return Err(Status::invalid_argument(
            "txn failure must be a range request",
        ));
    };
    if range.key.as_slice() != key
        || !range.range_end.is_empty()
        || range.limit != 0
        || range.revision != 0
        || range.sort_order != SortOrder::None as i32
        || range.sort_target != SortTarget::Key as i32
        || range.serializable
        || range.count_only
        || range.keys_only
        || range.min_mod_revision != 0
        || range.max_mod_revision != 0
        || range.min_create_revision != 0
        || range.max_create_revision != 0
    {
        return Err(Status::invalid_argument(
            "txn failure must read the latest value of the compare key",
        ));
    }

    Ok(TxnFailure::ReadCurrent)
}

#[cfg(test)]
mod tests {
    mod command {
        mod kv {
            use proto::etcdserverpb::compare::{CompareResult, CompareTarget, TargetUnion};
            use proto::etcdserverpb::request_op::Request;
            use proto::etcdserverpb::{
                Compare as ProtoCompare, DeleteRangeRequest, PutRequest, RequestOp,
            };

            use super::super::super::*;
            use crate::command::{Compare, DeleteCommand, RangeCommand, TxnFailure, TxnSuccess};

            fn compare(key: &[u8], target: CompareTarget, value: i64) -> ProtoCompare {
                let target_union = match target {
                    CompareTarget::Mod => TargetUnion::ModRevision(value),
                    CompareTarget::Version => TargetUnion::Version(value),
                    _ => unreachable!(),
                };

                ProtoCompare {
                    result: CompareResult::Equal as i32,
                    target: target as i32,
                    key: key.to_vec(),
                    target_union: Some(target_union),
                    ..Default::default()
                }
            }

            fn put(key: &[u8], value: &[u8], lease: i64) -> RequestOp {
                RequestOp {
                    request: Some(Request::RequestPut(PutRequest {
                        key: key.to_vec(),
                        value: value.to_vec(),
                        lease,
                        ..Default::default()
                    })),
                }
            }

            fn get(key: &[u8]) -> RequestOp {
                RequestOp {
                    request: Some(Request::RequestRange(RangeRequest {
                        key: key.to_vec(),
                        limit: 0,
                        ..Default::default()
                    })),
                }
            }

            fn valid_update_txn() -> TxnRequest {
                TxnRequest {
                    compare: vec![compare(b"k", CompareTarget::Mod, 9)],
                    success: vec![put(b"k", b"next", 0)],
                    failure: vec![get(b"k")],
                }
            }

            fn assert_invalid_txn(mutate: impl FnOnce(&mut TxnRequest)) {
                let mut request = valid_update_txn();
                mutate(&mut request);
                let error = TxnCommand::try_from(request).unwrap_err();
                assert_eq!(error.code(), tonic::Code::InvalidArgument);
            }

            fn success_put_mut(request: &mut TxnRequest) -> &mut PutRequest {
                let Some(Request::RequestPut(put)) = request.success[0].request.as_mut() else {
                    panic!("expected put");
                };
                put
            }

            fn failure_range_mut(request: &mut TxnRequest) -> &mut RangeRequest {
                let Some(Request::RequestRange(range)) = request.failure[0].request.as_mut() else {
                    panic!("expected range");
                };
                range
            }

            #[test]
            fn test_range_supported() {
                let request = RangeRequest {
                    key: b"/registry/pods/".to_vec(),
                    range_end: b"/registry/pods0".to_vec(),
                    limit: 101,
                    revision: 42,
                    keys_only: true,
                    count_only: true,
                    ..Default::default()
                };
                let range = RangeCommand::try_from(request.clone()).unwrap();

                assert_eq!(range.key.as_ref(), b"/registry/pods/");
                assert_eq!(range.range_end.as_ref(), b"/registry/pods0");
                assert_eq!(range.limit, 101);
                assert_eq!(range.revision, 42);
                assert!(range.keys_only);
                assert!(range.count_only);
                assert_eq!(
                    KvCommand::try_from(request).unwrap(),
                    KvCommand::Range(range)
                );
            }

            #[test]
            fn test_range_unsupported() {
                let baseline = RangeRequest {
                    key: b"k".to_vec(),
                    ..Default::default()
                };
                let invalid = [
                    (
                        "empty key",
                        RangeRequest {
                            key: vec![],
                            ..baseline.clone()
                        },
                    ),
                    (
                        "negative limit",
                        RangeRequest {
                            limit: -1,
                            ..baseline.clone()
                        },
                    ),
                    (
                        "negative revision",
                        RangeRequest {
                            revision: -1,
                            ..baseline.clone()
                        },
                    ),
                    (
                        "sort order",
                        RangeRequest {
                            sort_order: SortOrder::Ascend as i32,
                            ..baseline.clone()
                        },
                    ),
                    (
                        "sort target",
                        RangeRequest {
                            sort_target: SortTarget::Value as i32,
                            ..baseline.clone()
                        },
                    ),
                    (
                        "serializable",
                        RangeRequest {
                            serializable: true,
                            ..baseline.clone()
                        },
                    ),
                    (
                        "minimum mod revision",
                        RangeRequest {
                            min_mod_revision: 1,
                            ..baseline.clone()
                        },
                    ),
                    (
                        "maximum mod revision",
                        RangeRequest {
                            max_mod_revision: 1,
                            ..baseline.clone()
                        },
                    ),
                    (
                        "minimum create revision",
                        RangeRequest {
                            min_create_revision: 1,
                            ..baseline.clone()
                        },
                    ),
                    (
                        "maximum create revision",
                        RangeRequest {
                            max_create_revision: 1,
                            ..baseline
                        },
                    ),
                ];

                for (name, request) in invalid {
                    let error = RangeCommand::try_from(request).unwrap_err();
                    assert_eq!(error.code(), tonic::Code::InvalidArgument, "{name}");
                }
            }

            #[test]
            fn test_txn_create() {
                let command = TxnCommand::try_from(TxnRequest {
                    compare: vec![compare(b"k", CompareTarget::Mod, 0)],
                    success: vec![put(b"k", b"value", 7)],
                    failure: vec![],
                })
                .unwrap();

                assert_eq!(command.key.as_ref(), b"k");
                assert_eq!(command.compare, Compare::ModRevision(0));
                assert_eq!(command.failure, TxnFailure::Nothing);
                assert_eq!(
                    command.success,
                    TxnSuccess::Put(crate::command::PutCommand {
                        value: b"value".to_vec().into(),
                        lease_id: 7,
                    })
                );
            }

            #[test]
            fn test_txn_upsert() {
                let update = TxnCommand::try_from(TxnRequest {
                    compare: vec![compare(b"k", CompareTarget::Mod, 0)],
                    success: vec![put(b"k", b"next", 0)],
                    failure: vec![get(b"k")],
                })
                .unwrap();

                assert_eq!(update.compare, Compare::ModRevision(0));
                assert_eq!(update.failure, TxnFailure::ReadCurrent);
            }

            #[test]
            fn test_txn_update() {
                let update = TxnCommand::try_from(TxnRequest {
                    compare: vec![compare(b"k", CompareTarget::Mod, 9)],
                    success: vec![put(b"k", b"next", 0)],
                    failure: vec![get(b"k")],
                })
                .unwrap();
                assert_eq!(update.compare, Compare::ModRevision(9));
                assert_eq!(update.failure, TxnFailure::ReadCurrent);
            }

            #[test]
            fn test_txn_version() {
                let version = TxnCommand::try_from(TxnRequest {
                    compare: vec![compare(b"k", CompareTarget::Version, 3)],
                    success: vec![put(b"k", b"next", 0)],
                    failure: vec![get(b"k")],
                })
                .unwrap();
                assert_eq!(version.compare, Compare::Version(3));
            }

            #[test]
            fn test_txn_delete() {
                let command = TxnCommand::try_from(TxnRequest {
                    compare: vec![compare(b"k", CompareTarget::Mod, 9)],
                    success: vec![RequestOp {
                        request: Some(Request::RequestDeleteRange(DeleteRangeRequest {
                            key: b"k".to_vec(),
                            ..Default::default()
                        })),
                    }],
                    failure: vec![get(b"k")],
                })
                .unwrap();

                assert_eq!(
                    command.success,
                    TxnSuccess::Delete(DeleteCommand {
                        key: b"k".to_vec().into(),
                    })
                );
            }

            #[test]
            fn test_delete_supported() {
                let command = DeleteCommand::try_from(DeleteRangeRequest {
                    key: b"k".to_vec(),
                    ..Default::default()
                })
                .unwrap();
                assert_eq!(command.key.as_ref(), b"k");
            }

            #[test]
            fn test_delete_unsupported() {
                let invalid = [
                    DeleteRangeRequest::default(),
                    DeleteRangeRequest {
                        key: b"k".to_vec(),
                        range_end: b"z".to_vec(),
                        ..Default::default()
                    },
                    DeleteRangeRequest {
                        key: b"k".to_vec(),
                        prev_kv: true,
                        ..Default::default()
                    },
                ];
                for request in invalid {
                    let error = DeleteCommand::try_from(request).unwrap_err();
                    assert_eq!(error.code(), tonic::Code::InvalidArgument);
                }
            }

            #[test]
            fn test_txn_structure_unsupported() {
                assert_invalid_txn(|request| request.compare.clear());
                assert_invalid_txn(|request| request.compare.push(request.compare[0].clone()));
                assert_invalid_txn(|request| request.success.clear());
                assert_invalid_txn(|request| request.success.push(request.success[0].clone()));
                assert_invalid_txn(|request| request.failure.push(get(b"k")));
                assert_invalid_txn(|request| request.success[0].request = None);
                assert_invalid_txn(|request| request.failure[0].request = None);
            }

            #[test]
            fn test_txn_compare_unsupported() {
                assert_invalid_txn(|request| request.compare[0].key.clear());
                assert_invalid_txn(|request| {
                    request.compare[0].result = CompareResult::Greater as i32;
                });
                assert_invalid_txn(|request| request.compare[0].range_end = b"z".to_vec());
                assert_invalid_txn(|request| {
                    request.compare[0].target = CompareTarget::Version as i32;
                });
                assert_invalid_txn(|request| {
                    request.compare[0].target = CompareTarget::Value as i32;
                    request.compare[0].target_union = Some(TargetUnion::Value(b"value".to_vec()));
                });
                assert_invalid_txn(|request| {
                    request.compare[0].target_union = Some(TargetUnion::ModRevision(-1));
                });
            }

            #[test]
            fn test_txn_success_unsupported() {
                assert_invalid_txn(|request| success_put_mut(request).key = b"other".to_vec());
                assert_invalid_txn(|request| {
                    request.success[0].request =
                        Some(Request::RequestDeleteRange(DeleteRangeRequest {
                            key: b"other".to_vec(),
                            ..Default::default()
                        }));
                });
                assert_invalid_txn(|request| success_put_mut(request).prev_kv = true);
                assert_invalid_txn(|request| success_put_mut(request).ignore_value = true);
                assert_invalid_txn(|request| success_put_mut(request).ignore_lease = true);
                assert_invalid_txn(|request| request.success[0] = get(b"k"));
                assert_invalid_txn(|request| {
                    request.success[0].request = Some(Request::RequestTxn(TxnRequest::default()));
                });

                assert_invalid_txn(|request| {
                    request.success[0].request =
                        Some(Request::RequestDeleteRange(DeleteRangeRequest {
                            key: b"k".to_vec(),
                            range_end: b"z".to_vec(),
                            ..Default::default()
                        }));
                });
                assert_invalid_txn(|request| {
                    request.success[0].request =
                        Some(Request::RequestDeleteRange(DeleteRangeRequest {
                            key: b"k".to_vec(),
                            prev_kv: true,
                            ..Default::default()
                        }));
                });
            }

            #[test]
            fn test_txn_failure_unsupported() {
                assert_invalid_txn(|request| request.failure[0] = put(b"k", b"value", 0));
                assert_invalid_txn(|request| failure_range_mut(request).key = b"other".to_vec());
                assert_invalid_txn(|request| failure_range_mut(request).range_end = b"z".to_vec());
                assert_invalid_txn(|request| failure_range_mut(request).limit = 1);
                assert_invalid_txn(|request| failure_range_mut(request).revision = 1);
                assert_invalid_txn(|request| failure_range_mut(request).count_only = true);
                assert_invalid_txn(|request| failure_range_mut(request).keys_only = true);
                assert_invalid_txn(|request| {
                    failure_range_mut(request).sort_order = SortOrder::Ascend as i32;
                });
                assert_invalid_txn(|request| {
                    failure_range_mut(request).sort_target = SortTarget::Value as i32;
                });
                assert_invalid_txn(|request| failure_range_mut(request).serializable = true);
                assert_invalid_txn(|request| failure_range_mut(request).min_mod_revision = 1);
                assert_invalid_txn(|request| failure_range_mut(request).max_mod_revision = 1);
                assert_invalid_txn(|request| failure_range_mut(request).min_create_revision = 1);
                assert_invalid_txn(|request| failure_range_mut(request).max_create_revision = 1);
            }

            #[test]
            fn test_txn_shape_unsupported() {
                assert_invalid_txn(|request| request.failure.clear());
                assert_invalid_txn(|request| {
                    request.compare[0] = compare(b"k", CompareTarget::Version, 3);
                    request.success[0].request =
                        Some(Request::RequestDeleteRange(DeleteRangeRequest {
                            key: b"k".to_vec(),
                            ..Default::default()
                        }));
                });
                assert_invalid_txn(|request| {
                    request.compare[0] = compare(b"k", CompareTarget::Mod, 0);
                    request.success[0].request =
                        Some(Request::RequestDeleteRange(DeleteRangeRequest {
                            key: b"k".to_vec(),
                            ..Default::default()
                        }));
                });
            }

            #[test]
            fn test_compaction_supported() {
                assert_eq!(
                    CompactCommand::try_from(CompactionRequest {
                        revision: 42,
                        physical: false,
                    })
                    .unwrap()
                    .revision,
                    42
                );
            }

            #[test]
            fn test_compaction_unsupported() {
                let physical_error = CompactCommand::try_from(CompactionRequest {
                    revision: 42,
                    physical: true,
                })
                .unwrap_err();
                assert_eq!(physical_error.code(), tonic::Code::InvalidArgument);
                let zero_revision_error = CompactCommand::try_from(CompactionRequest {
                    revision: 0,
                    physical: false,
                })
                .unwrap_err();
                assert_eq!(zero_revision_error.code(), tonic::Code::InvalidArgument);
                let negative_revision_error = CompactCommand::try_from(CompactionRequest {
                    revision: -1,
                    physical: false,
                })
                .unwrap_err();
                assert_eq!(negative_revision_error.code(), tonic::Code::InvalidArgument);
            }
        }
    }
}
