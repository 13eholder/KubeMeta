use proto::etcdserverpb::compare::{CompareResult, CompareTarget, TargetUnion};
use proto::etcdserverpb::request_op::Request;
use proto::etcdserverpb::{Compare as ProtoCompare, DeleteRangeRequest, PutRequest, RequestOp};

use super::*;
use crate::command::{DeleteCommand, KeyRange, RangeCommand, TxnFailure, TxnOption, TxnSuccess};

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
        header: None,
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
    let range = RangeCommand::try_from(RangeRequest {
        key: b"/registry/pods/".to_vec(),
        range_end: b"/registry/pods0".to_vec(),
        limit: 101,
        revision: 42,
        keys_only: true,
        count_only: true,
        ..Default::default()
    })
    .unwrap();

    assert_eq!(range.option().at_revision, 42);
    assert_eq!(range.option().limit, 101);
    assert!(range.option().keys_only);
    assert!(range.option().count_only);
    assert_eq!(
        range.range().full(),
        &KeyRange::Interval {
            start: Bytes::from_static(b"/registry/pods/"),
            end: Some(Bytes::from_static(b"/registry/pods0")),
        }
    );
    assert_eq!(range.range().resource(), b"/registry/pods/");
    assert_eq!(
        range.range().local(),
        &KeyRange::Interval {
            start: Bytes::new(),
            end: None,
        }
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
            "range key must not be empty",
        ),
        (
            "negative limit",
            RangeRequest {
                limit: -1,
                ..baseline.clone()
            },
            "range limit must not be negative",
        ),
        (
            "negative revision",
            RangeRequest {
                revision: -1,
                ..baseline.clone()
            },
            "range revision must not be negative",
        ),
        (
            "sort order",
            RangeRequest {
                sort_order: SortOrder::Ascend as i32,
                ..baseline.clone()
            },
            "range sorting is not supported",
        ),
        (
            "sort target",
            RangeRequest {
                sort_target: SortTarget::Value as i32,
                ..baseline.clone()
            },
            "range sorting is not supported",
        ),
        (
            "serializable",
            RangeRequest {
                serializable: true,
                ..baseline.clone()
            },
            "serializable range is not supported",
        ),
        (
            "minimum mod revision",
            RangeRequest {
                min_mod_revision: 1,
                ..baseline.clone()
            },
            "range revision filters are not supported",
        ),
        (
            "maximum mod revision",
            RangeRequest {
                max_mod_revision: 1,
                ..baseline.clone()
            },
            "range revision filters are not supported",
        ),
        (
            "minimum create revision",
            RangeRequest {
                min_create_revision: 1,
                ..baseline.clone()
            },
            "range revision filters are not supported",
        ),
        (
            "maximum create revision",
            RangeRequest {
                max_create_revision: 1,
                ..baseline
            },
            "range revision filters are not supported",
        ),
        (
            "reversed bounds",
            RangeRequest {
                key: b"/registry/pods/default/b".to_vec(),
                range_end: b"/registry/pods/default/a".to_vec(),
                ..Default::default()
            },
            "range bounds must be ordered",
        ),
        (
            "cross resource",
            RangeRequest {
                key: b"/registry/pods/".to_vec(),
                range_end: b"/registry/secrets0".to_vec(),
                ..Default::default()
            },
            "range must stay within one Kubernetes resource",
        ),
        (
            "unsupported special range",
            RangeRequest {
                key: b"compact_rev_key".to_vec(),
                range_end: b"compact_rev_kez".to_vec(),
                ..Default::default()
            },
            "range must stay within one Kubernetes resource",
        ),
    ];

    for (name, request, message) in invalid {
        let error = RangeCommand::try_from(request).unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument, "{name}");
        assert_eq!(error.message(), message, "{name}");
    }
}

#[test]
fn test_txn_supported_shapes() {
    let cases = [
        (
            "create",
            TxnRequest {
                compare: vec![compare(b"k", CompareTarget::Mod, 0)],
                success: vec![put(b"k", b"value", 0)],
                failure: vec![],
                header: None,
            },
            TxnOption::IfModRevision(0),
            TxnFailure::Nothing,
            TxnSuccess::Put(crate::command::PutCommand {
                value: b"value".to_vec().into(),
                lease_id: 0,
            }),
        ),
        (
            "upsert",
            TxnRequest {
                compare: vec![compare(b"k", CompareTarget::Mod, 0)],
                success: vec![put(b"k", b"next", 0)],
                failure: vec![get(b"k")],
                header: None,
            },
            TxnOption::IfModRevision(0),
            TxnFailure::ReadCurrent,
            TxnSuccess::Put(crate::command::PutCommand {
                value: b"next".to_vec().into(),
                lease_id: 0,
            }),
        ),
        (
            "update",
            TxnRequest {
                compare: vec![compare(b"k", CompareTarget::Mod, 9)],
                success: vec![put(b"k", b"next", 0)],
                failure: vec![get(b"k")],
                header: None,
            },
            TxnOption::IfModRevision(9),
            TxnFailure::ReadCurrent,
            TxnSuccess::Put(crate::command::PutCommand {
                value: b"next".to_vec().into(),
                lease_id: 0,
            }),
        ),
        (
            "version",
            TxnRequest {
                compare: vec![compare(b"k", CompareTarget::Version, 3)],
                success: vec![put(b"k", b"next", 0)],
                failure: vec![get(b"k")],
                header: None,
            },
            TxnOption::IfVersion(3),
            TxnFailure::ReadCurrent,
            TxnSuccess::Put(crate::command::PutCommand {
                value: b"next".to_vec().into(),
                lease_id: 0,
            }),
        ),
        (
            "delete",
            TxnRequest {
                compare: vec![compare(b"k", CompareTarget::Mod, 9)],
                success: vec![RequestOp {
                    request: Some(Request::RequestDeleteRange(DeleteRangeRequest {
                        key: b"k".to_vec(),
                        ..Default::default()
                    })),
                }],
                failure: vec![get(b"k")],
                header: None,
            },
            TxnOption::IfModRevision(9),
            TxnFailure::ReadCurrent,
            TxnSuccess::Delete(DeleteCommand),
        ),
    ];

    for (name, request, option, failure, success) in cases {
        let command = TxnCommand::try_from(request).unwrap();
        assert_eq!(command.key.as_ref(), b"k", "{name}");
        assert_eq!(command.option, option, "{name}");
        assert_eq!(command.failure, failure, "{name}");
        assert_eq!(command.success, success, "{name}");
    }
}

#[test]
fn test_delete_supported() {
    let command = DeleteCommand::try_from(DeleteRangeRequest {
        key: b"k".to_vec(),
        ..Default::default()
    })
    .unwrap();
    assert_eq!(command, DeleteCommand);
}

#[test]
fn test_delete_unsupported() {
    let invalid = [
        (
            DeleteRangeRequest::default(),
            "delete key must not be empty",
        ),
        (
            DeleteRangeRequest {
                key: b"k".to_vec(),
                range_end: b"z".to_vec(),
                ..Default::default()
            },
            "delete only accepts a single key",
        ),
        (
            DeleteRangeRequest {
                key: b"k".to_vec(),
                prev_kv: true,
                ..Default::default()
            },
            "delete only accepts a single key",
        ),
    ];
    for (request, message) in invalid {
        let error = DeleteCommand::try_from(request).unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(error.message(), message);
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
        request.success[0].request = Some(Request::RequestDeleteRange(DeleteRangeRequest {
            key: b"other".to_vec(),
            ..Default::default()
        }));
    });
    assert_invalid_txn(|request| success_put_mut(request).prev_kv = true);
    assert_invalid_txn(|request| success_put_mut(request).ignore_value = true);
    assert_invalid_txn(|request| success_put_mut(request).ignore_lease = true);
    assert_invalid_txn(|request| success_put_mut(request).lease = 7);
    assert_invalid_txn(|request| request.success[0] = get(b"k"));
    assert_invalid_txn(|request| {
        request.success[0].request = Some(Request::RequestTxn(TxnRequest::default()));
    });

    assert_invalid_txn(|request| {
        request.success[0].request = Some(Request::RequestDeleteRange(DeleteRangeRequest {
            key: b"k".to_vec(),
            range_end: b"z".to_vec(),
            ..Default::default()
        }));
    });
    assert_invalid_txn(|request| {
        request.success[0].request = Some(Request::RequestDeleteRange(DeleteRangeRequest {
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
        request.success[0].request = Some(Request::RequestDeleteRange(DeleteRangeRequest {
            key: b"k".to_vec(),
            ..Default::default()
        }));
    });
    assert_invalid_txn(|request| {
        request.compare[0] = compare(b"k", CompareTarget::Mod, 0);
        request.success[0].request = Some(Request::RequestDeleteRange(DeleteRangeRequest {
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
            ..Default::default()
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
        ..Default::default()
    })
    .unwrap_err();
    assert_eq!(physical_error.code(), tonic::Code::InvalidArgument);
    let zero_revision_error = CompactCommand::try_from(CompactionRequest {
        revision: 0,
        ..Default::default()
    })
    .unwrap_err();
    assert_eq!(zero_revision_error.code(), tonic::Code::InvalidArgument);
    let negative_revision_error = CompactCommand::try_from(CompactionRequest {
        revision: -1,
        physical: false,
        ..Default::default()
    })
    .unwrap_err();
    assert_eq!(negative_revision_error.code(), tonic::Code::InvalidArgument);
}
