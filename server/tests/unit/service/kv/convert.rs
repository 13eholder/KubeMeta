use bytes::Bytes;
use kubemeta_proto::kubemeta::cas_condition::Kind as ConditionKind;
use kubemeta_proto::kubemeta::cas_mutation::Kind as MutationKind;
use kubemeta_proto::kubemeta::key_range::Kind as KeyKind;

use super::*;
use crate::command::{
    DeleteCommand, KeyInterval, KeyRange, KeyValue, RangeResult, TxnFailure, TxnOption, TxnResult,
    TxnSuccess,
};

fn invalid_argument(error: native::Error) -> (String, String) {
    let Some(native::error::Kind::InvalidRequest(invalid)) = error.kind else {
        panic!("expected InvalidRequest");
    };
    let Some(native::invalid_request::Cause::Argument(argument)) = invalid.cause else {
        panic!("expected InvalidRequest.argument");
    };
    (argument.field, argument.reason)
}

fn point(key: &[u8]) -> native::KeyRange {
    native::KeyRange {
        kind: Some(KeyKind::PointKey(Bytes::copy_from_slice(key))),
    }
}

fn interval(start: &[u8], end: Option<&[u8]>) -> native::KeyRange {
    native::KeyRange {
        kind: Some(KeyKind::Interval(native::KeyInterval {
            start_key: Bytes::copy_from_slice(start),
            end_key: end.map(Bytes::copy_from_slice),
        })),
    }
}

fn range_request(range: native::KeyRange) -> native::RangeRequest {
    native::RangeRequest {
        header: None,
        context: None,
        range: Some(range),
        revision: 0,
        limit: 0,
        keys_only: false,
        count_only: false,
    }
}

fn cas_request(
    key: &[u8],
    condition: Option<ConditionKind>,
    mutation: Option<MutationKind>,
    failure: native::CasFailure,
) -> native::CasRequest {
    native::CasRequest {
        header: None,
        context: None,
        key: Bytes::copy_from_slice(key),
        condition: condition.map(|kind| native::CasCondition { kind: Some(kind) }),
        mutation: mutation.map(|kind| native::CasMutation { kind: Some(kind) }),
        failure: failure as i32,
    }
}

fn valid_update() -> native::CasRequest {
    cas_request(
        b"k",
        Some(ConditionKind::ModRevision(9)),
        Some(MutationKind::PutValue(Bytes::from_static(b"next"))),
        native::CasFailure::ReadCurrent,
    )
}

fn assert_invalid_cas(mutate: impl FnOnce(&mut native::CasRequest)) {
    let mut request = valid_update();
    mutate(&mut request);
    let error = TxnCommand::try_from(request).unwrap_err();
    let Some(native::error::Kind::InvalidRequest(_)) = error.kind else {
        panic!("cas wire rejection must be InvalidRequest");
    };
}

#[test]
fn test_range_supported() {
    let mut request = range_request(interval(b"/registry/pods/", Some(b"/registry/pods0")));
    request.revision = 42;
    request.limit = 101;
    request.keys_only = true;
    request.count_only = true;
    let range = RangeCommand::try_from(request).unwrap();

    assert_eq!(range.option().at_revision, 42);
    assert_eq!(range.option().limit, 101);
    assert!(range.option().keys_only);
    assert!(range.option().count_only);
    assert_eq!(
        range.range().full(),
        &KeyRange::Interval(KeyInterval {
            start_key: Bytes::from_static(b"/registry/pods/"),
            end_key: Some(Bytes::from_static(b"/registry/pods0")),
        })
    );
    assert_eq!(range.range().resource(), b"/registry/pods/");
    assert_eq!(
        range.range().local(),
        &KeyRange::Interval(KeyInterval {
            start_key: Bytes::new(),
            end_key: None,
        })
    );

    // Point 是单点读取，不是空上界的区间。
    let point = RangeCommand::try_from(range_request(point(b"/registry/pods/default/a"))).unwrap();
    assert_eq!(
        point.range().full(),
        &KeyRange::PointKey(Bytes::from_static(b"/registry/pods/default/a"))
    );
}

#[test]
fn test_range_wire_rejections() {
    let invalid = [
        ("missing kind", native::KeyRange { kind: None }, "range"),
        (
            "unbounded interval",
            interval(b"/registry/pods/", None),
            "range.interval.end_key",
        ),
        (
            "reversed bounds",
            interval(
                b"/registry/pods/default/b",
                Some(b"/registry/pods/default/a"),
            ),
            "range.interval",
        ),
        (
            "equal bounds",
            interval(
                b"/registry/pods/default/a",
                Some(b"/registry/pods/default/a"),
            ),
            "range.interval",
        ),
        (
            "sentinel end below start",
            interval(b"/registry/", Some(&[0])),
            "range.interval",
        ),
    ];

    for (name, range, field) in invalid {
        let error = RangeCommand::try_from(range_request(range)).unwrap_err();
        assert_eq!(invalid_argument(error).0, field, "{name}");
    }

    let mut negative_limit = range_request(point(b"/registry/pods/default/a"));
    negative_limit.limit = -1;
    assert_eq!(
        invalid_argument(RangeCommand::try_from(negative_limit).unwrap_err()).0,
        "limit"
    );
}

#[test]
fn test_range_unrepresentable() {
    let invalid = [
        (
            "cross resource",
            interval(b"/registry/pods/", Some(b"/registry/secrets0")),
        ),
        (
            "registry root",
            interval(b"/registry/", Some(b"/registry0")),
        ),
        (
            "special key range",
            interval(b"compact_rev_key", Some(b"compact_rev_kez")),
        ),
    ];

    for (name, range) in invalid {
        let error = RangeCommand::try_from(range_request(range)).unwrap_err();
        assert!(!error.message.is_empty(), "{name}");
        assert!(
            matches!(
                error.kind,
                Some(native::error::Kind::UnrepresentableRange(_))
            ),
            "{name}"
        );
    }
}

#[test]
fn test_range_negative_revision_not_rejected() {
    let mut request = range_request(point(b"/registry/pods/default/a"));
    request.revision = -1;
    let command = RangeCommand::try_from(request).unwrap();
    assert_eq!(command.option().at_revision, -1);
}

#[test]
fn test_cas_supported_shapes() {
    let cases = [
        (
            "create",
            cas_request(
                b"k",
                Some(ConditionKind::ModRevision(0)),
                Some(MutationKind::PutValue(Bytes::from_static(b"value"))),
                native::CasFailure::Nothing,
            ),
            TxnOption::IfModRevision(0),
            TxnFailure::Nothing,
            TxnSuccess::Put(PutCommand {
                value: Bytes::from_static(b"value"),
                lease_id: 0,
            }),
        ),
        (
            "upsert",
            cas_request(
                b"k",
                Some(ConditionKind::ModRevision(0)),
                Some(MutationKind::PutValue(Bytes::from_static(b"next"))),
                native::CasFailure::ReadCurrent,
            ),
            TxnOption::IfModRevision(0),
            TxnFailure::ReadCurrent,
            TxnSuccess::Put(PutCommand {
                value: Bytes::from_static(b"next"),
                lease_id: 0,
            }),
        ),
        (
            "update",
            valid_update(),
            TxnOption::IfModRevision(9),
            TxnFailure::ReadCurrent,
            TxnSuccess::Put(PutCommand {
                value: Bytes::from_static(b"next"),
                lease_id: 0,
            }),
        ),
        (
            "version",
            cas_request(
                b"k",
                Some(ConditionKind::Version(3)),
                Some(MutationKind::PutValue(Bytes::from_static(b"next"))),
                native::CasFailure::ReadCurrent,
            ),
            TxnOption::IfVersion(3),
            TxnFailure::ReadCurrent,
            TxnSuccess::Put(PutCommand {
                value: Bytes::from_static(b"next"),
                lease_id: 0,
            }),
        ),
        (
            "delete",
            cas_request(
                b"k",
                Some(ConditionKind::ModRevision(9)),
                Some(MutationKind::Delete(native::DeleteMutation {})),
                native::CasFailure::ReadCurrent,
            ),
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
fn test_cas_wire_rejections() {
    // 缺失 condition/mutation oneof、变体为空与未知 failure。
    assert_invalid_cas(|request| request.condition = None);
    assert_invalid_cas(|request| {
        request.condition = Some(native::CasCondition { kind: None });
    });
    assert_invalid_cas(|request| request.mutation = None);
    assert_invalid_cas(|request| {
        request.mutation = Some(native::CasMutation { kind: None });
    });
    assert_invalid_cas(|request| {
        request.failure = native::CasFailure::Unspecified as i32;
    });
    assert_invalid_cas(|request| request.failure = 7);

    // 拒绝字段可定位，且都经过 typed InvalidRequest。
    let mut request = valid_update();
    request.condition = None;
    assert_eq!(
        invalid_argument(TxnCommand::try_from(request).unwrap_err()).0,
        "condition"
    );

    let mut request = valid_update();
    request.mutation = None;
    assert_eq!(
        invalid_argument(TxnCommand::try_from(request).unwrap_err()).0,
        "mutation"
    );

    let mut request = valid_update();
    request.failure = 7;
    assert_eq!(
        invalid_argument(TxnCommand::try_from(request).unwrap_err()).0,
        "failure"
    );
}

#[test]
fn test_cas_negative_compare_not_rejected() {
    let request = cas_request(
        b"k",
        Some(ConditionKind::ModRevision(-1)),
        Some(MutationKind::PutValue(Bytes::from_static(b"x"))),
        native::CasFailure::ReadCurrent,
    );
    let command = TxnCommand::try_from(request).unwrap();
    assert_eq!(command.option, TxnOption::IfModRevision(-1));

    let request = cas_request(
        b"k",
        Some(ConditionKind::Version(-1)),
        Some(MutationKind::PutValue(Bytes::from_static(b"x"))),
        native::CasFailure::ReadCurrent,
    );
    let command = TxnCommand::try_from(request).unwrap();
    assert_eq!(command.option, TxnOption::IfVersion(-1));
}
#[test]
fn test_command_meta_validation() {
    let valid_context = native::RegionContext {
        region_id: 9,
        epoch: Some(native::RegionEpoch {
            version: 2,
            conf_ver: 3,
        }),
    };

    assert_eq!(
        invalid_argument(command_meta(None, Some(valid_context), 1).unwrap_err()).0,
        "header"
    );
    assert_eq!(
        invalid_argument(
            command_meta(Some(native::RequestHeader { cluster_id: 1 }), None, 1).unwrap_err()
        )
        .0,
        "context"
    );
    assert_eq!(
        invalid_argument(
            command_meta(
                Some(native::RequestHeader { cluster_id: 1 }),
                Some(native::RegionContext {
                    region_id: 9,
                    epoch: None,
                }),
                1,
            )
            .unwrap_err()
        )
        .0,
        "context.epoch"
    );

    let mismatch = command_meta(
        Some(native::RequestHeader { cluster_id: 2 }),
        Some(valid_context),
        1,
    )
    .unwrap_err();
    let Some(native::error::Kind::InvalidRequest(invalid)) = mismatch.kind else {
        panic!("cluster mismatch must be InvalidRequest");
    };
    assert!(matches!(
        invalid.cause,
        Some(native::invalid_request::Cause::ClusterIdMismatch(
            native::ClusterIdMismatch {
                expected_cluster_id: 1,
                actual_cluster_id: 2
            }
        ))
    ));

    assert_eq!(
        command_meta(
            Some(native::RequestHeader { cluster_id: 1 }),
            Some(valid_context),
            1,
        )
        .unwrap(),
        RegionContext {
            region_id: 9,
            epoch: RegionEpoch {
                version: 2,
                conf_ver: 3,
            },
        }
    );
}

#[test]
fn test_kv_codec_roundtrip() {
    let key = Bytes::from_static(b"/registry/pods/default/pod-a");
    let value = Bytes::from_static(b"v1");
    let range = range_response(
        7,
        8,
        9,
        RangeOutcome {
            revision: 5,
            raft_term: 3,
            result: RangeResult {
                kvs: vec![KeyValue {
                    key: key.clone(),
                    value: Some(value.clone()),
                    create_revision: 2,
                    mod_revision: 5,
                    version: 2,
                }],
                count: 2,
                more: true,
            },
        },
    );
    assert_eq!(range.header.as_ref().unwrap().cluster_id, 7);
    assert!(range.header.as_ref().unwrap().error.is_none());
    assert_eq!(
        range.execution,
        Some(native::ResultMeta {
            store_id: 8,
            region_id: 9,
            revision: 5,
            raft_term: 3,
        })
    );
    let result = range.result.unwrap();
    assert_eq!(result.count, 2);
    assert!(result.more);
    assert_eq!(result.kvs.len(), 1);
    assert_eq!(result.kvs[0].key, key);
    assert_eq!(result.kvs[0].value, value);
    assert_eq!(result.kvs[0].create_revision, 2);
    assert_eq!(result.kvs[0].mod_revision, 5);
    assert_eq!(result.kvs[0].version, 2);

    let absent = range_response(
        7,
        8,
        9,
        RangeOutcome {
            revision: 5,
            raft_term: 3,
            result: RangeResult::default(),
        },
    );
    let result = absent.result.unwrap();
    assert!(result.kvs.is_empty());
    assert_eq!(result.count, 0);
    assert!(!result.more);

    let applied_put = cas_response(
        7,
        8,
        9,
        TxnOutcome {
            revision: 5,
            raft_term: 3,
            result: TxnResult::AppliedPut(Some(KeyValue {
                key: key.clone(),
                value: Some(value.clone()),
                create_revision: 2,
                mod_revision: 5,
                version: 2,
            })),
        },
    );
    assert_eq!(applied_put.header.as_ref().unwrap().cluster_id, 7);
    assert_eq!(
        applied_put.execution,
        Some(native::ResultMeta {
            store_id: 8,
            region_id: 9,
            revision: 5,
            raft_term: 3,
        })
    );
    let Some(native::cas_result::Kind::AppliedPut(put)) = applied_put.result.unwrap().kind else {
        panic!("applied put must keep its result branch");
    };
    let current = put.current.unwrap();
    assert_eq!(current.key, key);
    assert_eq!(current.value, value);

    let applied_delete = cas_response(
        7,
        8,
        9,
        TxnOutcome {
            revision: 6,
            raft_term: 3,
            result: TxnResult::AppliedDelete(None),
        },
    );
    assert!(matches!(
        applied_delete.result.unwrap().kind,
        Some(native::cas_result::Kind::AppliedDelete(
            native::AppliedDelete { previous: None }
        ))
    ));
    let applied_delete_previous = cas_response(
        7,
        8,
        9,
        TxnOutcome {
            revision: 6,
            raft_term: 3,
            result: TxnResult::AppliedDelete(Some(KeyValue {
                key: key.clone(),
                value: Some(value.clone()),
                create_revision: 2,
                mod_revision: 5,
                version: 2,
            })),
        },
    );
    let Some(native::cas_result::Kind::AppliedDelete(applied)) =
        applied_delete_previous.result.unwrap().kind
    else {
        panic!("applied delete must keep its result branch");
    };
    let previous = applied.previous.unwrap();
    assert_eq!(previous.key, key);
    assert_eq!(previous.value, value);

    let failed_nothing = cas_response(
        7,
        8,
        9,
        TxnOutcome {
            revision: 7,
            raft_term: 3,
            result: TxnResult::FailedNothing,
        },
    );
    assert!(matches!(
        failed_nothing.result.unwrap().kind,
        Some(native::cas_result::Kind::FailedNothing(_))
    ));

    let failed_read_current = cas_response(
        7,
        8,
        9,
        TxnOutcome {
            revision: 8,
            raft_term: 3,
            result: TxnResult::FailedReadCurrent(None),
        },
    );
    assert!(matches!(
        failed_read_current.result.unwrap().kind,
        Some(native::cas_result::Kind::FailedReadCurrent(
            native::FailedReadCurrent { current: None }
        ))
    ));
    let failed_read_current_record = cas_response(
        7,
        8,
        9,
        TxnOutcome {
            revision: 8,
            raft_term: 3,
            result: TxnResult::FailedReadCurrent(Some(KeyValue {
                key: Bytes::from_static(b"/registry/pods/default/pod-a"),
                value: Some(Bytes::from_static(b"v1")),
                create_revision: 2,
                mod_revision: 5,
                version: 2,
            })),
        },
    );
    let Some(native::cas_result::Kind::FailedReadCurrent(failed)) =
        failed_read_current_record.result.unwrap().kind
    else {
        panic!("failed read-current must keep its result branch");
    };
    assert_eq!(failed.current.unwrap().value, b"v1".as_slice());

    let error = native::Error {
        message: "invalid".to_owned(),
        kind: Some(native::error::Kind::UnrepresentableRange(
            native::UnrepresentableRange {},
        )),
    };
    let range_failure = range_error(7, error.clone());
    assert_eq!(range_failure.header.unwrap().cluster_id, 7);
    assert!(range_failure.execution.is_none());
    assert!(range_failure.result.is_none());

    let cas_failure = cas_error(7, error);
    assert_eq!(cas_failure.header.unwrap().cluster_id, 7);
    assert!(cas_failure.execution.is_none());
    assert!(cas_failure.result.is_none());
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
enum LegacyKeyRange {
    Point(Bytes),
    Interval { start: Bytes, end: Option<Bytes> },
}

#[test]
fn test_key_range_bincode_compatibility() {
    let cases = [
        (
            KeyRange::PointKey(Bytes::from_static(b"/registry/pods/default/a")),
            LegacyKeyRange::Point(Bytes::from_static(b"/registry/pods/default/a")),
        ),
        (
            KeyRange::Interval(KeyInterval {
                start_key: Bytes::from_static(b"/registry/pods/"),
                end_key: Some(Bytes::from_static(b"/registry/pods0")),
            }),
            LegacyKeyRange::Interval {
                start: Bytes::from_static(b"/registry/pods/"),
                end: Some(Bytes::from_static(b"/registry/pods0")),
            },
        ),
        (
            KeyRange::Interval(KeyInterval {
                start_key: Bytes::new(),
                end_key: None,
            }),
            LegacyKeyRange::Interval {
                start: Bytes::new(),
                end: None,
            },
        ),
    ];
    for (current, legacy) in cases {
        let current_bytes =
            bincode::serde::encode_to_vec(&current, bincode::config::standard()).unwrap();
        let legacy_bytes =
            bincode::serde::encode_to_vec(&legacy, bincode::config::standard()).unwrap();
        assert_eq!(current_bytes, legacy_bytes);
        let (decoded_current, consumed): (KeyRange, usize) =
            bincode::serde::decode_from_slice(&legacy_bytes, bincode::config::standard()).unwrap();
        assert_eq!(consumed, legacy_bytes.len());
        assert_eq!(decoded_current, current);
        let (decoded_legacy, consumed): (LegacyKeyRange, usize) =
            bincode::serde::decode_from_slice(&current_bytes, bincode::config::standard()).unwrap();
        assert_eq!(consumed, current_bytes.len());
        assert_eq!(decoded_legacy, legacy);
    }
}
