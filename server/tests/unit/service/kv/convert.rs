use bytes::Bytes;
use kubemeta_proto::kubemeta::cas_condition::Kind as ConditionKind;
use kubemeta_proto::kubemeta::cas_mutation::Kind as MutationKind;
use kubemeta_proto::kubemeta::key_range::Kind as KeyKind;

use super::*;
use crate::command::{DeleteCommand, KeyRange, TxnFailure, TxnOption, TxnSuccess};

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
        panic!("unsupported cas shape must be InvalidRequest");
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

    // Point 是单点读取，不是空上界的区间。
    let point = RangeCommand::try_from(range_request(point(b"/registry/pods/default/a"))).unwrap();
    assert_eq!(
        point.range().full(),
        &KeyRange::Point(Bytes::from_static(b"/registry/pods/default/a"))
    );
}

#[test]
fn test_range_unsupported() {
    let invalid = [
        ("missing kind", native::KeyRange { kind: None }, "range"),
        ("empty point key", point(b""), "key"),
        (
            "empty interval key",
            interval(b"", Some(b"/registry/pods/x")),
            "key",
        ),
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
            "cross resource",
            interval(b"/registry/pods/", Some(b"/registry/secrets0")),
            "range",
        ),
        (
            "registry root",
            interval(b"/registry/", Some(b"/registry0")),
            "range",
        ),
        (
            "special key range",
            interval(b"compact_rev_key", Some(b"compact_rev_kez")),
            "range",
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

    // 负数 limit/revision 拒绝，不静默变成不限/最新。
    let mut negative_limit = range_request(point(b"/registry/pods/default/a"));
    negative_limit.limit = -1;
    assert_eq!(
        invalid_argument(RangeCommand::try_from(negative_limit).unwrap_err()).0,
        "limit"
    );

    let mut negative_revision = range_request(point(b"/registry/pods/default/a"));
    negative_revision.revision = -1;
    assert_eq!(
        invalid_argument(RangeCommand::try_from(negative_revision).unwrap_err()).0,
        "range"
    );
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
fn test_cas_unsupported_shapes() {
    // ModRevision>0 只支持 Put/ReadCurrent 与 Delete/ReadCurrent。
    assert_invalid_cas(|request| {
        request.failure = native::CasFailure::Nothing as i32;
    });
    assert_invalid_cas(|request| {
        request.mutation = Some(native::CasMutation {
            kind: Some(MutationKind::Delete(native::DeleteMutation {})),
        });
        request.failure = native::CasFailure::Nothing as i32;
    });
    // Delete 需要 ModRevision>0。
    assert_invalid_cas(|request| {
        request.condition = Some(native::CasCondition {
            kind: Some(ConditionKind::ModRevision(0)),
        });
        request.mutation = Some(native::CasMutation {
            kind: Some(MutationKind::Delete(native::DeleteMutation {})),
        });
    });
    // Version 只支持 Put。
    assert_invalid_cas(|request| {
        request.condition = Some(native::CasCondition {
            kind: Some(ConditionKind::Version(3)),
        });
        request.mutation = Some(native::CasMutation {
            kind: Some(MutationKind::Delete(native::DeleteMutation {})),
        });
    });
    // 期望值必须非负且类型匹配。
    assert_invalid_cas(|request| {
        request.condition = Some(native::CasCondition {
            kind: Some(ConditionKind::ModRevision(-1)),
        });
    });
    assert_invalid_cas(|request| {
        request.condition = Some(native::CasCondition {
            kind: Some(ConditionKind::Version(-1)),
        });
    });
    // 缺失 condition/mutation oneof、空 key、未知 failure。
    assert_invalid_cas(|request| request.condition = None);
    assert_invalid_cas(|request| {
        request.condition = Some(native::CasCondition { kind: None });
    });
    assert_invalid_cas(|request| request.mutation = None);
    assert_invalid_cas(|request| {
        request.mutation = Some(native::CasMutation { kind: None });
    });
    assert_invalid_cas(|request| request.key.clear());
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
}
