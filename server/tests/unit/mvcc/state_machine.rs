use bytes::Bytes;

use super::*;
use crate::command::{
    DeleteCommand, KeyValue, PutCommand, RangeCommand, RangeOption, TxnOption, TxnResult,
};

fn create_txn(key: &'static [u8], value: &'static [u8]) -> TxnCommand {
    TxnCommand {
        key: Bytes::from_static(key),
        option: TxnOption::IfModRevision(0),
        success: TxnSuccess::Put(PutCommand {
            value: Bytes::from_static(value),
            lease_id: 0,
        }),
        failure: TxnFailure::Nothing,
    }
}

fn update_txn(key: &'static [u8], value: &'static [u8], mod_revision: i64) -> TxnCommand {
    TxnCommand {
        key: Bytes::from_static(key),
        option: TxnOption::IfModRevision(mod_revision),
        success: TxnSuccess::Put(PutCommand {
            value: Bytes::from_static(value),
            lease_id: 0,
        }),
        failure: TxnFailure::ReadCurrent,
    }
}

fn delete_txn(key: &'static [u8], mod_revision: i64) -> TxnCommand {
    TxnCommand {
        key: Bytes::from_static(key),
        option: TxnOption::IfModRevision(mod_revision),
        success: TxnSuccess::Delete(DeleteCommand),
        failure: TxnFailure::ReadCurrent,
    }
}

/// 纯执行器读取出口：经 MvccView 点读（不接触 State 字段）。
fn point(machine: &MvccStateMachine, key: &'static [u8], read_revision: i64) -> Option<KeyValue> {
    let command = RangeCommand::new(
        Bytes::from_static(key),
        Bytes::new(),
        RangeOption::default(),
    )
    .unwrap();
    machine
        .view()
        .range(&command, read_revision)
        .kvs
        .into_iter()
        .next()
}

#[test]
fn test_state_machine_create() {
    let mut machine = MvccStateMachine::new();
    let key = b"/registry/pods/default/pod-a";

    let outcome = machine.apply_txn(create_txn(key, b"v1"), 10);

    assert!(matches!(outcome, TxnResult::AppliedPut(Some(_))));
    let stored = point(&machine, key, 10).unwrap();
    assert_eq!(stored.value.as_deref(), Some(b"v1".as_slice()));
    assert_eq!(stored.create_revision, 10);
    assert_eq!(stored.mod_revision, 10);
    assert_eq!(stored.version, 1);
}

#[test]
fn test_state_machine_compare_failed() {
    let mut machine = MvccStateMachine::new();
    let key = b"/registry/pods/default/pod-a";
    assert!(matches!(
        machine.apply_txn(create_txn(key, b"v1"), 10),
        TxnResult::AppliedPut(Some(_))
    ));

    let failed = machine.apply_txn(update_txn(key, b"v2", 40), 40);

    let TxnResult::FailedReadCurrent(Some(current)) = failed else {
        panic!("stale compare must fail with the current value");
    };
    assert_eq!(current.value.as_deref(), Some(b"v1".as_slice()));
    assert_eq!(current.mod_revision, 10);
    let stored = point(&machine, key, 40).unwrap();
    assert_eq!(stored, current);
}

#[test]
fn test_state_machine_delete() {
    let mut machine = MvccStateMachine::new();
    let key = b"/registry/pods/default/pod-a";
    assert!(matches!(
        machine.apply_txn(create_txn(key, b"v1"), 10),
        TxnResult::AppliedPut(Some(_))
    ));

    let outcome = machine.apply_txn(delete_txn(key, 10), 100);

    let TxnResult::AppliedDelete(Some(deleted)) = outcome else {
        panic!("applied delete must return the removed record");
    };
    assert_eq!(deleted.value.as_deref(), Some(b"v1".as_slice()));
    assert_eq!(deleted.mod_revision, 10);
    assert_eq!(point(&machine, key, 100), None);
    let historical = point(&machine, key, 50).unwrap();
    assert_eq!(historical.value.as_deref(), Some(b"v1".as_slice()));
    assert_eq!(historical.mod_revision, 10);
}

#[test]
fn test_state_machine_empty_delete() {
    let mut machine = MvccStateMachine::new();
    let key = b"/registry/pods/default/missing";

    let outcome = machine.apply_txn(delete_txn(key, 0), 77);

    assert_eq!(outcome, TxnResult::AppliedDelete(None));
    assert_eq!(point(&machine, key, 77), None);
    let created = machine.apply_txn(create_txn(key, b"v1"), 150);
    let TxnResult::AppliedPut(Some(created)) = created else {
        panic!("subsequent put must create a version");
    };
    assert_eq!(created.create_revision, 150);
    assert_eq!(created.mod_revision, 150);
}

#[test]
fn test_view_uses_explicit_read_revision() {
    let mut machine = MvccStateMachine::new();
    let key = b"/registry/pods/default/pod-a";
    assert!(matches!(
        machine.apply_txn(create_txn(key, b"v1"), 10),
        TxnResult::AppliedPut(Some(_))
    ));
    assert!(matches!(
        machine.apply_txn(update_txn(key, b"v2", 10), 100),
        TxnResult::AppliedPut(Some(_))
    ));

    let command = RangeCommand::new(
        Bytes::from_static(key),
        Bytes::new(),
        RangeOption::default(),
    )
    .unwrap();
    let view = machine.view();

    let at_ten = view.range(&command, 10);
    assert_eq!(at_ten.kvs[0].value.as_deref(), Some(b"v1".as_slice()));
    assert_eq!(at_ten.kvs[0].mod_revision, 10);
    let in_gap = view.range(&command, 50);
    assert_eq!(in_gap.kvs[0].value.as_deref(), Some(b"v1".as_slice()));
    assert_eq!(in_gap.kvs[0].mod_revision, 10);
    let at_hundred = view.range(&command, 100);
    assert_eq!(at_hundred.kvs[0].value.as_deref(), Some(b"v2".as_slice()));
    assert_eq!(at_hundred.kvs[0].mod_revision, 100);
    assert!(view.range(&command, -1).kvs.is_empty());
}

#[test]
fn test_view_snapshot_restore_roundtrip() {
    let mut machine = MvccStateMachine::new();
    let pod = b"/registry/pods/default/pod-a";
    let secret = b"/registry/secrets/default/s";
    assert!(matches!(
        machine.apply_txn(create_txn(pod, b"v1"), 10),
        TxnResult::AppliedPut(Some(_))
    ));
    assert!(matches!(
        machine.apply_txn(create_txn(secret, b"s1"), 20),
        TxnResult::AppliedPut(Some(_))
    ));
    assert!(matches!(
        machine.apply_txn(update_txn(pod, b"v2", 10), 30),
        TxnResult::AppliedPut(Some(_))
    ));
    assert!(matches!(
        machine.apply_txn(delete_txn(pod, 30), 40),
        TxnResult::AppliedDelete(Some(_))
    ));
    assert!(matches!(
        machine.apply_txn(create_txn(pod, b"rebuilt"), 50),
        TxnResult::AppliedPut(Some(_))
    ));

    let view: crate::mvcc::MvccView = machine.view();
    assert!(matches!(
        machine.apply_txn(create_txn(b"/registry/pods/default/late", b"late"), 60),
        TxnResult::AppliedPut(Some(_))
    ));
    let records = view.records().cloned().collect::<Vec<_>>();
    assert_eq!(
        records.iter().map(|kv| kv.mod_revision).collect::<Vec<_>>(),
        vec![10, 20, 30, 40, 50]
    );
    assert_eq!(records[3].value, None);
    assert_eq!(records[3].create_revision, 10);
    assert_eq!(records[3].version, 3);
    assert_eq!(records[4].create_revision, 50);
    assert_eq!(records[4].version, 1);
    assert!(
        records
            .iter()
            .all(|kv| kv.key.as_ref() != b"/registry/pods/default/late")
    );

    let mut restored = MvccStateMachine::restore(MvccSnapshot { records }).unwrap();
    for machine in [&machine, &restored] {
        assert_kv_read(point(machine, pod, 50), pod, b"rebuilt", 50, 50, 1);
        assert_kv_read(point(machine, pod, 60), pod, b"rebuilt", 50, 50, 1);
        assert_eq!(point(machine, pod, 45), None);
        assert_kv_read(point(machine, pod, 30), pod, b"v2", 10, 30, 2);
        assert_kv_read(point(machine, pod, 20), pod, b"v1", 10, 10, 1);
        assert_kv_read(point(machine, secret, 20), secret, b"s1", 20, 20, 1);
    }

    let TxnResult::FailedReadCurrent(Some(current)) =
        restored.apply_txn(update_txn(pod, b"rejected", 30), 70)
    else {
        panic!("stale compare against restored state must fail");
    };
    assert_eq!(current.mod_revision, 50);
    assert!(matches!(
        restored.apply_txn(update_txn(pod, b"v3", 50), 70),
        TxnResult::AppliedPut(Some(_))
    ));
    assert_kv_read(point(&restored, pod, 75), pod, b"v3", 50, 70, 2);
    let TxnResult::AppliedDelete(Some(prev)) = restored.apply_txn(delete_txn(pod, 70), 80) else {
        panic!("delete against restored state must remove the record");
    };
    assert_eq!(prev.mod_revision, 70);
    assert_eq!(point(&restored, pod, 80), None);
}

fn assert_kv_read(
    value: Option<KeyValue>,
    key: &[u8],
    expected_value: &[u8],
    create_revision: i64,
    mod_revision: i64,
    version: i64,
) {
    assert_eq!(
        value,
        Some(KeyValue {
            key: Bytes::copy_from_slice(key),
            value: Some(Bytes::copy_from_slice(expected_value)),
            create_revision,
            mod_revision,
            version,
        })
    );
}

#[test]
fn test_restore_rejects_invalid_history() {
    let record = |mod_revision, create_revision, version, value: Option<&'static [u8]>| KeyValue {
        key: Bytes::from_static(b"/registry/pods/default/pod-a"),
        value: value.map(Bytes::from_static),
        create_revision,
        mod_revision,
        version,
    };
    for records in [
        vec![record(0, 0, 1, Some(b"v"))],
        vec![record(-1, -1, 1, Some(b"v"))],
        vec![record(10, 9, 1, Some(b"v"))],
        vec![record(10, 10, 0, Some(b"v"))],
        vec![record(10, 10, 2, Some(b"v"))],
        vec![record(10, 10, 1, None)],
        vec![record(10, 10, 1, Some(b"v")), record(10, 10, 2, Some(b"v"))],
        vec![record(10, 10, 1, Some(b"v")), record(9, 10, 2, Some(b"v"))],
        vec![record(10, 10, 1, Some(b"v")), record(20, 10, 3, Some(b"v"))],
        vec![record(10, 10, 1, Some(b"v")), record(20, 20, 2, None)],
        vec![
            record(10, 10, 1, Some(b"v")),
            record(20, 10, 2, None),
            record(30, 10, 3, None),
        ],
        vec![
            record(10, 10, 1, Some(b"v")),
            record(20, 10, 2, None),
            record(30, 10, 1, Some(b"v")),
        ],
    ] {
        assert!(MvccStateMachine::restore(MvccSnapshot { records }).is_err());
    }
}
