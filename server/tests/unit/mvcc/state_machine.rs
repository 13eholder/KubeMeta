use bytes::Bytes;

use super::*;
use crate::command::{
    DeleteCommand, KeyValue, PutCommand, RangeCommand, RangeOption, TxnOption, TxnResult,
};
use crate::mvcc::backend::PrefixBackend;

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
fn point(
    machine: &MvccStateMachine<PrefixBackend>,
    key: &'static [u8],
    read_revision: i64,
) -> Option<KeyValue> {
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
    let mut machine = MvccStateMachine::<PrefixBackend>::new();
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
    let mut machine = MvccStateMachine::<PrefixBackend>::new();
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
    let mut machine = MvccStateMachine::<PrefixBackend>::new();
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
    let mut machine = MvccStateMachine::<PrefixBackend>::new();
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
    let mut machine = MvccStateMachine::<PrefixBackend>::new();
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
    assert_eq!(
        at_hundred.kvs[0].value.as_deref(),
        Some(b"v2".as_slice())
    );
    assert_eq!(at_hundred.kvs[0].mod_revision, 100);
    assert!(view.range(&command, -1).kvs.is_empty());
}
