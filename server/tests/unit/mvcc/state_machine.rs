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
fn point(machine: &MvccStateMachine<PrefixBackend>, key: &'static [u8]) -> Option<KeyValue> {
    let command = RangeCommand::new(
        Bytes::from_static(key),
        Bytes::new(),
        RangeOption::default(),
    )
    .unwrap();
    machine.view().range(&command).result.kvs.into_iter().next()
}

#[test]
fn test_state_machine_create() {
    let mut machine = MvccStateMachine::<PrefixBackend>::new();
    let key = b"/registry/pods/default/pod-a";

    let outcome = machine.apply_txn(create_txn(key, b"v1"));
    let revision = outcome.revision;

    assert!(revision > 0);
    assert!(matches!(outcome.result, TxnResult::AppliedPut(Some(_))));
    assert_eq!(machine.view().revision(), revision);
    let stored = point(&machine, key).unwrap();
    assert_eq!(stored.value.as_deref(), Some(b"v1".as_slice()));
    assert_eq!(stored.create_revision, revision);
    assert_eq!(stored.mod_revision, revision);
    assert_eq!(stored.version, 1);
}

#[test]
fn test_state_machine_compare_failed() {
    let mut machine = MvccStateMachine::<PrefixBackend>::new();
    let key = b"/registry/pods/default/pod-a";
    let created = machine.apply_txn(create_txn(key, b"v1"));
    assert!(matches!(created.result, TxnResult::AppliedPut(Some(_))));

    let failed = machine.apply_txn(update_txn(key, b"v2", created.revision.saturating_add(10)));

    assert_eq!(failed.revision, created.revision);
    let TxnResult::FailedReadCurrent(Some(current)) = failed.result else {
        panic!("stale compare must fail with the current value");
    };
    assert_eq!(current.value.as_deref(), Some(b"v1".as_slice()));
    assert_eq!(current.mod_revision, created.revision);
    // compare 失败不推进 revision。
    assert_eq!(machine.view().revision(), created.revision);
}

#[test]
fn test_state_machine_delete() {
    let mut machine = MvccStateMachine::<PrefixBackend>::new();
    let key = b"/registry/pods/default/pod-a";
    let created = machine.apply_txn(create_txn(key, b"v1"));
    assert!(matches!(created.result, TxnResult::AppliedPut(Some(_))));

    let outcome = machine.apply_txn(delete_txn(key, created.revision));

    assert!(outcome.revision > created.revision);
    let TxnResult::AppliedDelete(Some(deleted)) = outcome.result else {
        panic!("applied delete must return the removed record");
    };
    assert_eq!(deleted.value.as_deref(), Some(b"v1".as_slice()));
    assert_eq!(deleted.mod_revision, created.revision);
    assert_eq!(point(&machine, key), None);
    // 历史读仍可见删除前的值。
    let command = RangeCommand::new(
        Bytes::from_static(key),
        Bytes::new(),
        RangeOption {
            at_revision: created.revision,
            ..RangeOption::default()
        },
    )
    .unwrap();
    let historical = machine
        .view()
        .range(&command)
        .result
        .kvs
        .into_iter()
        .next()
        .unwrap();
    assert_eq!(historical.value.as_deref(), Some(b"v1".as_slice()));
}

#[test]
fn test_state_machine_empty_delete() {
    let mut machine = MvccStateMachine::<PrefixBackend>::new();
    let key = b"/registry/pods/default/missing";

    let outcome = machine.apply_txn(delete_txn(key, 0));

    assert_eq!(outcome.revision, 0);
    assert_eq!(outcome.result, TxnResult::AppliedDelete(None));
    assert_eq!(machine.view().revision(), 0);
}
