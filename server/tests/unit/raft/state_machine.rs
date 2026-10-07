use bytes::Bytes;
use openraft::Membership;

use super::*;
use crate::command::{PutCommand, RangeOption, TxnCommand, TxnFailure, TxnOption, TxnSuccess};

fn txn(key: &'static [u8], value: &'static [u8], mod_revision: i64) -> RaftCommand {
    RaftCommand::Txn(TxnCommand {
        key: Bytes::from_static(key),
        option: TxnOption::IfModRevision(mod_revision),
        success: TxnSuccess::Put(PutCommand {
            value: Bytes::from_static(value),
            lease_id: 0,
        }),
        failure: TxnFailure::ReadCurrent,
    })
}

fn entry(index: u64, payload: EntryPayload<TypeConfig>) -> Entry {
    Entry {
        log_id: LogId::new(openraft::CommittedLeaderId::new(1, 1), index),
        payload,
    }
}

fn point(view: &AppliedView, key: &'static [u8]) -> Option<crate::command::KeyValue> {
    let command = RangeCommand::new(
        Bytes::from_static(key),
        Bytes::new(),
        RangeOption::default(),
    )
    .unwrap();
    view.range(&command).result.kvs.into_iter().next()
}

#[tokio::test]
async fn test_apply_batch() {
    let mut machine = StateMachine::new();
    let reader = machine.reader();
    let key = b"/registry/pods/default/pod-a";

    let results = machine
        .apply(vec![
            entry(1, EntryPayload::Blank),
            entry(2, EntryPayload::Normal(txn(key, b"v1", 0))),
        ])
        .await
        .unwrap();

    assert_eq!(results.len(), 2);
    assert!(matches!(results[0], RaftOutcome::None));
    let RaftOutcome::Txn(outcome) = &results[1] else {
        panic!("txn entry must produce a txn outcome");
    };
    assert!(outcome.revision > 0);
    assert_eq!(outcome.raft_term, 1);
    // 批次末一次发布：视图已含数据、applied 与 membership 同源。
    let view = reader.load();
    assert_eq!(view.revision(), outcome.revision);
    assert_eq!(view.last_applied().map(|log| log.index), Some(2));
    assert_eq!(
        point(&view, key).unwrap().value.as_deref(),
        Some(b"v1".as_slice())
    );
}

#[tokio::test]
async fn test_apply_failed() {
    let mut machine = StateMachine::new();
    let reader = machine.reader();
    let key = b"/registry/pods/default/pod-a";

    machine
        .apply(vec![entry(1, EntryPayload::Normal(txn(key, b"v1", 0)))])
        .await
        .unwrap();
    let created = reader.load();
    let created_revision = created.revision();

    // compare 失败：revision 不变，applied 照常推进并重新发布。
    machine
        .apply(vec![entry(2, EntryPayload::Normal(txn(key, b"v2", 99)))])
        .await
        .unwrap();
    let view = reader.load();

    assert_eq!(view.revision(), created_revision);
    assert_eq!(view.last_applied().map(|log| log.index), Some(2));
    // 旧视图继续有效，新视图同源前进。
    assert_eq!(created.last_applied().map(|log| log.index), Some(1));
}

#[tokio::test]
async fn test_apply_membership() {
    let mut machine = StateMachine::new();
    let reader = machine.reader();
    let membership = Membership::new(vec![std::collections::BTreeSet::from([1])], ());

    let results = machine
        .apply(vec![entry(1, EntryPayload::Membership(membership.clone()))])
        .await
        .unwrap();

    assert_eq!(results.len(), 1);
    assert!(matches!(results[0], RaftOutcome::None));
    let view = reader.load();
    assert_eq!(view.membership().membership(), &membership);
    assert_eq!(view.last_applied().map(|log| log.index), Some(1));
    assert_eq!(view.revision(), 0);
}
