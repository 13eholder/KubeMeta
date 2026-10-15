use bytes::Bytes;
use openraft::Membership;

use super::*;
use crate::command::{
    DeleteCommand, PutCommand, RangeOption, TxnCommand, TxnFailure, TxnOption, TxnSuccess,
};

fn txn(key: &'static [u8], value: &'static [u8], mod_revision: i64, revision: i64) -> RaftCommand {
    RaftCommand::Txn {
        revision,
        command: TxnCommand {
            key: Bytes::from_static(key),
            option: TxnOption::IfModRevision(mod_revision),
            success: TxnSuccess::Put(PutCommand {
                value: Bytes::from_static(value),
                lease_id: 0,
            }),
            failure: TxnFailure::ReadCurrent,
        },
    }
}

fn delete_txn(key: &'static [u8], mod_revision: i64, revision: i64) -> RaftCommand {
    RaftCommand::Txn {
        revision,
        command: TxnCommand {
            key: Bytes::from_static(key),
            option: TxnOption::IfModRevision(mod_revision),
            success: TxnSuccess::Delete(DeleteCommand),
            failure: TxnFailure::ReadCurrent,
        },
    }
}

fn entry(index: u64, payload: EntryPayload<TypeConfig>) -> Entry {
    Entry {
        log_id: LogId::new(openraft::CommittedLeaderId::new(1, 1), index),
        payload,
    }
}

fn point(
    view: &AppliedView,
    key: &'static [u8],
    read_revision: i64,
) -> Option<crate::command::KeyValue> {
    let command = RangeCommand::new(
        Bytes::from_static(key),
        Bytes::new(),
        RangeOption::default(),
    )
    .unwrap();
    view.range(&command, read_revision, read_revision)
        .result
        .kvs
        .into_iter()
        .next()
}

#[tokio::test]
async fn test_apply_blank_publishes_last_applied() {
    let mut machine = StateMachine::new();
    let reader = machine.reader();

    let results = machine
        .apply(vec![entry(1, EntryPayload::Blank)])
        .await
        .unwrap();

    assert_eq!(results.len(), 1);
    assert!(matches!(results[0], RaftOutcome::None));
    assert_eq!(
        reader.load().last_applied(),
        Some(LogId::new(openraft::CommittedLeaderId::new(1, 1), 1))
    );
}


#[tokio::test]
async fn test_apply_batch() {
    let mut machine = StateMachine::new();
    let reader = machine.reader();
    let key = b"/registry/pods/default/pod-a";

    let membership = Membership::new(vec![std::collections::BTreeSet::from([1])], ());
    let results = machine
        .apply(vec![
            entry(1, EntryPayload::Blank),
            entry(2, EntryPayload::Membership(membership.clone())),
            entry(3, EntryPayload::Normal(txn(key, b"v1", 0, 10))),
        ])
        .await
        .unwrap();

    assert_eq!(results.len(), 3);
    assert!(matches!(results[0], RaftOutcome::None));
    assert!(matches!(results[1], RaftOutcome::None));
    let RaftOutcome::Txn(outcome) = &results[2] else {
        panic!("txn entry must produce a txn outcome");
    };
    assert_eq!(outcome.revision, 10);
    assert_eq!(outcome.raft_term, 1);
    // 批次末一次发布：视图已含数据、applied 与 membership 同源。
    let view = reader.load();
    assert_eq!(view.watermark(), 10);
    assert_eq!(view.membership().membership(), &membership);
    assert_eq!(
        view.last_applied(),
        Some(LogId::new(openraft::CommittedLeaderId::new(1, 1), 3))
    );
    assert_eq!(
        point(&view, key, 10).unwrap().value.as_deref(),
        Some(b"v1".as_slice())
    );

}

#[tokio::test]
async fn test_apply_failed() {
    let mut machine = StateMachine::new();
    let reader = machine.reader();
    let key = b"/registry/pods/default/pod-a";

    machine
        .apply(vec![entry(1, EntryPayload::Normal(txn(key, b"v1", 0, 10)))])
        .await
        .unwrap();
    let created = reader.load();

    let failed = machine
        .apply(vec![entry(2, EntryPayload::Normal(txn(key, b"v2", 99, 99)))])
        .await
        .unwrap();
    let [RaftOutcome::Txn(failed)] = failed.as_slice() else {
        panic!("compare failure must produce a txn outcome");
    };
    assert_eq!(failed.revision, 99);
    let crate::command::TxnResult::FailedReadCurrent(Some(current)) = &failed.result else {
        panic!("stale compare must return the current value");
    };
    assert_eq!(current.value.as_deref(), Some(b"v1".as_slice()));
    assert_eq!(current.mod_revision, 10);

    let view = reader.load();
    assert_eq!(view.watermark(), 99);
    assert_eq!(
        view.last_applied(),
        Some(LogId::new(openraft::CommittedLeaderId::new(1, 1), 2))
    );
    assert_eq!(point(&view, key, 99).unwrap().mod_revision, 10);

    let rejected = machine
        .apply(vec![entry(3, EntryPayload::Normal(txn(key, b"rejected", 10, 50)))])
        .await
        .unwrap();
    assert!(matches!(
        &rejected[0],
        RaftOutcome::RevisionReject { watermark: 99 }
    ));
    let view = reader.load();
    assert_eq!(view.watermark(), 99);
    assert_eq!(
        view.last_applied(),
        Some(LogId::new(openraft::CommittedLeaderId::new(1, 1), 3))
    );
    assert_eq!(point(&view, key, 99).unwrap().mod_revision, 10);
    assert_eq!(created.watermark(), 10);
    assert_eq!(
        created.last_applied(),
        Some(LogId::new(openraft::CommittedLeaderId::new(1, 1), 1))
    );
}

#[tokio::test]
async fn test_empty_delete_advances_watermark_without_mvcc_version() {
    let mut machine = StateMachine::new();
    let reader = machine.reader();
    let key = b"/registry/pods/default/missing";

    let results = machine
        .apply(vec![entry(
            1,
            EntryPayload::Normal(delete_txn(key, 0, 70)),
        )])
        .await
        .unwrap();
    let [RaftOutcome::Txn(outcome)] = results.as_slice() else {
        panic!("empty delete must produce a txn outcome");
    };
    assert_eq!(outcome.revision, 70);
    assert_eq!(
        outcome.result,
        crate::command::TxnResult::AppliedDelete(None)
    );

    let view = reader.load();
    assert_eq!(view.watermark(), 70);
    assert_eq!(
        view.last_applied(),
        Some(LogId::new(openraft::CommittedLeaderId::new(1, 1), 1))
    );
    let command = RangeCommand::new(
        Bytes::from_static(key),
        Bytes::new(),
        RangeOption::default(),
    )
    .unwrap();
    let absent = view.range(&command, 70, 70);
    assert!(absent.result.kvs.is_empty());
    assert_eq!(absent.result.count, 0);

    let created = machine
        .apply(vec![entry(
            2,
            EntryPayload::Normal(txn(key, b"v1", 0, 80)),
        )])
        .await
        .unwrap();
    let [RaftOutcome::Txn(created)] = created.as_slice() else {
        panic!("put must produce a txn outcome");
    };
    assert_eq!(created.revision, 80);
    let crate::command::TxnResult::AppliedPut(Some(record)) = &created.result else {
        panic!("put must create a version");
    };
    assert_eq!(record.create_revision, 80);
    assert_eq!(record.mod_revision, 80);
    assert_eq!(reader.load().watermark(), 80);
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
    assert_eq!(view.watermark(), 0);
}

#[tokio::test]
async fn test_advance_publishes_monotonic_watermark_with_control_entries() {
    let mut machine = StateMachine::new();
    let reader = machine.reader();
    let membership = Membership::new(vec![std::collections::BTreeSet::from([1])], ());
    assert_eq!(reader.load().watermark(), 0);

    let results = machine
        .apply(vec![
            entry(1, EntryPayload::Blank),
            entry(
                2,
                EntryPayload::Membership(membership.clone()),
            ),
            entry(
                3,
                EntryPayload::Normal(RaftCommand::Advance { revision: 10 }),
            ),
            entry(
                4,
                EntryPayload::Normal(RaftCommand::Advance { revision: 5 }),
            ),
            entry(
                5,
                EntryPayload::Normal(RaftCommand::Advance { revision: 10 }),
            ),
            entry(
                6,
                EntryPayload::Normal(RaftCommand::Advance { revision: 20 }),
            ),
        ])
        .await
        .unwrap();

    assert_eq!(results.len(), 6);
    assert!(matches!(results[0], RaftOutcome::None));
    assert!(matches!(results[1], RaftOutcome::None));
    assert!(matches!(
        &results[2],
        RaftOutcome::Advance { watermark: 10 }
    ));
    assert!(matches!(
        &results[3],
        RaftOutcome::Advance { watermark: 10 }
    ));
    assert!(matches!(
        &results[4],
        RaftOutcome::Advance { watermark: 10 }
    ));
    assert!(matches!(
        &results[5],
        RaftOutcome::Advance { watermark: 20 }
    ));
    let view = reader.load();
    assert_eq!(view.watermark(), 20);
    assert_eq!(view.membership().membership(), &membership);
    assert_eq!(
        view.last_applied(),
        Some(LogId::new(openraft::CommittedLeaderId::new(1, 1), 6))
    );
}

#[tokio::test]
async fn test_range_uses_explicit_read_and_response_revisions() {
    let mut machine = StateMachine::new();
    let reader = machine.reader();
    let key = b"/registry/pods/default/pod-a";
    machine
        .apply(vec![entry(1, EntryPayload::Normal(txn(key, b"v1", 0, 10)))])
        .await
        .unwrap();
    machine
        .apply(vec![entry(2, EntryPayload::Normal(txn(key, b"v2", 10, 100)))])
        .await
        .unwrap();

    let view = reader.load();
    let command = RangeCommand::new(
        Bytes::from_static(key),
        Bytes::new(),
        RangeOption::default(),
    )
    .unwrap();
    let old = view.range(&command, 10, 100);
    assert_eq!(old.revision, 100);
    assert_eq!(old.raft_term, 1);
    assert_eq!(old.result.kvs[0].value.as_deref(), Some(b"v1".as_slice()));
    assert_eq!(old.result.kvs[0].mod_revision, 10);
    let in_gap = view.range(&command, 50, 100);
    assert_eq!(in_gap.result.kvs[0].value.as_deref(), Some(b"v1".as_slice()));
    assert_eq!(in_gap.result.kvs[0].mod_revision, 10);
    let latest = view.range(&command, 100, 100);
    assert_eq!(
        latest.result.kvs[0].value.as_deref(),
        Some(b"v2".as_slice())
    );
    assert_eq!(latest.result.kvs[0].mod_revision, 100);
    assert!(view.range(&command, -1, 100).result.kvs.is_empty());
}
