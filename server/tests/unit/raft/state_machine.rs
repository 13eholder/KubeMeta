use bytes::Bytes;
use openraft::{Membership, RaftSnapshotBuilder};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;
use crate::command::{
    DeleteCommand, PutCommand, RangeOption, TxnCommand, TxnFailure, TxnOption, TxnSuccess,
};
use crate::node::test_support::{snapshot_store, unique_dir};

async fn machine() -> StateMachine {
    StateMachine::new(snapshot_store(1).await)
}

async fn machine_in(snap_root: std::path::PathBuf) -> StateMachine {
    StateMachine::new(
        crate::raft::SnapshotManager::new(snap_root)
            .create_store(1)
            .await
            .unwrap(),
    )
}

fn region_dir(snap_root: &std::path::Path) -> std::path::PathBuf {
    snap_root.join("1")
}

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
async fn test_apply_blank() {
    let mut machine = machine().await;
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
    let mut machine = machine().await;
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
    // 批次末一次发布：视图已含数据与 applied。
    let view = reader.load();
    assert_eq!(view.watermark(), 10);
    let (_, applied_membership) = machine.applied_state().await.unwrap();
    assert_eq!(applied_membership.membership(), &membership);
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
    let mut machine = machine().await;
    let reader = machine.reader();
    let key = b"/registry/pods/default/pod-a";

    machine
        .apply(vec![entry(1, EntryPayload::Normal(txn(key, b"v1", 0, 10)))])
        .await
        .unwrap();
    let created = reader.load();

    let failed = machine
        .apply(vec![entry(
            2,
            EntryPayload::Normal(txn(key, b"v2", 99, 99)),
        )])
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
        .apply(vec![entry(
            3,
            EntryPayload::Normal(txn(key, b"rejected", 10, 50)),
        )])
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
    let mut machine = machine().await;
    let reader = machine.reader();
    let key = b"/registry/pods/default/missing";

    let results = machine
        .apply(vec![entry(1, EntryPayload::Normal(delete_txn(key, 0, 70)))])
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
        .apply(vec![entry(2, EntryPayload::Normal(txn(key, b"v1", 0, 80)))])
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
    let mut machine = machine().await;
    let reader = machine.reader();
    let membership = Membership::new(vec![std::collections::BTreeSet::from([1])], ());

    let results = machine
        .apply(vec![entry(1, EntryPayload::Membership(membership.clone()))])
        .await
        .unwrap();

    assert_eq!(results.len(), 1);
    assert!(matches!(results[0], RaftOutcome::None));
    let view = reader.load();
    let (_, applied_membership) = machine.applied_state().await.unwrap();
    assert_eq!(applied_membership.membership(), &membership);
    assert_eq!(view.last_applied().map(|log| log.index), Some(1));
    assert_eq!(view.watermark(), 0);
}

#[tokio::test]
async fn test_advance_monotonic_watermark() {
    let mut machine = machine().await;
    let reader = machine.reader();
    let membership = Membership::new(vec![std::collections::BTreeSet::from([1])], ());
    assert_eq!(reader.load().watermark(), 0);

    let results = machine
        .apply(vec![
            entry(1, EntryPayload::Blank),
            entry(2, EntryPayload::Membership(membership.clone())),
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
    let (_, applied_membership) = machine.applied_state().await.unwrap();
    assert_eq!(applied_membership.membership(), &membership);
    assert_eq!(
        view.last_applied(),
        Some(LogId::new(openraft::CommittedLeaderId::new(1, 1), 6))
    );
}

#[tokio::test]
async fn test_range_explicit_revisions() {
    let mut machine = machine().await;
    let reader = machine.reader();
    let key = b"/registry/pods/default/pod-a";
    machine
        .apply(vec![entry(1, EntryPayload::Normal(txn(key, b"v1", 0, 10)))])
        .await
        .unwrap();
    machine
        .apply(vec![entry(
            2,
            EntryPayload::Normal(txn(key, b"v2", 10, 100)),
        )])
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
    assert_eq!(
        in_gap.result.kvs[0].value.as_deref(),
        Some(b"v1".as_slice())
    );
    assert_eq!(in_gap.result.kvs[0].mod_revision, 10);
    let latest = view.range(&command, 100, 100);
    assert_eq!(
        latest.result.kvs[0].value.as_deref(),
        Some(b"v2".as_slice())
    );
    assert_eq!(latest.result.kvs[0].mod_revision, 100);
    assert!(view.range(&command, -1, 100).result.kvs.is_empty());
}

#[tokio::test]
async fn test_build_snapshot_payload() {
    let snap_root = unique_dir("snap");
    let mut machine = machine_in(snap_root.clone()).await;
    let reader = machine.reader();
    let key = b"/registry/pods/default/pod-a";
    let membership = Membership::new(vec![std::collections::BTreeSet::from([1])], ());
    machine
        .apply(vec![
            entry(1, EntryPayload::Blank),
            entry(2, EntryPayload::Membership(membership.clone())),
            entry(3, EntryPayload::Normal(txn(key, b"v1", 0, 10))),
            entry(4, EntryPayload::Normal(delete_txn(key, 10, 12))),
        ])
        .await
        .unwrap();

    let mut builder = machine.get_snapshot_builder().await;
    machine
        .apply(vec![entry(5, EntryPayload::Blank)])
        .await
        .unwrap();
    let snapshot = builder.build_snapshot().await.unwrap();

    assert_eq!(
        snapshot.meta.last_log_id,
        Some(LogId::new(openraft::CommittedLeaderId::new(1, 1), 4))
    );
    assert_eq!(snapshot.meta.last_membership.membership(), &membership);
    assert!(snapshot.meta.snapshot_id.starts_with("1-4-"));

    let mut file = *snapshot.snapshot;
    let std_file = file.lend_std().await.unwrap();
    let (payload, _) = crate::raft::snapshot::decode_payload(std_file).unwrap();
    assert_eq!(payload.meta.snapshot_meta, snapshot.meta);
    assert_eq!(payload.meta.region_id, 1);
    assert_eq!(payload.meta.watermark, 12);
    assert_eq!(payload.records.len(), 2);
    assert!(payload.records[0].mod_revision < payload.records[1].mod_revision);
    assert_eq!(payload.records[0].value.as_deref(), Some(b"v1".as_slice()));
    assert_eq!(payload.records[1].value, None);

    let current = machine.get_current_snapshot().await.unwrap().unwrap();
    assert_eq!(current.meta, snapshot.meta);
    drop(current);
    let names = region_file_names(&snap_root);
    assert_eq!(names, vec![format!("{}.snap", snapshot.meta.snapshot_id)]);
    assert_eq!(reader.load().last_applied().map(|log| log.index), Some(5));
}

#[tokio::test]
async fn test_restart_recovers_persisted_snapshot() {
    let snap_root = unique_dir("snap");
    let key = b"/registry/pods/default/pod-a";
    let membership = Membership::new(vec![std::collections::BTreeSet::from([1])], ());
    let mut original = machine_in(snap_root.clone()).await;
    original
        .apply(vec![
            entry(1, EntryPayload::Blank),
            entry(2, EntryPayload::Membership(membership.clone())),
            entry(3, EntryPayload::Normal(txn(key, b"v1", 0, 10))),
            entry(4, EntryPayload::Normal(delete_txn(key, 10, 12))),
        ])
        .await
        .unwrap();
    let mut builder = original.get_snapshot_builder().await;
    let snapshot = builder.build_snapshot().await.unwrap();
    let snapshot_meta = snapshot.meta.clone();
    drop(snapshot);
    drop(original);

    let mut restored = machine_in(snap_root).await;
    let reader = restored.reader();
    let (applied, restored_membership) = restored.applied_state().await.unwrap();
    assert_eq!(applied, snapshot_meta.last_log_id);
    assert_eq!(restored_membership, snapshot_meta.last_membership);
    assert_eq!(reader.load().watermark(), 12);
    assert_eq!(
        point(&reader.load(), key, 10).unwrap().value.as_deref(),
        Some(b"v1".as_slice())
    );
    assert!(point(&reader.load(), key, 12).is_none());

    restored
        .apply(vec![entry(5, EntryPayload::Blank)])
        .await
        .unwrap();
    assert_eq!(reader.load().last_applied().map(|log| log.index), Some(5));
}

#[tokio::test]
async fn test_stale_builder_does_not_replace_current() {
    let snap_root = unique_dir("snap");
    let mut machine = machine_in(snap_root.clone()).await;
    let key = b"/registry/pods/default/pod-a";
    machine
        .apply(vec![
            entry(1, EntryPayload::Blank),
            entry(2, EntryPayload::Normal(txn(key, b"v1", 0, 10))),
        ])
        .await
        .unwrap();
    let mut stale_builder = machine.get_snapshot_builder().await;
    machine
        .apply(vec![entry(
            3,
            EntryPayload::Normal(txn(key, b"v2", 10, 11)),
        )])
        .await
        .unwrap();
    let mut fresh_builder = machine.get_snapshot_builder().await;

    let fresh = fresh_builder.build_snapshot().await.unwrap();
    let stale = stale_builder.build_snapshot().await.unwrap();
    assert_eq!(stale.meta.last_log_id.map(|log| log.index), Some(2));

    let current = machine.get_current_snapshot().await.unwrap().unwrap();
    assert_eq!(current.meta, fresh.meta);
    drop(current);
    drop(stale.snapshot);
    let names = region_file_names(&snap_root);
    assert_eq!(names, vec![format!("{}.snap", fresh.meta.snapshot_id)]);
}

#[tokio::test]
async fn test_install_snapshot() {
    let mut source = machine().await;
    let key = b"/registry/pods/default/pod-a";
    let membership = Membership::new(vec![std::collections::BTreeSet::from([1])], ());
    source
        .apply(vec![
            entry(1, EntryPayload::Blank),
            entry(2, EntryPayload::Membership(membership.clone())),
            entry(3, EntryPayload::Normal(txn(key, b"v1", 0, 10))),
            entry(4, EntryPayload::Normal(delete_txn(key, 10, 12))),
        ])
        .await
        .unwrap();
    let mut builder = source.get_snapshot_builder().await;
    let snapshot = builder.build_snapshot().await.unwrap();
    let mut source_file = *snapshot.snapshot;
    let mut bytes = Vec::new();
    source_file.read_to_end(&mut bytes).await.unwrap();

    let target_root = unique_dir("snap");
    let mut target = machine_in(target_root.clone()).await;
    let reader = target.reader();
    let mut incoming = target.begin_receiving_snapshot().await.unwrap();
    incoming.as_mut().write_all(&bytes).await.unwrap();
    incoming.as_mut().shutdown().await.unwrap();
    target
        .install_snapshot(&snapshot.meta, incoming)
        .await
        .unwrap();

    let view = reader.load();
    assert_eq!(view.watermark(), 12);
    assert_eq!(view.last_applied(), snapshot.meta.last_log_id);
    assert_eq!(
        point(&view, key, 10).unwrap().value.as_deref(),
        Some(b"v1".as_slice())
    );
    assert!(point(&view, key, 12).is_none());

    let (applied, applied_membership) = target.applied_state().await.unwrap();
    assert_eq!(applied, snapshot.meta.last_log_id);
    assert_eq!(applied_membership, snapshot.meta.last_membership);

    let next = snapshot.meta.last_log_id.unwrap().index + 1;
    let results = target
        .apply(vec![entry(next, EntryPayload::Blank)])
        .await
        .unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(
        reader.load().last_applied().map(|log| log.index),
        Some(next)
    );

    let current = target.get_current_snapshot().await.unwrap().unwrap();
    assert_eq!(current.meta, snapshot.meta);
    let names = region_file_names(&target_root);
    assert_eq!(names.len(), 1);
    assert!(!names[0].starts_with("incoming-"));
}

#[tokio::test]
async fn test_install_rejects_foreign_region() {
    let snap_root = unique_dir("snap");
    let mut target = machine_in(snap_root.clone()).await;
    let meta = install_meta(3);
    let payload = crate::raft::snapshot::SnapshotData {
        meta: crate::raft::snapshot::SnapshotDataMeta {
            snapshot_meta: meta.clone(),
            region_id: 2,
            watermark: 5,
        },
        records: Vec::new(),
    };
    let incoming = encoded_incoming(&mut target, payload).await;
    target.install_snapshot(&meta, incoming).await.unwrap_err();
    assert_install_rejected(&mut target, &snap_root).await;
}

#[tokio::test]
async fn test_install_rejects_corrupt_payload() {
    let snap_root = unique_dir("snap");
    let mut target = machine_in(snap_root.clone()).await;
    let mut incoming = target.begin_receiving_snapshot().await.unwrap();
    incoming.as_mut().write_all(&[0xFFu8; 6]).await.unwrap();
    incoming.as_mut().shutdown().await.unwrap();
    let meta = install_meta(3);
    target.install_snapshot(&meta, incoming).await.unwrap_err();
    assert_install_rejected(&mut target, &snap_root).await;
}

#[tokio::test]
async fn test_install_rejects_stale_snapshot() {
    let snap_root = unique_dir("snap");
    let mut target = machine_in(snap_root.clone()).await;
    let key = b"/registry/pods/default/pod-a";
    target
        .apply(vec![
            entry(1, EntryPayload::Blank),
            entry(2, EntryPayload::Normal(txn(key, b"v1", 0, 10))),
            entry(3, EntryPayload::Blank),
            entry(4, EntryPayload::Blank),
        ])
        .await
        .unwrap();
    let mut builder = target.get_snapshot_builder().await;
    let current = builder.build_snapshot().await.unwrap();
    let current_meta = current.meta.clone();
    drop(current);

    let meta = install_meta(3);
    let payload = crate::raft::snapshot::SnapshotData {
        meta: crate::raft::snapshot::SnapshotDataMeta {
            snapshot_meta: meta.clone(),
            region_id: 1,
            watermark: 5,
        },
        records: Vec::new(),
    };
    let incoming = encoded_incoming(&mut target, payload).await;
    target.install_snapshot(&meta, incoming).await.unwrap_err();

    let view = target.reader().load();
    assert_eq!(view.watermark(), 10);
    assert_eq!(view.last_applied(), current_meta.last_log_id);
    assert_eq!(
        point(&view, key, 10).unwrap().value.as_deref(),
        Some(b"v1".as_slice())
    );
    let installed = target.get_current_snapshot().await.unwrap().unwrap();
    assert_eq!(installed.meta, current_meta);
    drop(installed);
    assert_eq!(
        region_file_names(&snap_root),
        vec![format!("{}.snap", current_meta.snapshot_id)]
    );
}

#[tokio::test]
async fn test_install_rejects_invalid_history() {
    let snap_root = unique_dir("snap");
    let mut target = machine_in(snap_root.clone()).await;
    let key = b"/registry/pods/default/pod-a";
    target
        .apply(vec![entry(1, EntryPayload::Normal(txn(key, b"v1", 0, 10)))])
        .await
        .unwrap();
    let current = target
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    let current_meta = current.meta.clone();
    drop(current);
    let before = target.reader().load();
    let meta = install_meta(3);
    let payload = SnapshotData {
        meta: SnapshotDataMeta {
            snapshot_meta: meta.clone(),
            region_id: 1,
            watermark: 20,
        },
        records: vec![crate::command::KeyValue {
            key: Bytes::from_static(key),
            value: None,
            create_revision: 10,
            mod_revision: 20,
            version: 2,
        }],
    };
    let incoming = encoded_incoming(&mut target, payload).await;
    target.install_snapshot(&meta, incoming).await.unwrap_err();
    assert!(Arc::ptr_eq(&before, &target.reader().load()));
    let installed = target.get_current_snapshot().await.unwrap().unwrap();
    assert_eq!(installed.meta, current_meta);
    drop(installed);
    assert_eq!(
        region_file_names(&snap_root),
        vec![format!("{}.snap", current_meta.snapshot_id)]
    );
    drop(target);
    let mut restored = machine_in(snap_root).await;
    assert_eq!(
        restored.applied_state().await.unwrap().0,
        current_meta.last_log_id
    );
    assert_eq!(
        point(&restored.reader().load(), key, 10)
            .unwrap()
            .value
            .as_deref(),
        Some(b"v1".as_slice())
    );
}

#[tokio::test]
async fn test_install_rejects_invalid_watermark() {
    for watermark in [-1, 9] {
        let snap_root = unique_dir("snap");
        let mut target = machine_in(snap_root.clone()).await;
        let meta = install_meta(3);
        let payload = SnapshotData {
            meta: SnapshotDataMeta {
                snapshot_meta: meta.clone(),
                region_id: 1,
                watermark,
            },
            records: vec![crate::command::KeyValue {
                key: Bytes::from_static(b"/registry/pods/default/pod-a"),
                value: Some(Bytes::from_static(b"v")),
                create_revision: 10,
                mod_revision: 10,
                version: 1,
            }],
        };
        let incoming = encoded_incoming(&mut target, payload).await;
        target.install_snapshot(&meta, incoming).await.unwrap_err();
        assert_install_rejected(&mut target, &snap_root).await;
    }
}

fn install_meta(index: u64) -> SnapshotMeta<u64, Node> {
    SnapshotMeta {
        last_log_id: Some(LogId::new(openraft::CommittedLeaderId::new(1, 1), index)),
        last_membership: StoredMembership::default(),
        snapshot_id: String::from("1-3-1"),
    }
}

async fn encoded_incoming(
    target: &mut StateMachine,
    payload: crate::raft::snapshot::SnapshotData,
) -> Box<crate::raft::snapshot::SnapshotFile> {
    let mut incoming = *target.begin_receiving_snapshot().await.unwrap();
    let std_file = incoming.lend_std().await.unwrap();
    let std_file = crate::raft::snapshot::encode_payload(
        std_file,
        payload.meta,
        payload.records.len() as u64,
        payload.records,
    )
    .unwrap();
    incoming.reclaim_std(std_file);
    Box::new(incoming)
}

async fn assert_install_rejected(target: &mut StateMachine, snap_root: &std::path::Path) {
    let view = target.reader().load();
    assert_eq!(view.watermark(), 0);
    assert_eq!(view.last_applied(), None);
    assert!(target.get_current_snapshot().await.unwrap().is_none());
    assert_eq!(region_file_names(snap_root), Vec::<String>::new());
}

fn region_file_names(snap_root: &std::path::Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(region_dir(snap_root))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}
