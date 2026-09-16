//! RaftStateMachine：apply 批次执行与统一发布（ADR-023/026）。
//!
//! 持 MvccStateMachine 作为唯一业务 writer（openraft SM worker 独占 `&mut` 驱动），
//! 每个 apply 批次末把 `{MVCC 状态, revision, last_applied, membership}` 四元组
//! 一次 `ArcSwap` 发布为 [`AppliedView`]；发布先于 apply 返回。`ViewReader` 只持
//! 发布点，供 Peer 读路径加载同源视图。
//!
//! 快照相关方法仍为骨架：Snapshot 轮实现（ADR-022 次序）。

use std::sync::Arc;

use arc_swap::ArcSwap;
use openraft::storage::RaftStateMachine;
use openraft::{
    AnyError, EntryPayload, LogId, OptionalSend, Snapshot, SnapshotMeta, StorageError,
    StorageIOError, StoredMembership,
};

use super::TypeConfig;
use super::snapshot::SnapshotBuilder;
use crate::command::{PeerCommand, PeerOutcome, RangeCommand, RangeOutcome};
use crate::mvcc::MvccStateMachine;
use crate::mvcc::State;

type Entry = <TypeConfig as openraft::RaftTypeConfig>::Entry;
type NodeId = <TypeConfig as openraft::RaftTypeConfig>::NodeId;
type Node = <TypeConfig as openraft::RaftTypeConfig>::Node;

/// 一次完整发布的已应用视图：四元组同源，读者不会观察到跨版本组合（ADR-023 §3）。
pub(crate) struct AppliedView {
    state: State,
    revision: i64,
    last_applied: Option<LogId<NodeId>>,
    #[allow(dead_code)] // Snapshot 轮将从同一 AppliedView 编码已应用 membership。
    membership: StoredMembership<NodeId, Node>,
}

impl AppliedView {
    pub(crate) fn revision(&self) -> i64 {
        self.revision
    }

    pub(crate) fn last_applied(&self) -> Option<LogId<NodeId>> {
        self.last_applied
    }

    #[cfg(test)]
    pub(crate) fn membership(&self) -> &StoredMembership<NodeId, Node> {
        &self.membership
    }

    /// 在该视图上执行一次读取；at_revision 语义与快照读取一致。
    pub(crate) fn range(&self, command: &RangeCommand) -> RangeOutcome {
        let option = command.option();
        let at_revision = if option.at_revision == crate::mvcc::LATEST_REVISION {
            self.revision
        } else {
            option.at_revision
        };
        RangeOutcome {
            revision: self.revision,
            result: self.state.range(command.range(), at_revision, option),
        }
    }
}

/// 并发 reader：只持发布点，加载最近一次完整发布的不可变视图。
#[derive(Clone)]
pub(crate) struct ViewReader {
    published: Arc<ArcSwap<AppliedView>>,
}

impl ViewReader {
    pub(crate) fn load(&self) -> Arc<AppliedView> {
        self.published.load_full()
    }
}

/// openraft 状态机：业务执行委托 MvccStateMachine，元数据与发布归本层。
pub(crate) struct StateMachine {
    mvcc: MvccStateMachine,
    applied: Option<LogId<NodeId>>,
    membership: StoredMembership<NodeId, Node>,
    published: Arc<ArcSwap<AppliedView>>,
}

impl StateMachine {
    /// 创建空状态机与对应的 reader；发布点从空视图开始。
    pub(crate) fn new() -> (Self, ViewReader) {
        let published = Arc::new(ArcSwap::from_pointee(AppliedView {
            state: State::new(),
            revision: 0,
            last_applied: None,
            membership: StoredMembership::default(),
        }));
        let reader = ViewReader {
            published: Arc::clone(&published),
        };
        (
            Self {
                mvcc: MvccStateMachine::new(),
                applied: None,
                membership: StoredMembership::default(),
                published,
            },
            reader,
        )
    }

    /// 批次末一次发布完整视图（ADR-023 §1）。
    fn publish(&mut self) {
        let (state, revision) = self.mvcc.current();
        self.published.store(Arc::new(AppliedView {
            state: state.clone(),
            revision,
            last_applied: self.applied,
            membership: self.membership.clone(),
        }));
    }
}

impl RaftStateMachine<TypeConfig> for StateMachine {
    type SnapshotBuilder = SnapshotBuilder;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<NodeId>>, StoredMembership<NodeId, Node>), StorageError<NodeId>> {
        Ok((self.applied, self.membership.clone()))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<PeerOutcome>, StorageError<NodeId>>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let mut results = Vec::new();
        for entry in entries {
            let result = match entry.payload {
                EntryPayload::Blank => PeerOutcome::None,
                EntryPayload::Membership(membership) => {
                    self.membership = StoredMembership::new(Some(entry.log_id), membership);
                    PeerOutcome::None
                }
                EntryPayload::Normal(command) => match command {
                    PeerCommand::Txn(txn) => PeerOutcome::Txn(self.mvcc.apply_txn(txn)),
                    // 提案前分派被绕过属于协议违规：fail-closed，不静默跳过（ADR-019 §3）。
                    PeerCommand::Range(_) => {
                        return Err(StorageIOError::read_logs(AnyError::error(
                            "range command must not enter the raft log",
                        ))
                        .into());
                    }
                },
            };
            self.applied = Some(entry.log_id);
            results.push(result);
        }
        self.publish();
        Ok(results)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        unimplemented!("快照：获取快照构建器未实现（Snapshot 轮）")
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<<TypeConfig as openraft::RaftTypeConfig>::SnapshotData>, StorageError<NodeId>>
    {
        unimplemented!("快照：开始接收快照未实现（Snapshot 轮）")
    }

    async fn install_snapshot(
        &mut self,
        _meta: &SnapshotMeta<NodeId, Node>,
        _snapshot: Box<<TypeConfig as openraft::RaftTypeConfig>::SnapshotData>,
    ) -> Result<(), StorageError<NodeId>> {
        unimplemented!("快照：安装快照未实现（Snapshot 轮）")
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<TypeConfig>>, StorageError<NodeId>> {
        // fresh-start：快照尚不存在是正常状态（Raft::new 的 get_initial_state 无条件调用，
        // helper.rs:128；且 last_purged 为 None 时不会触发 builder，返回 None 是合法答案）。
        // Snapshot 轮实现真正的快照读取。
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::command::{PutCommand, RangeOption, TxnCommand, TxnFailure, TxnOption, TxnSuccess};
    use openraft::Membership;

    fn txn(key: &'static [u8], value: &'static [u8], mod_revision: i64) -> PeerCommand {
        PeerCommand::Txn(TxnCommand {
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
    async fn test_apply_batch_publishes_view() {
        let (mut machine, reader) = StateMachine::new();
        let key = b"/registry/pods/default/pod-a";

        let results = machine
            .apply(vec![
                entry(1, EntryPayload::Blank),
                entry(2, EntryPayload::Normal(txn(key, b"v1", 0))),
            ])
            .await
            .unwrap();

        assert_eq!(results.len(), 2);
        assert!(matches!(results[0], PeerOutcome::None));
        let PeerOutcome::Txn(outcome) = &results[1] else {
            panic!("txn entry must produce a txn outcome");
        };
        assert!(outcome.revision > 0);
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
    async fn test_apply_failed_txn_advances_applied() {
        let (mut machine, reader) = StateMachine::new();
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
    async fn test_apply_membership_updates() {
        let (mut machine, reader) = StateMachine::new();
        let membership = Membership::new(vec![std::collections::BTreeSet::from([1])], ());

        let results = machine
            .apply(vec![entry(1, EntryPayload::Membership(membership.clone()))])
            .await
            .unwrap();

        assert_eq!(results.len(), 1);
        assert!(matches!(results[0], PeerOutcome::None));
        let view = reader.load();
        assert_eq!(view.membership().membership(), &membership);
        assert_eq!(view.last_applied().map(|log| log.index), Some(1));
        assert_eq!(view.revision(), 0);
    }

    #[tokio::test]
    async fn test_apply_range_command_rejected() {
        let (mut machine, _reader) = StateMachine::new();
        let command = RangeCommand::new(
            Bytes::from_static(b"/registry/pods/default/pod-a"),
            Bytes::new(),
            RangeOption::default(),
        )
        .unwrap();

        let error = machine
            .apply(vec![entry(
                1,
                EntryPayload::Normal(PeerCommand::Range(command)),
            )])
            .await
            .unwrap_err();

        assert!(error.into_io().is_some());
    }
}
