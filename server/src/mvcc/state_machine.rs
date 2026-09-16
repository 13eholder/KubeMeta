//! MVCC 事务执行器：确定性、无发布职责（ADR-023）。
//!
//! `MvccStateMachine` 是唯一业务 writer：按顺序应用单点写事务，完成 compare 判定、
//! success/failure 分支选择与 revision 分配。发布（可见性边界）由 raft 层的
//! `RaftStateMachine` 在 apply 批次末统一执行——发布对象是包含 MVCC 状态、revision、
//! last-applied 与 membership 的完整视图，不在此处拆分维护。

use super::backend::{Backend, PrefixBackend};
use super::state::State;
use crate::command::{TxnCommand, TxnFailure, TxnOutcome, TxnResult, TxnSuccess};

/// 唯一业务 writer，独占可变 `State`，不提供绕过 apply 的修改入口。
pub(crate) struct MvccStateMachine<B: Backend = PrefixBackend> {
    state: State<B>,
    revision: i64,
}

impl<B: Backend> MvccStateMachine<B> {
    /// 创建空状态机；revision 从 0 开始。
    pub(crate) fn new() -> Self {
        Self {
            state: State::new(),
            revision: 0,
        }
    }

    /// 应用一条 Kubernetes 单点写事务。
    ///
    /// 成功的 Put 或实际删除推进一次 revision；compare 失败和对不存在 key 的
    /// 删除不产生 keyspace change，不推进 revision。
    pub(crate) fn apply_txn(&mut self, txn: TxnCommand) -> TxnOutcome {
        let result = self.apply_txn_inner(txn);
        TxnOutcome {
            revision: self.revision,
            result,
        }
    }

    /// 当前执行进度：不可变状态引用与 revision，供外层批次末发布。
    /// imbl 状态的 clone 是 O(1) 结构共享，发布不复制数据。
    pub(crate) fn current(&self) -> (&State<B>, i64) {
        (&self.state, self.revision)
    }

    fn apply_txn_inner(&mut self, txn: TxnCommand) -> TxnResult {
        let TxnCommand {
            key,
            option,
            success,
            failure,
        } = txn;
        // 单写串行 apply：write_revision 乐观分配，仅 keyspace 变化时消费。
        let write_revision = self.revision + 1;
        let result = match success {
            // lease_id 随 Lease 支持落地，当前不写入 MVCC 记录。
            TxnSuccess::Put(put) => self.state.put(key, Some(put.value), write_revision, option),
            TxnSuccess::Delete(_) => self.state.put(key, None, write_revision, option),
        };
        match result {
            super::backend::PutResult::Put(record) => {
                self.revision = write_revision;
                TxnResult::AppliedPut(Some(record))
            }
            super::backend::PutResult::Delete { prev } => {
                self.revision = write_revision;
                TxnResult::AppliedDelete(Some(prev))
            }
            super::backend::PutResult::Noop => TxnResult::AppliedDelete(None),
            super::backend::PutResult::CompareFailed(current) => match failure {
                TxnFailure::Nothing => TxnResult::FailedNothing,
                TxnFailure::ReadCurrent => TxnResult::FailedReadCurrent(current),
            },
        }
    }
}

#[cfg(test)]
mod tests {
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

    /// 纯执行器读取出口：直接在当前状态上执行点读。
    fn point(machine: &MvccStateMachine<PrefixBackend>, key: &'static [u8]) -> Option<KeyValue> {
        let (state, revision) = machine.current();
        let command = RangeCommand::new(
            Bytes::from_static(key),
            Bytes::new(),
            RangeOption {
                at_revision: revision,
                ..RangeOption::default()
            },
        )
        .unwrap();
        state
            .range(command.range(), revision, command.option())
            .kvs
            .into_iter()
            .next()
    }

    #[test]
    fn test_state_machine_create() {
        let mut machine = MvccStateMachine::<PrefixBackend>::new();
        let key = b"/registry/pods/default/pod-a";

        let outcome = machine.apply_txn(create_txn(key, b"v1"));
        let revision = outcome.revision;

        assert!(revision > 0);
        assert!(matches!(outcome.result, TxnResult::AppliedPut(Some(_))));
        let (_, current_revision) = machine.current();
        assert_eq!(current_revision, revision);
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
        assert_eq!(machine.current().1, created.revision);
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
        let (state, _) = machine.current();
        let command = RangeCommand::new(
            Bytes::from_static(key),
            Bytes::new(),
            RangeOption {
                at_revision: created.revision,
                ..RangeOption::default()
            },
        )
        .unwrap();
        let historical = state
            .range(command.range(), created.revision, command.option())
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
        assert_eq!(machine.current().1, 0);
    }
}
