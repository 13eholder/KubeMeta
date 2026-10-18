use super::backend::{Backend, PrefixBackend};
use super::state::State;
use super::view::MvccView;
use crate::command::{KeyValue, TxnCommand, TxnFailure, TxnResult, TxnSuccess};

/// 业务 writer：独占可变 `State`，apply 为唯一修改入口。
pub(crate) struct MvccStateMachine<B: Backend = PrefixBackend> {
    state: State<B>,
}

impl<B: Backend> MvccStateMachine<B> {
    pub(crate) fn new() -> Self {
        Self {
            state: State::new(),
        }
    }

    /// 应用一条 Kubernetes 单点写事务。
    ///
    /// 成功的 Put 或实际删除推进一次 revision；compare 失败和对不存在 key 的
    /// 删除不产生 keyspace change，不推进 revision。
    pub(crate) fn apply_txn(&mut self, txn: TxnCommand, revision: i64) -> TxnResult {
        self.apply_txn_inner(txn, revision)
    }

    pub(crate) fn view(&self) -> MvccView<B> {
        MvccView::new(self.state.clone())
    }

    pub(crate) fn snapshot_view(&self) -> MvccSnapshotView<B> {
        MvccSnapshotView {
            state: self.state.clone(),
        }
    }

    pub(crate) fn restore(snapshot: MvccSnapshot) -> Self {
        Self {
            state: State::restore(snapshot.records),
        }
    }

    fn apply_txn_inner(&mut self, txn: TxnCommand, revision: i64) -> TxnResult {
        let TxnCommand {
            key,
            option,
            success,
            failure,
        } = txn;
        let result = match success {
            // lease_id 不写入 MVCC 记录。
            TxnSuccess::Put(put) => self.state.put(key, Some(put.value), revision, option),
            TxnSuccess::Delete(_) => self.state.put(key, None, revision, option),
        };
        match result {
            super::backend::PutResult::Put(record) => TxnResult::AppliedPut(Some(record)),
            super::backend::PutResult::Delete { prev } => TxnResult::AppliedDelete(Some(prev)),
            super::backend::PutResult::Noop => TxnResult::AppliedDelete(None),
            super::backend::PutResult::CompareFailed(current) => match failure {
                TxnFailure::Nothing => TxnResult::FailedNothing,
                TxnFailure::ReadCurrent => TxnResult::FailedReadCurrent(current),
            },
        }
    }
}

pub(crate) struct MvccSnapshotView<B: Backend = PrefixBackend> {
    state: State<B>,
}

impl<B: Backend> MvccSnapshotView<B> {
    pub(crate) fn into_snapshot(self) -> MvccSnapshot {
        MvccSnapshot {
            records: self.state.records(),
        }
    }
}

pub(crate) struct MvccSnapshot {
    pub(crate) records: Vec<KeyValue>,
}

#[cfg(test)]
#[path = "../../tests/unit/mvcc/state_machine.rs"]
mod tests;
