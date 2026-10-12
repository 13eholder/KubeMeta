//! MVCC 事务执行器：按顺序应用单点写事务，完成 compare 判定、
//! success/failure 分支选择与 revision 分配，产出不可变读取视图。

use super::backend::{Backend, PrefixBackend};
use super::state::State;
use super::view::MvccView;
use crate::command::{TxnCommand, TxnFailure, TxnResult, TxnSuccess};

/// 业务 writer：独占可变 `State`，apply 为唯一修改入口。
pub(crate) struct MvccStateMachine<B: Backend = PrefixBackend> {
    state: State<B>,
    revision: i64,
}

/// MVCC 自有的版本化写结果：revision 与执行分类。
pub(crate) struct MvccApplied {
    pub(crate) revision: i64,
    pub(crate) result: TxnResult,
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
    pub(crate) fn apply_txn(&mut self, txn: TxnCommand) -> MvccApplied {
        let result = self.apply_txn_inner(txn);
        MvccApplied {
            revision: self.revision,
            result,
        }
    }

    /// 当前不可变视图：imbl 状态 clone 是 O(1) 结构共享，latest/历史读语义
    /// 全部收敛在 [`MvccView`]。
    pub(crate) fn view(&self) -> MvccView<B> {
        MvccView::new(self.state.clone(), self.revision)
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
            // lease_id 不写入 MVCC 记录。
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
#[path = "../../tests/unit/mvcc/state_machine.rs"]
mod tests;
