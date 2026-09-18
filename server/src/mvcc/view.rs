//! MvccView：MVCC 模块拥有的不可变读取视图。
//!
//! 由 [`MvccStateMachine::view`](super::state_machine::MvccStateMachine::view)
//! 在发布点生成：imbl State 的 O(1) 结构共享，不复制键空间。latest revision
//! 解析、历史范围读与 Backend 调用全部收敛在此；raft 层不接触 State、Backend
//! 或 LATEST_REVISION。

use super::backend::Backend;
use super::key_index::LATEST_REVISION;
use super::state::State;
use crate::command::{RangeCommand, RangeResult};

/// MVCC 自有的版本化读结果：revision 与读取数据；raft term 归 raft 层结果。
pub(crate) struct MvccRead {
    pub(crate) revision: i64,
    pub(crate) result: RangeResult,
}

/// 不可变、可 Clone 的 opaque 读取视图；内部表示只在 mvcc 模块内可见。
#[derive(Clone)]
pub(crate) struct MvccView<B: Backend = super::backend::PrefixBackend> {
    state: State<B>,
    revision: i64,
}
impl<B: Backend> MvccView<B> {
    /// 仅供 mvcc 模块内的 writer 构造；外部经 `MvccStateMachine::view()` 获得。
    pub(super) fn new(state: State<B>, revision: i64) -> Self {
        Self { state, revision }
    }

    /// 该视图固定的 MVCC revision。
    pub(crate) fn revision(&self) -> i64 {
        self.revision
    }

    /// 在该视图上执行一次读取；`at_revision == 0` 解析为视图自身的 revision，
    /// 正数按历史快照语义读取。
    pub(crate) fn range(&self, command: &RangeCommand) -> MvccRead {
        let option = command.option();
        let at_revision = if option.at_revision == LATEST_REVISION {
            self.revision
        } else {
            option.at_revision
        };
        MvccRead {
            revision: self.revision,
            result: self.state.range(command.range(), at_revision, option),
        }
    }
}
