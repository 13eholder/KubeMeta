//! imbl State 的 O(1) 结构共享，不复制键空间。

use super::backend::Backend;
use super::state::State;
use crate::command::{RangeCommand, RangeResult};

/// 不可变、可 Clone 的 opaque 读取视图；内部表示只在 mvcc 模块内可见。
#[derive(Clone)]
pub(crate) struct MvccView<B: Backend = super::backend::PrefixBackend> {
    state: State<B>,
}
impl<B: Backend> MvccView<B> {
    pub(super) fn new(state: State<B>) -> Self {
        Self { state }
    }

    pub(crate) fn range(&self, command: &RangeCommand, read_revision: i64) -> RangeResult {
        let option = command.option();
        self.state
            .range(command.range(), read_revision, option)
    }
}
