//! MVCC 键值存储：多版本事务执行器（MvccStateMachine）与不可变读取视图（MvccView）。

mod backend;
mod key_index;
mod revision_value;
mod state;
mod state_machine;
mod view;

pub(crate) use state_machine::{MvccSnapshot, MvccSnapshotView, MvccStateMachine};
pub(crate) use view::MvccView;
