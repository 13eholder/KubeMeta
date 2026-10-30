//! # MVCC内存状态机模块
//!
//! `mvcc` 模块使用COW机制分离读写,MvccStateMachine是唯一的写者,MvccView是轻量级只读句柄,
//! MvccSnapshot是内存级快照

mod backend;
mod key_index;
mod revision_value;
mod state_machine;

pub(crate) use backend::RestoreError;
pub(crate) use state_machine::{MvccSnapshot, MvccStateMachine, MvccView};
