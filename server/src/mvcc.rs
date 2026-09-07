// MVCC 尚未接入 Raft apply/query 路径，本 Stage 先由契约测试消费内部能力。

mod backend;
mod key_index;
mod revision_value;
mod state;
mod state_machine;

pub(crate) use state::RangeOption;

pub(crate) use state_machine::{MvccReader, MvccSnapshot, MvccStateMachine};
