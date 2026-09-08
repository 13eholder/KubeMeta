// MVCC 由 Peer 同步驱动：txn 在锁内 apply，读取经 MvccReader 快照；Raft proposal/read barrier
// 待接入。

mod backend;
mod key_index;
mod revision_value;
mod state;
mod state_machine;

// MvccSnapshot是mvcc的读取能力出口（MODULE-LAYOUT §4.4），当前调用方经类型推断持有，不命名它。
#[allow(unused_imports)]
pub(crate) use state_machine::MvccSnapshot;
pub(crate) use state_machine::{MvccReader, MvccStateMachine};
