// MVCC 执行与发布已解耦（ADR-023）：MvccStateMachine 是纯确定性执行器，
// 批次发布与读视图由 raft 层的 StateMachine/ViewReader 承载。

mod backend;
mod key_index;
mod revision_value;
mod state;
mod state_machine;

// ADR-002保留三候选后端：生产默认仅PrefixBackend，Etcd/TripleMap由契约测试与未来benchmark消费。
#[allow(unused_imports)]
pub(crate) use backend::EtcdBackend;
#[allow(unused_imports)]
pub(crate) use backend::PrefixBackend;
#[allow(unused_imports)]
pub(crate) use key_index::LATEST_REVISION;
pub(crate) use state::State;
pub(crate) use state_machine::MvccStateMachine;
