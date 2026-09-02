// MVCC 尚未接入 Raft apply/query 路径，本 Stage 先由契约测试消费内部能力。

mod backend;
mod key_index;
mod revision_value;
mod state;
