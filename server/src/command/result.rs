use bytes::Bytes;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct KeyValue {
    pub(crate) key: Bytes,
    pub(crate) value: Option<Bytes>,
    pub(crate) create_revision: i64,
    pub(crate) mod_revision: i64,
    pub(crate) version: i64,
}

/// 单点写事务的 apply 结果，自包含响应编码所需的全部分类。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum TxnResult {
    /// compare 成立，Put 已应用：携带写入后的新记录。
    AppliedPut(Option<KeyValue>),
    /// compare 成立，Delete 已应用：携带被删除的原记录，未命中删除为 None。
    AppliedDelete(Option<KeyValue>),
    /// compare 不成立，failure 分支为空操作。
    FailedNothing,
    /// compare 不成立，failure 分支回读当前值：key 不存在时为 None。
    FailedReadCurrent(Option<KeyValue>),
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RangeResult {
    pub(crate) kvs: Vec<KeyValue>,
    pub(crate) count: i64,
    pub(crate) more: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TxnOutcome {
    pub(crate) revision: i64,
    /// 产生该结果的 raft term：raft 层 apply 时以 entry log 同源组装。
    pub(crate) raft_term: u64,
    pub(crate) result: TxnResult,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RangeOutcome {
    pub(crate) revision: i64,
    /// 读取视图的 raft term：raft 层以发布视图的 last_applied 同源组装。
    pub(crate) raft_term: u64,
    pub(crate) result: RangeResult,
}
