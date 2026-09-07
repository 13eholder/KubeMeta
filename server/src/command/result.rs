use bytes::Bytes;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct KeyValue {
    pub(crate) key: Bytes,
    pub(crate) value: Option<Bytes>,
    pub(crate) create_revision: i64,
    pub(crate) mod_revision: i64,
    pub(crate) version: i64,
}

/// 单点写事务的 apply 结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TxnResult {
    /// compare 成立，success 分支已应用：Put 携带写入后的新记录，Delete 为 None。
    Applied(Option<KeyValue>),
    /// compare 不成立：failure 为 ReadCurrent 时携带当前值，Nothing 时为 None。
    CompareFailed(Option<KeyValue>),
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct RangeResult {
    pub(crate) kvs: Vec<KeyValue>,
    pub(crate) count: i64,
    pub(crate) more: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TxnOutcome {
    pub(crate) revision: i64,
    pub(crate) result: TxnResult,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RangeOutcome {
    pub(crate) revision: i64,
    pub(crate) result: RangeResult,
}
