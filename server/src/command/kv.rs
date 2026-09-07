use bytes::Bytes;
use thiserror::Error;

#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RangeError {
    #[error("range bounds must be ordered")]
    InvalidBounds,
    #[error("range must stay within one Kubernetes resource")]
    UnsupportedRange,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum KvCommand {
    Range(RangeCommand),
    Txn(TxnCommand),
    Compact(CompactCommand),
}

/// Kubernetes 不使用嵌套事务，成功分支只执行单点 put/delete，
/// 失败分支只允许无操作或回读同一个 key 的最新数据。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TxnCommand {
    pub(crate) key: Bytes,
    pub(crate) compare: Compare,
    pub(crate) success: TxnSuccess,
    pub(crate) failure: TxnFailure,
}

/// Kubernetes 只使用 ModRevision/Version 等值比较。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Compare {
    ModRevision(i64),
    Version(i64),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TxnSuccess {
    Put(PutCommand),
    Delete(DeleteCommand),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PutCommand {
    pub(crate) value: Bytes,
    pub(crate) lease_id: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DeleteCommand {
    pub(crate) key: Bytes,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TxnFailure {
    Nothing,
    ReadCurrent,
}

/// Kubernetes 读取不使用 sort、min/max mod revision、min/max create revision 和 serializable。
/// 当前只保留单点/前缀读取、limit、revision、count_only 和 keys_only。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RangeCommand {
    pub(crate) key: Bytes,
    pub(crate) range_end: Bytes,
    pub(crate) limit: usize,
    pub(crate) revision: i64,
    pub(crate) count_only: bool,
    pub(crate) keys_only: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CompactCommand {
    pub(crate) revision: i64,
}
