use bytes::Bytes;

use super::backend::{Backend, PrefixBackend, PutResult};
use crate::command::{RangeOption, RangeResult, TxnOption, ValidatedRange};

/// K8S中的事务操作不会重叠,一次只修改一个Key,因此唯一对应一个Rev,不需要考虑(Main,Sub)布局,
/// 使用i64表示revision足够
///
/// State是内存状态机,数据模型和etcd一致,对应etcd中的key_index和bbolt
///
/// 不负责持久化和Revision分配,只维护Revision和Key两个维度的数据
/// write_revision必须由串行apply层分配且在全局keyspace内唯一
/// FutureRev由上层校验
#[derive(Debug, Clone, Default)]
pub(crate) struct State<B: Backend = PrefixBackend> {
    backend: B,
}

impl<B: Backend> State<B> {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn put(
        &mut self,
        key: Bytes,
        value: Option<Bytes>,
        write_revision: i64,
        option: TxnOption,
    ) -> PutResult {
        self.backend.put(key, value, write_revision, option)
    }

    pub(crate) fn range(
        &self,
        range: &ValidatedRange,
        at_revision: i64,
        option: RangeOption,
    ) -> RangeResult {
        self.backend.range(range, at_revision, option)
    }
}

#[cfg(test)]
#[path = "../../tests/unit/mvcc/state.rs"]
mod tests;
