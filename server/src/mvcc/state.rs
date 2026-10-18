use bytes::Bytes;

use super::backend::{Backend, PrefixBackend, PutResult};
use crate::command::{KeyValue, RangeOption, RangeResult, TxnOption, ValidatedRange};

/// K8S中的事务操作不会重叠,一次只修改一个Key,因此唯一对应一个Rev,不需要考虑(Main,Sub)布局,
/// 使用i64表示revision足够
///
/// State是内存状态机,数据模型和etcd一致,对应etcd中的key_index和bbolt
///
/// 只维护Revision和Key两个维度的数据
/// write_revision前提：串行 apply 分配、全局 keyspace 内唯一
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

    pub(crate) fn records(&self) -> Vec<KeyValue> {
        self.backend.records()
    }

    pub(crate) fn restore(records: Vec<KeyValue>) -> Self {
        Self {
            backend: B::restore(records),
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/mvcc/state.rs"]
mod tests;
