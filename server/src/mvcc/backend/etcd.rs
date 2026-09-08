// ADR-002保留候选后端：非生产默认，仅由契约测试与未来benchmark消费。
#![allow(dead_code)]

use bytes::Bytes;

use super::{Backend, DualTree, PutOption, PutResult, finish_range};
use crate::command::{KeyValue, RangeOption, RangeResult, ValidatedRange};

#[derive(Debug, Clone, Default)]
pub(crate) struct EtcdBackend {
    tree: DualTree,
}

impl Backend for EtcdBackend {
    fn get(&self, key: &[u8], at_revision: i64) -> Option<KeyValue> {
        self.tree.get(key, at_revision)
    }

    fn range(&self, range: &ValidatedRange, at_revision: i64, option: RangeOption) -> RangeResult {
        if option.count_only {
            let count = self.tree.count(range.full(), at_revision);
            return RangeResult {
                kvs: Vec::new(),
                count: count.try_into().expect("range count must fit i64"),
                more: false,
            };
        }
        let (values, count) = self.tree.values(range.full(), at_revision, option.limit);
        finish_range(values, count, option)
    }

    fn put(
        &mut self,
        key: Bytes,
        value: Option<Bytes>,
        write_revision: i64,
        option: PutOption,
    ) -> PutResult {
        self.tree
            .put(key.clone(), key, value, write_revision, option)
    }
}
