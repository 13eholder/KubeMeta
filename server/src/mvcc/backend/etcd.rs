//! `Backend` 实现：单一 DualTree 承载全部键。
#![allow(dead_code)]

use bytes::Bytes;

use super::{Backend, DualTree, PutResult, finish_range};
use crate::command::{KeyValue, RangeOption, RangeResult, TxnOption, ValidatedRange};

#[derive(Debug, Clone, Default)]
pub(crate) struct EtcdBackend {
    tree: DualTree,
}

impl Backend for EtcdBackend {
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
        option: TxnOption,
    ) -> PutResult {
        self.tree
            .put(key.clone(), key, value, write_revision, option)
    }

    fn records(&self) -> Vec<KeyValue> {
        self.tree.records().cloned().collect()
    }

    fn restore(records: Vec<KeyValue>) -> Self {
        super::assert_strictly_ascending(&records);
        let mut tree = DualTree::default();
        for record in records {
            let index_key = record.key.clone();
            tree.replay(index_key, record);
        }
        Self { tree }
    }
}
