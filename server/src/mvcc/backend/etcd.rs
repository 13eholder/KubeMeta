use bytes::Bytes;

use super::{Backend, DualTree, NormalizedRange, finish_range};
use crate::mvcc::state::{PutOption, PutResult, RangeOption, RangeResult};

#[derive(Debug, Clone, Default)]
pub(crate) struct EtcdBackend {
    tree: DualTree,
}

impl Backend for EtcdBackend {
    fn range_normalized(
        &self,
        range: NormalizedRange<'_>,
        at_revision: i64,
        option: RangeOption,
    ) -> RangeResult {
        if option.count_only {
            return RangeResult {
                kvs: Vec::new(),
                count: self.tree.count(range.full, at_revision) as i64,
                more: false,
            };
        }
        finish_range(self.tree.values(range.full, at_revision), option)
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

    fn split_resource(&mut self, prefix: &[u8]) -> Option<Self> {
        let tree = self.tree.split_prefix(prefix);
        (!tree.is_empty()).then_some(Self { tree })
    }
}
