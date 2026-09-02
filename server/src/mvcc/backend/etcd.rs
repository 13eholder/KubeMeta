use bytes::Bytes;

use super::{Backend, DualTree, effective_revision, finish_range};
use crate::mvcc::state::{PutOption, PutResult, RangeOption, RangeResult};

#[derive(Debug, Clone, Default)]
pub(crate) struct EtcdBackend {
    tree: DualTree,
}

impl Backend for EtcdBackend {
    fn range(
        &self,
        key: &[u8],
        range_end: &[u8],
        cur_revision: i64,
        option: RangeOption,
    ) -> RangeResult {
        let at_revision = effective_revision(cur_revision, option);
        if option.count_only {
            return RangeResult {
                kvs: Vec::new(),
                count: self.tree.count(key, range_end, at_revision) as i64,
                more: false,
            };
        }
        let values = if range_end.is_empty() {
            self.tree
                .get(key, Bytes::copy_from_slice(key), at_revision)
                .into_iter()
                .collect()
        } else {
            self.tree.range(key, range_end, at_revision, Bytes::clone)
        };
        finish_range(values, key, range_end, option)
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
