use bytes::Bytes;

use super::{Backend, DualTree, finish_range};
use crate::command::{KeyValue, RangeOption, RangeResult, ValidatedRange, split_key};
use crate::mvcc::state::{PutOption, PutResult};

#[derive(Debug, Clone, Default)]
pub(crate) struct PrefixBackend {
    resources: imbl::OrdMap<Bytes, DualTree>,
}

impl Backend for PrefixBackend {
    fn get(&self, key: &[u8], at_revision: i64) -> Option<KeyValue> {
        let (resource, suffix) = split_key(key);
        self.resources.get(resource)?.get(suffix, at_revision)
    }

    fn range(&self, range: &ValidatedRange, at_revision: i64, option: RangeOption) -> RangeResult {
        let resource = self.resources.get(range.resource());
        if option.count_only {
            let count = resource.map_or(0, |resource| resource.count(range.local(), at_revision));
            return RangeResult {
                kvs: Vec::new(),
                count: count.try_into().expect("range count must fit i64"),
                more: false,
            };
        }
        let (values, count) = resource.map_or_else(
            || (Vec::new(), 0),
            |resource| resource.values(range.local(), at_revision, option.limit),
        );
        finish_range(values, count, option)
    }

    fn put(
        &mut self,
        key: Bytes,
        value: Option<Bytes>,
        write_revision: i64,
        option: PutOption,
    ) -> PutResult {
        let (prefix, _) = split_key(&key);
        let prefix_len = prefix.len();
        let prefix = key.slice(..prefix_len);
        let suffix = key.slice(prefix_len..);
        if let Some(resource) = self.resources.get_mut(prefix.as_ref()) {
            return resource.put(suffix, key, value, write_revision, option);
        }

        let mut resource = DualTree::default();
        let result = resource.put(suffix, key, value, write_revision, option);
        if !resource.is_empty() {
            self.resources.insert(prefix, resource);
        }
        result
    }
}
