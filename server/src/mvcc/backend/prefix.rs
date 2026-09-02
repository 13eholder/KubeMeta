use bytes::Bytes;

use super::{Backend, DualTree, NormalizedRange, finish_range, split_key};
use crate::mvcc::state::{KeyValue, PutOption, PutResult, RangeOption, RangeResult};

#[derive(Debug, Clone, Default)]
pub(crate) struct PrefixBackend {
    resources: imbl::OrdMap<Bytes, DualTree>,
}

impl Backend for PrefixBackend {
    fn range_normalized(
        &self,
        range: NormalizedRange<'_>,
        at_revision: i64,
        limit: usize,
        option: RangeOption,
    ) -> RangeResult {
        let resource = self.resources.get(range.resource.as_ref());
        if option.count_only {
            let count = resource.map_or(0, |resource| resource.count(range.local, at_revision));
            return RangeResult {
                kvs: Vec::new(),
                count: count.try_into().expect("range count must fit i64"),
                more: false,
            };
        }
        let (values, count) = resource.map_or_else(
            || (Vec::new(), 0),
            |resource| resource.values(range.local, at_revision, limit),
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

    fn split_resource(&mut self, prefix: &[u8]) -> Option<Self> {
        let resource = self.resources.remove(prefix)?;
        let mut resources = imbl::OrdMap::new();
        resources.insert(Bytes::copy_from_slice(prefix), resource);
        Some(Self { resources })
    }
}
