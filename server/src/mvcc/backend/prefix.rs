use bytes::Bytes;

use super::{Backend, DualTree, PutResult, finish_range};
use crate::command::{KeyValue, RangeOption, RangeResult, TxnOption, ValidatedRange, split_key};

#[derive(Debug, Clone, Default)]
pub(crate) struct PrefixBackend {
    resources: imbl::OrdMap<Bytes, DualTree>,
}

impl Backend for PrefixBackend {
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
        option: TxnOption,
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

    fn records(&self) -> Vec<KeyValue> {
        let mut records = Vec::new();
        for (_, resource) in self.resources.iter() {
            records.extend(resource.records().cloned());
        }
        records.sort_by_key(|record| record.mod_revision);
        records
    }

    fn restore(records: Vec<KeyValue>) -> Self {
        super::assert_strictly_ascending(&records);
        let mut backend = PrefixBackend::default();
        for record in records {
            let (prefix, _) = split_key(&record.key);
            let prefix_len = prefix.len();
            let prefix = record.key.slice(..prefix_len);
            let suffix = record.key.slice(prefix_len..);
            let resource = backend.resources.entry(prefix).or_default();
            resource.replay(suffix, record);
        }
        backend
    }
}
