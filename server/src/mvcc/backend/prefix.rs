use std::cmp::Reverse;
use std::collections::BinaryHeap;

use bytes::Bytes;

use super::{DualTree, PutResult, RestoreError, finish_range};
use crate::command::{KeyValue, RangeOption, RangeResult, TxnOption, ValidatedRange, split_key};

#[derive(Debug, Clone, Default)]
pub(crate) struct PrefixBackend {
    resources: imbl::OrdMap<Bytes, DualTree>,
}

impl PrefixBackend {
    pub(crate) fn range(
        &self,
        range: &ValidatedRange,
        at_revision: i64,
        option: RangeOption,
    ) -> RangeResult {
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

    pub(crate) fn put(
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

    pub(crate) fn record_count(&self) -> usize {
        self.resources
            .values()
            .map(|resource| resource.records().count())
            .sum()
    }

    pub(crate) fn records(&self) -> impl Iterator<Item = &KeyValue> {
        let mut records = self
            .resources
            .values()
            .map(|resource| resource.records().peekable())
            .collect::<Vec<_>>();
        let mut next = BinaryHeap::new();
        for (index, records) in records.iter_mut().enumerate() {
            if let Some(record) = records.peek() {
                next.push(Reverse((record.mod_revision, index)));
            }
        }
        std::iter::from_fn(move || {
            let Reverse((_, index)) = next.pop()?;
            let record = records[index].next();
            if let Some(next_record) = records[index].peek() {
                next.push(Reverse((next_record.mod_revision, index)));
            }
            record
        })
    }

    pub(crate) fn restore(records: Vec<KeyValue>) -> Result<Self, RestoreError> {
        let mut backend = PrefixBackend::default();
        let mut previous = 0;
        for record in records {
            if record.mod_revision <= previous {
                return Err(RestoreError {
                    revision: record.mod_revision,
                    reason: "mod_revision must be positive and strictly increasing",
                });
            }
            previous = record.mod_revision;
            let (prefix, _) = split_key(&record.key);
            let prefix_len = prefix.len();
            let prefix = record.key.slice(..prefix_len);
            let suffix = record.key.slice(prefix_len..);
            let resource = backend.resources.entry(prefix).or_default();
            resource.replay(suffix, record)?;
        }
        Ok(backend)
    }
}
