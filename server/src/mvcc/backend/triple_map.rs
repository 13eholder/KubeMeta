//! `Backend` 实现：resource → 键 → revision 历史三层映射。
#![allow(dead_code)]

use std::ops::Bound::{Excluded, Included, Unbounded};

use bytes::Bytes;

use super::{Backend, PutResult, condition_matches, finish_range};
use crate::command::{
    KeyRange, KeyValue, RangeOption, RangeResult, TxnOption, ValidatedRange, split_key,
};

type RevisionHistory = imbl::OrdMap<[u8; 8], KeyValue>;
type ResourceTree = imbl::OrdMap<Bytes, RevisionHistory>;

#[derive(Debug, Clone, Default)]
pub(crate) struct TripleMapBackend {
    resources: imbl::OrdMap<Bytes, ResourceTree>,
}
impl TripleMapBackend {
    fn entry_at(history: &RevisionHistory, at_revision: i64) -> Option<(&[u8; 8], &KeyValue)> {
        if at_revision == 0 {
            let entry = history.get_max()?;
            return Some((&entry.0, &entry.1));
        }
        history.get_prev(&at_revision.to_be_bytes())
    }

    fn value_at(history: &RevisionHistory, at_revision: i64) -> Option<&KeyValue> {
        Self::entry_at(history, at_revision)
            .map(|(_, value)| value)
            .filter(|value| value.value.is_some())
    }

    fn resource_count(
        resource: &ResourceTree,
        suffix: &[u8],
        suffix_end: Option<&[u8]>,
        at_revision: i64,
    ) -> usize {
        let start = Included(suffix);
        let end = suffix_end.map_or(Unbounded, Excluded);
        resource
            .range::<_, [u8]>((start, end))
            .filter(|(_, history)| Self::value_at(history, at_revision).is_some())
            .count()
    }

    fn resource_values(
        resource: &ResourceTree,
        suffix: &[u8],
        suffix_end: Option<&[u8]>,
        at_revision: i64,
        limit: usize,
    ) -> (Vec<KeyValue>, usize) {
        let start = Included(suffix);
        let end = suffix_end.map_or(Unbounded, Excluded);
        let mut values = Vec::new();
        let mut count = 0;

        for (_, history) in resource.range::<_, [u8]>((start, end)) {
            let Some(value) = Self::value_at(history, at_revision) else {
                continue;
            };
            count += 1;
            if limit == 0 || values.len() < limit {
                values.push(value.clone());
            }
        }

        (values, count)
    }

    /// 全 key 点读：put 条件判定读取当前值。
    fn get_value(&self, key: &[u8], at_revision: i64) -> Option<KeyValue> {
        let (prefix, suffix) = split_key(key);
        let history = self.resources.get(prefix)?.get(suffix)?;
        Self::value_at(history, at_revision).cloned()
    }

    /// 点读：range 的 Point 分支与 count_only 共用。
    fn point<'a>(
        resource: Option<&'a ResourceTree>,
        suffix: &[u8],
        at_revision: i64,
    ) -> Option<&'a KeyValue> {
        resource
            .and_then(|resource| resource.get(suffix))
            .and_then(|history| Self::value_at(history, at_revision))
    }

    /// 插入一条新 revision 记录；同 key revision 单调、同 revision 唯一由断言保证。
    fn insert_record(&mut self, key: &Bytes, stored: &KeyValue) {
        let (prefix, _) = split_key(key);
        let prefix_len = prefix.len();
        let prefix = key.slice(..prefix_len);
        let suffix = key.slice(prefix_len..);
        let history = self
            .resources
            .entry(prefix)
            .or_default()
            .entry(suffix)
            .or_default();
        if let Some((latest, _)) = history.get_max() {
            assert!(
                stored.mod_revision > i64::from_be_bytes(*latest),
                "revision must increase for a key"
            );
        }
        assert!(
            history
                .insert(stored.mod_revision.to_be_bytes(), stored.clone())
                .is_none(),
            "a key revision may only be inserted once"
        );
    }
}

impl Backend for TripleMapBackend {
    fn range(&self, range: &ValidatedRange, at_revision: i64, option: RangeOption) -> RangeResult {
        let resource = self.resources.get(range.resource());
        if option.count_only {
            let count = match range.local() {
                KeyRange::Point(suffix) => {
                    Self::point(resource, suffix, at_revision).is_some() as usize
                }
                KeyRange::Interval { start, end } => resource.map_or(0, |resource| {
                    Self::resource_count(resource, start, end.as_deref(), at_revision)
                }),
            };
            return RangeResult {
                kvs: Vec::new(),
                count: count.try_into().expect("range count must fit i64"),
                more: false,
            };
        }

        let (values, count) = match range.local() {
            KeyRange::Point(suffix) => {
                let values = Self::point(resource, suffix, at_revision)
                    .cloned()
                    .into_iter()
                    .collect::<Vec<_>>();
                let count = values.len();
                (values, count)
            }
            KeyRange::Interval { start, end } => resource.map_or_else(
                || (Vec::new(), 0),
                |resource| {
                    Self::resource_values(
                        resource,
                        start,
                        end.as_deref(),
                        at_revision,
                        option.limit,
                    )
                },
            ),
        };
        finish_range(values, count, option)
    }

    fn put(
        &mut self,
        key: Bytes,
        value: Option<Bytes>,
        write_revision: i64,
        option: TxnOption,
    ) -> PutResult {
        assert!(write_revision > 0, "write revision must be positive");
        let current = self.get_value(&key, 0);
        if !condition_matches(current.as_ref(), option) {
            return PutResult::CompareFailed(current);
        }

        let Some(current) = current else {
            // key 不存在：put 创建新记录；delete 无 keyspace change。
            if value.is_none() {
                return PutResult::Noop;
            }
            let stored = KeyValue {
                key: key.clone(),
                value,
                create_revision: write_revision,
                mod_revision: write_revision,
                version: 1,
            };
            self.insert_record(&key, &stored);
            return PutResult::Put(stored);
        };
        let stored = KeyValue {
            key: key.clone(),
            value,
            create_revision: current.create_revision,
            mod_revision: write_revision,
            version: current.version + 1,
        };
        self.insert_record(&key, &stored);
        if stored.value.is_some() {
            PutResult::Put(stored)
        } else {
            PutResult::Delete { prev: current }
        }
    }

    fn records(&self) -> Vec<KeyValue> {
        let mut records = Vec::new();
        for (_, resource) in self.resources.iter() {
            for (_, history) in resource.iter() {
                records.extend(history.values().cloned());
            }
        }
        records.sort_by_key(|record| record.mod_revision);
        records
    }

    fn restore(records: Vec<KeyValue>) -> Self {
        super::assert_strictly_ascending(&records);
        let mut backend = TripleMapBackend::default();
        for record in records {
            backend.insert_record(&record.key, &record);
        }
        backend
    }
}
