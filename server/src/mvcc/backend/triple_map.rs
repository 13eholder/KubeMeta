use std::ops::Bound::{Excluded, Included, Unbounded};

use bytes::Bytes;

use super::{
    Backend, KeyRange, NormalizedRange, condition_matches, finish_range, revision_bytes, split_key,
};
use crate::mvcc::state::{KeyValue, PutOption, PutResult, RangeOption, RangeResult};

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

    fn visible_value_at(history: &RevisionHistory, at_revision: i64) -> Option<&KeyValue> {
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
        let start = Included(Bytes::copy_from_slice(suffix));
        let end = suffix_end.map_or(Unbounded, |end| Excluded(Bytes::copy_from_slice(end)));
        resource
            .range((start, end))
            .filter(|(_, history)| Self::visible_value_at(history, at_revision).is_some())
            .count()
    }

    fn resource_values(
        resource: &ResourceTree,
        suffix: &[u8],
        suffix_end: Option<&[u8]>,
        at_revision: i64,
        limit: usize,
    ) -> (Vec<KeyValue>, usize) {
        let start = Included(Bytes::copy_from_slice(suffix));
        let end = suffix_end.map_or(Unbounded, |end| Excluded(Bytes::copy_from_slice(end)));
        let mut values = Vec::new();
        let mut count = 0;

        for (_, history) in resource.range((start, end)) {
            let Some(value) = Self::visible_value_at(history, at_revision) else {
                continue;
            };
            count += 1;
            if limit == 0 || values.len() < limit {
                values.push(value.clone());
            }
        }

        (values, count)
    }

    fn get(&self, key: &[u8], at_revision: i64) -> Option<KeyValue> {
        let (prefix, suffix) = split_key(key);
        let history = self.resources.get(prefix)?.get(suffix)?;
        Self::visible_value_at(history, at_revision).cloned()
    }
}

impl Backend for TripleMapBackend {
    fn range_normalized(
        &self,
        range: NormalizedRange<'_>,
        at_revision: i64,
        limit: usize,
        option: RangeOption,
    ) -> RangeResult {
        let resource = self.resources.get(range.resource.as_ref());
        if option.count_only {
            let count = match range.local {
                KeyRange::Point(suffix) => resource
                    .and_then(|resource| resource.get(suffix))
                    .and_then(|history| Self::visible_value_at(history, at_revision))
                    .is_some() as usize,
                KeyRange::Interval { start, end } => resource.map_or(0, |resource| {
                    Self::resource_count(resource, start, end, at_revision)
                }),
            };
            return RangeResult {
                kvs: Vec::new(),
                count: count.try_into().expect("range count must fit i64"),
                more: false,
            };
        }

        let (values, count) = match range.local {
            KeyRange::Point(suffix) => {
                let values = resource
                    .and_then(|resource| resource.get(suffix))
                    .and_then(|history| Self::visible_value_at(history, at_revision))
                    .cloned()
                    .into_iter()
                    .collect::<Vec<_>>();
                let count = values.len();
                (values, count)
            }
            KeyRange::Interval { start, end } => resource.map_or_else(
                || (Vec::new(), 0),
                |resource| Self::resource_values(resource, start, end, at_revision, limit),
            ),
        };
        finish_range(values, count, option)
    }

    fn put(
        &mut self,
        key: Bytes,
        value: Option<Bytes>,
        write_revision: i64,
        option: PutOption,
    ) -> PutResult {
        assert!(write_revision > 0, "write revision must be positive");
        let current = self.get(&key, 0);
        if !condition_matches(current.as_ref(), option) {
            return PutResult::CompareFailed(current);
        }

        let (create_revision, version) = match current {
            Some(current) => (current.create_revision, current.version + 1),
            None if value.is_none() => return PutResult::Applied(None),
            None => (write_revision, 1),
        };
        let stored = KeyValue {
            key: key.clone(),
            value,
            create_revision,
            mod_revision: write_revision,
            version,
        };
        let (prefix, _) = split_key(&key);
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
                write_revision > i64::from_be_bytes(*latest),
                "revision must increase for a key"
            );
        }
        assert!(
            history
                .insert(revision_bytes(write_revision), stored.clone())
                .is_none(),
            "a key revision may only be inserted once"
        );
        if stored.value.is_some() {
            PutResult::Applied(Some(stored))
        } else {
            PutResult::Applied(None)
        }
    }
    fn split_resource(&mut self, prefix: &[u8]) -> Option<Self> {
        let resource = self.resources.remove(prefix)?;
        let mut resources = imbl::OrdMap::new();
        resources.insert(Bytes::copy_from_slice(prefix), resource);
        Some(Self { resources })
    }
}

#[cfg(test)]
mod tests {
    mod mvcc {
        mod triple_map {
            use super::super::super::*;

            #[test]
            fn test_triple_map_stores_full_tombstone() {
                let mut backend = TripleMapBackend::default();
                let key = Bytes::from_static(b"/registry/pods/default/pod-a");

                assert!(matches!(
                    backend.put(
                        key.clone(),
                        Some(Bytes::from_static(b"v1")),
                        1,
                        PutOption::IfModRevision(0),
                    ),
                    PutResult::Applied(Some(_))
                ));
                assert_eq!(
                    backend.put(key.clone(), None, 2, PutOption::IfModRevision(1)),
                    PutResult::Applied(None)
                );

                let (prefix, suffix) = split_key(&key);
                let tombstone = backend
                    .resources
                    .get(prefix)
                    .and_then(|resource| resource.get(suffix))
                    .and_then(|history| history.get(&revision_bytes(2)));
                assert_eq!(
                    tombstone,
                    Some(&KeyValue {
                        key,
                        value: None,
                        create_revision: 1,
                        mod_revision: 2,
                        version: 2,
                    })
                );
            }
        }
    }
}
