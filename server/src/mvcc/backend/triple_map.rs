use bytes::Bytes;

use super::{
    Backend, ResourceRangeEnd, condition_matches, effective_revision, finish_range, join_key,
    key_in_range, resource_range_end, revision_bytes, split_key,
};
use crate::mvcc::revision_value::RevisionValue;
use crate::mvcc::state::{KeyValue, PutOption, PutResult, RangeOption, RangeResult};

type RevisionHistory = imbl::OrdMap<[u8; 8], RevisionValue>;
type ResourceTree = imbl::OrdMap<Bytes, RevisionHistory>;

#[derive(Debug, Clone, Default)]
pub(crate) struct TripleMapBackend {
    resources: imbl::OrdMap<Bytes, ResourceTree>,
}

impl TripleMapBackend {
    fn entry_at(history: &RevisionHistory, at_revision: i64) -> Option<(&[u8; 8], &RevisionValue)> {
        if at_revision == 0 {
            let entry = history.get_max()?;
            return Some((&entry.0, &entry.1));
        }
        history.get_prev(&at_revision.to_be_bytes())
    }

    fn value_at(history: &RevisionHistory, key: Bytes, at_revision: i64) -> Option<KeyValue> {
        let (revision, value) = Self::entry_at(history, at_revision)?;
        value.key_value(key, i64::from_be_bytes(*revision))
    }

    fn resource_count(
        resource: &ResourceTree,
        suffix: &[u8],
        suffix_end: Option<&[u8]>,
        at_revision: i64,
    ) -> usize {
        resource
            .iter()
            .filter(|(candidate, history)| {
                candidate.as_ref() >= suffix
                    && suffix_end.is_none_or(|end| candidate.as_ref() < end)
                    && Self::entry_at(history, at_revision)
                        .is_some_and(|(_, value)| value.value.is_some())
            })
            .count()
    }

    fn resource_values(
        resource: &ResourceTree,
        prefix: &[u8],
        suffix: &[u8],
        suffix_end: Option<&[u8]>,
        at_revision: i64,
    ) -> Vec<KeyValue> {
        resource
            .iter()
            .filter(|(candidate, _)| {
                candidate.as_ref() >= suffix
                    && suffix_end.is_none_or(|end| candidate.as_ref() < end)
            })
            .filter_map(|(candidate, history)| {
                Self::value_at(history, join_key(prefix, candidate.as_ref()), at_revision)
            })
            .collect()
    }
    fn get(&self, key: &[u8], at_revision: i64) -> Option<KeyValue> {
        let (prefix, suffix) = split_key(key);
        let history = self.resources.get(prefix)?.get(suffix)?;
        Self::value_at(history, Bytes::copy_from_slice(key), at_revision)
    }
}

impl Backend for TripleMapBackend {
    fn range(
        &self,
        key: &[u8],
        range_end: &[u8],
        cur_revision: i64,
        option: RangeOption,
    ) -> RangeResult {
        let at_revision = effective_revision(cur_revision, option);
        let (prefix, suffix) = split_key(key);
        let resource = self.resources.get(prefix);

        if option.count_only {
            let count = if range_end.is_empty() {
                resource
                    .and_then(|resource| resource.get(suffix))
                    .and_then(|history| Self::entry_at(history, at_revision))
                    .is_some_and(|(_, value)| value.value.is_some()) as usize
            } else {
                match resource_range_end(prefix, range_end) {
                    ResourceRangeEnd::Bounded(suffix_end) => resource.map_or(0, |resource| {
                        Self::resource_count(resource, suffix, Some(suffix_end), at_revision)
                    }),
                    ResourceRangeEnd::Unbounded => resource.map_or(0, |resource| {
                        Self::resource_count(resource, suffix, None, at_revision)
                    }),
                    ResourceRangeEnd::CrossResource => self
                        .resources
                        .iter()
                        .map(|(prefix, resource)| {
                            resource
                                .iter()
                                .filter(|(suffix, history)| {
                                    Self::entry_at(history, at_revision).is_some_and(
                                        |(_, value)| {
                                            let full_key =
                                                join_key(prefix.as_ref(), suffix.as_ref());
                                            value.value.is_some()
                                                && key_in_range(full_key.as_ref(), key, range_end)
                                        },
                                    )
                                })
                                .count()
                        })
                        .sum(),
                }
            };
            return RangeResult {
                kvs: Vec::new(),
                count: count as i64,
                more: false,
            };
        }

        if range_end.is_empty() {
            return finish_range(
                self.get(key, at_revision).into_iter().collect(),
                key,
                range_end,
                option,
            );
        }

        let values = match resource_range_end(prefix, range_end) {
            ResourceRangeEnd::Bounded(suffix_end) => resource.map_or_else(Vec::new, |resource| {
                Self::resource_values(resource, prefix, suffix, Some(suffix_end), at_revision)
            }),
            ResourceRangeEnd::Unbounded => resource.map_or_else(Vec::new, |resource| {
                Self::resource_values(resource, prefix, suffix, None, at_revision)
            }),
            ResourceRangeEnd::CrossResource => {
                let mut values = Vec::new();
                for (prefix, resource) in &self.resources {
                    values.extend(Self::resource_values(
                        resource,
                        prefix.as_ref(),
                        b"",
                        None,
                        at_revision,
                    ));
                }
                values
            }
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
        let stored = RevisionValue {
            value,
            create_revision,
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
        PutResult::Applied(stored.key_value(key, write_revision))
    }

    fn split_resource(&mut self, prefix: &[u8]) -> Option<Self> {
        let resource = self.resources.remove(prefix)?;
        let mut resources = imbl::OrdMap::new();
        resources.insert(Bytes::copy_from_slice(prefix), resource);
        Some(Self { resources })
    }
}
