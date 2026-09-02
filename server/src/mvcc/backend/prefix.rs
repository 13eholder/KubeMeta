use bytes::Bytes;

use super::{
    Backend, DualTree, ResourceRangeEnd, effective_revision, finish_range, join_key, key_in_range,
    resource_range_end, split_key,
};
use crate::mvcc::state::{KeyValue, PutOption, PutResult, RangeOption, RangeResult};

#[derive(Debug, Clone, Default)]
pub(crate) struct PrefixBackend {
    resources: imbl::OrdMap<Bytes, DualTree>,
}

impl PrefixBackend {
    fn get(&self, key: &[u8], at_revision: i64) -> Option<KeyValue> {
        let (prefix, suffix) = split_key(key);
        self.resources
            .get(prefix)
            .and_then(|resource| resource.get(suffix, Bytes::copy_from_slice(key), at_revision))
    }
}

impl Backend for PrefixBackend {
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
                resource.map_or(0, |resource| resource.count(suffix, b"", at_revision))
            } else {
                match resource_range_end(prefix, range_end) {
                    ResourceRangeEnd::Bounded(suffix_end) => resource.map_or(0, |resource| {
                        if suffix_end.is_empty() {
                            0
                        } else {
                            resource.count(suffix, suffix_end, at_revision)
                        }
                    }),
                    ResourceRangeEnd::Unbounded => resource.map_or(0, |resource| {
                        resource
                            .all_keys(at_revision)
                            .into_iter()
                            .filter(|candidate| candidate.as_ref() >= suffix)
                            .count()
                    }),
                    ResourceRangeEnd::CrossResource => self
                        .resources
                        .iter()
                        .map(|(prefix, resource)| {
                            resource
                                .all_keys(at_revision)
                                .into_iter()
                                .filter(|suffix| {
                                    let full_key = join_key(prefix.as_ref(), suffix.as_ref());
                                    key_in_range(full_key.as_ref(), key, range_end)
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
                if suffix_end.is_empty() {
                    Vec::new()
                } else {
                    resource.range(suffix, suffix_end, at_revision, |candidate| {
                        join_key(prefix, candidate.as_ref())
                    })
                }
            }),
            ResourceRangeEnd::Unbounded => resource.map_or_else(Vec::new, |resource| {
                resource.all(at_revision, |candidate| {
                    join_key(prefix, candidate.as_ref())
                })
            }),
            ResourceRangeEnd::CrossResource => {
                let mut values = Vec::new();
                for (prefix, resource) in &self.resources {
                    values.extend(resource.all(at_revision, |suffix| {
                        join_key(prefix.as_ref(), suffix.as_ref())
                    }));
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
