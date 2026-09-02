mod etcd;
mod prefix;
mod triple_map;

pub(crate) use etcd::EtcdBackend;
pub(crate) use prefix::PrefixBackend;
pub(crate) use triple_map::TripleMapBackend;

use bytes::Bytes;

use super::key_index::KeyIndex;
use super::revision_value::RevisionValueStore;
use super::state::{KeyValue, PutOption, PutResult, RangeOption, RangeResult};

pub(crate) trait Backend: Clone + Default {
    /// range定义的是半开区间 [key, range_end)，
    /// range_end为空进行单点查询，非空时范围查询。
    /// cur_revision由调用方委派，非零RangeOption::at_revision选择历史快照。
    ///
    /// K8S key range构造规则:
    /// 1. 只存在资源类型或者命名空间内部的范围读取
    /// 2. [/registry/pods, /registry/podt) 尾部不带'/'的资源类型范围读取
    /// 3. [/registry/pods/, /registry/pods0) 尾部带'/'的资源类型范围读取
    /// 4. [/registry/pods/ns/lastReadKey\0x00,/registry/pods0) 分页读取时,range_end不变，将lastKey + \0x00
    /// 5. ["/registry/pods/default/", "/registry/pods/default0") 强制使用/ 避免命名空间泄露
    fn range(
        &self,
        key: &[u8],
        range_end: &[u8],
        cur_revision: i64,
        option: RangeOption,
    ) -> RangeResult;

    fn put(
        &mut self,
        key: Bytes,
        value: Option<Bytes>,
        write_revision: i64,
        option: PutOption,
    ) -> PutResult;

    fn split_resource(&mut self, prefix: &[u8]) -> Option<Self>;
}

pub(super) fn effective_revision(cur_revision: i64, option: RangeOption) -> Option<i64> {
    let revision = if option.at_revision == 0 {
        cur_revision
    } else {
        option.at_revision
    };
    (revision != 0).then_some(revision)
}

#[derive(Debug, Clone, Default)]
pub(super) struct DualTree {
    key_index: KeyIndex,
    revision_values: RevisionValueStore,
}

impl DualTree {
    pub(super) fn get(&self, index_key: &[u8], at_revision: i64) -> Option<KeyValue> {
        let index = self.key_index.lookup(index_key, at_revision)?;
        self.revision_values
            .get(index.mod_revision)
            .filter(|value| value.value.is_some())
            .cloned()
    }

    pub(super) fn range(&self, key: &[u8], range_end: &[u8], at_revision: i64) -> Vec<KeyValue> {
        self.key_index
            .range(key, range_end, at_revision)
            .into_iter()
            .map(|(_, index)| {
                self.revision_values
                    .get(index.mod_revision)
                    .filter(|value| value.value.is_some())
                    .cloned()
                    .expect("visible KeyIndex revision must have a value")
            })
            .collect()
    }

    pub(super) fn all(&self, at_revision: i64) -> Vec<KeyValue> {
        self.key_index
            .all(at_revision)
            .into_iter()
            .map(|(_, index)| {
                self.revision_values
                    .get(index.mod_revision)
                    .filter(|value| value.value.is_some())
                    .cloned()
                    .expect("visible KeyIndex revision must have a value")
            })
            .collect()
    }

    pub(super) fn count(&self, key: &[u8], range_end: &[u8], at_revision: i64) -> usize {
        self.key_index.range(key, range_end, at_revision).len()
    }

    pub(super) fn all_keys(&self, at_revision: i64) -> Vec<Bytes> {
        self.key_index
            .all(at_revision)
            .into_iter()
            .map(|(_, index)| {
                self.revision_values
                    .get(index.mod_revision)
                    .filter(|value| value.value.is_some())
                    .map(|value| value.key.clone())
                    .expect("visible KeyIndex revision must have a value")
            })
            .collect()
    }

    pub(super) fn put(
        &mut self,
        index_key: Bytes,
        key: Bytes,
        value: Option<Bytes>,
        write_revision: i64,
        option: PutOption,
    ) -> PutResult {
        assert!(write_revision > 0, "write revision must be positive");
        let current = self.get(index_key.as_ref(), 0);
        if !condition_matches(current.as_ref(), option) {
            return PutResult::CompareFailed(current);
        }

        let (create_revision, version) = match current {
            Some(current) => {
                // 追加Key的新版本
                (current.create_revision, current.version + 1)
            }
            None if value.is_none() => return PutResult::Applied(None),
            None => {
                // 创建Key
                (write_revision, 1)
            }
        };
        let stored = KeyValue {
            key,
            value,
            create_revision,
            mod_revision: write_revision,
            version,
        };
        self.revision_values.insert(stored.clone());

        // 区分写入和删除
        if stored.value.is_some() {
            self.key_index.put(index_key, write_revision);
            PutResult::Applied(Some(stored))
        } else {
            assert!(self.key_index.tombstone(&index_key, write_revision));
            PutResult::Applied(None)
        }
    }

    pub(super) fn split_prefix(&mut self, prefix: &[u8]) -> Self {
        let (key_index, revisions) = self.key_index.split_prefix(prefix);
        let mut revision_values = RevisionValueStore::new();
        for revision in revisions {
            let value = self
                .revision_values
                .take(revision)
                .expect("KeyIndex revision must have a stored value");
            revision_values.insert(value);
        }
        Self {
            key_index,
            revision_values,
        }
    }
    pub(super) fn is_empty(&self) -> bool {
        debug_assert_eq!(
            self.key_index.is_empty(),
            self.revision_values.is_empty(),
            "dual trees must become empty together"
        );
        self.key_index.is_empty()
    }
}

pub(super) fn condition_matches(current: Option<&KeyValue>, option: PutOption) -> bool {
    match option {
        PutOption::IfModRevision(expected) => {
            current.map_or(0, |value| value.mod_revision) == expected
        }
        PutOption::IfVersion(expected) => current.map_or(0, |value| value.version) == expected,
    }
}

pub(super) fn finish_range(
    mut values: Vec<KeyValue>,
    key: &[u8],
    range_end: &[u8],
    option: RangeOption,
) -> RangeResult {
    assert!(option.limit >= 0, "range limit must not be negative");
    values
        .retain(|value| value.value.is_some() && key_in_range(value.key.as_ref(), key, range_end));
    values.sort_unstable_by(|left, right| left.key.cmp(&right.key));

    let count = values.len() as i64;
    if option.count_only {
        return RangeResult {
            kvs: Vec::new(),
            count,
            more: false,
        };
    }

    let more = option.limit > 0 && count > option.limit;
    if option.limit > 0 {
        values.truncate(option.limit as usize);
    }
    if option.keys_only {
        for value in &mut values {
            value.value = Some(Bytes::new());
        }
    }
    RangeResult {
        kvs: values,
        count,
        more,
    }
}

pub(super) fn key_in_range(candidate: &[u8], key: &[u8], range_end: &[u8]) -> bool {
    if range_end.is_empty() {
        candidate == key
    } else {
        candidate >= key && candidate < range_end
    }
}

pub(super) enum ResourceRangeEnd<'a> {
    Bounded(&'a [u8]),
    Unbounded,
    CrossResource,
}

pub(super) fn resource_range_end<'a>(prefix: &[u8], range_end: &'a [u8]) -> ResourceRangeEnd<'a> {
    if let Some(suffix_end) = range_end.strip_prefix(prefix) {
        return ResourceRangeEnd::Bounded(suffix_end);
    }
    if is_prefix_range_end(prefix, range_end) {
        return ResourceRangeEnd::Unbounded;
    }
    ResourceRangeEnd::CrossResource
}

fn is_prefix_range_end(prefix: &[u8], range_end: &[u8]) -> bool {
    let Some(last) = prefix.iter().rposition(|byte| *byte != u8::MAX) else {
        return range_end == [0];
    };
    range_end.len() == last + 1
        && range_end[..last] == prefix[..last]
        && range_end[last] == prefix[last] + 1
}

pub(super) fn revision_bytes(revision: i64) -> [u8; 8] {
    assert!(revision > 0, "stored revision must be positive");
    revision.to_be_bytes()
}

pub(super) fn is_resource_prefix(prefix: &[u8]) -> bool {
    const REGISTRY_ROOT: &[u8] = b"/registry/";
    if prefix.len() <= REGISTRY_ROOT.len()
        || !prefix.starts_with(REGISTRY_ROOT)
        || !prefix.ends_with(b"/")
    {
        return false;
    }

    let path = &prefix[REGISTRY_ROOT.len()..prefix.len() - 1];
    let mut segments = path.split(|byte| *byte == b'/');
    let Some(first) = segments.next().filter(|segment| !segment.is_empty()) else {
        return false;
    };
    let second = segments.next();
    if segments.next().is_some() {
        return false;
    }

    if first.contains(&b'.') {
        second.is_some_and(|segment| !segment.is_empty())
    } else {
        second.is_none()
    }
}

pub(super) fn split_key(key: &[u8]) -> (&[u8], &[u8]) {
    // 通用前缀  /registry/resource/namespace/name
    // CRD前缀  /registry/group/resource/namespace/name; group必须包含'.',例如 apiservice.k8s.io
    //       s0  s1       s2         s3       s4
    // 无前缀特殊key compact_rev_key
    // 特殊Key /registry/health 从不写入,只读用于验证集群状态
    // 前缀取到资源类型

    if !key.starts_with(b"/registry") {
        return (&[], key);
    }
    let segments = key.splitn(5, |k| *k == b'/').collect::<Vec<_>>();
    let split_offset: usize = std::cmp::min(
        segments.len() - 1,
        if segments[2].contains(&b'.') { 4 } else { 3 },
    );
    let prefix_end = segments[split_offset].as_ptr() as usize - key.as_ptr() as usize;
    (&key[..prefix_end], &key[prefix_end..])
}

#[cfg(test)]
mod tests {
    mod mvcc {
        mod backend {
            use super::super::super::*;

            #[test]
            fn test_key_split() {
                let key1 = b"/registry/health".to_vec();
                let (prefix1, suffix1) = split_key(&key1);
                assert_eq!(prefix1, b"/registry/");
                assert_eq!(suffix1, b"health");

                let key2 = b"/registry/apiservice.k8s.io/v1/namespaces/default/myservice".to_vec();
                let (prefix2, suffix2) = split_key(&key2);
                assert_eq!(prefix2, b"/registry/apiservice.k8s.io/v1/");
                assert_eq!(suffix2, b"namespaces/default/myservice");

                let key3 = b"/registry/pods/default/mypod".to_vec();
                let (prefix3, suffix3) = split_key(&key3);
                assert_eq!(prefix3, b"/registry/pods/");
                assert_eq!(suffix3, b"default/mypod");

                let key4 = b"/registry/pods/".to_vec();
                let (prefix4, suffix4) = split_key(&key4);
                assert_eq!(prefix4, b"/registry/pods/");
                assert_eq!(suffix4, b"");

                let key5 = b"compact_rev_key".to_vec();
                let (prefix5, suffix5) = split_key(&key5);
                assert_eq!(prefix5, b"");
                assert_eq!(suffix5, b"compact_rev_key");
            }

            #[test]
            fn test_dual_tree_stores_and_splits_full_tombstone() {
                let mut tree = DualTree::default();
                let key = Bytes::from_static(b"/registry/pods/default/pod-a");
                let suffix = Bytes::from_static(b"default/pod-a");

                assert!(matches!(
                    tree.put(
                        suffix.clone(),
                        key.clone(),
                        Some(Bytes::from_static(b"v1")),
                        1,
                        PutOption::IfModRevision(0),
                    ),
                    PutResult::Applied(Some(_))
                ));
                assert_eq!(
                    tree.put(
                        suffix.clone(),
                        key.clone(),
                        None,
                        2,
                        PutOption::IfModRevision(1),
                    ),
                    PutResult::Applied(None)
                );

                let tombstone = KeyValue {
                    key: key.clone(),
                    value: None,
                    create_revision: 1,
                    mod_revision: 2,
                    version: 2,
                };
                assert_eq!(tree.revision_values.get(2), Some(&tombstone));

                let mut split = tree.split_prefix(b"default/");
                assert!(tree.revision_values.get(2).is_none());
                assert_eq!(split.revision_values.get(2), Some(&tombstone));
                assert_eq!(
                    split.get(suffix.as_ref(), 1).unwrap().value.as_deref(),
                    Some(b"v1".as_slice())
                );
                assert_eq!(split.get(suffix.as_ref(), 2), None);

                assert!(matches!(
                    split.put(
                        suffix.clone(),
                        key,
                        Some(Bytes::from_static(b"v2")),
                        3,
                        PutOption::IfModRevision(0),
                    ),
                    PutResult::Applied(Some(KeyValue {
                        create_revision: 3,
                        mod_revision: 3,
                        version: 1,
                        ..
                    }))
                ));
            }
        }
    }
}
