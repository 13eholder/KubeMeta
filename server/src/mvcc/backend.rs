mod etcd;
mod prefix;
mod triple_map;

// ADR-002保留三候选后端：生产默认仅PrefixBackend，Etcd/TripleMap由契约测试与未来benchmark消费。
use bytes::Bytes;
#[allow(unused_imports)]
pub(crate) use etcd::EtcdBackend;
pub(crate) use prefix::PrefixBackend;
#[allow(unused_imports)]
pub(crate) use triple_map::TripleMapBackend;

use super::key_index::{KeyIndex, LATEST_REVISION};
use super::revision_value::RevisionValueStore;
use crate::command::{KeyRange, KeyValue, RangeOption, RangeResult, ValidatedRange};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PutOption {
    IfModRevision(i64),
    IfVersion(i64),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PutResult {
    Applied(Option<KeyValue>),
    CompareFailed(Option<KeyValue>),
}

pub(crate) trait Backend: Clone + Default {
    fn get(&self, key: &[u8], at_revision: i64) -> Option<KeyValue>;
    fn range(&self, range: &ValidatedRange, at_revision: i64, option: RangeOption) -> RangeResult;

    fn put(
        &mut self,
        key: Bytes,
        value: Option<Bytes>,
        write_revision: i64,
        option: PutOption,
    ) -> PutResult;
}

#[derive(Debug, Clone, Default)]
pub(super) struct DualTree {
    key_index: KeyIndex,
    revision_values: RevisionValueStore,
}

impl DualTree {
    fn visible_value(&self, mod_revision: i64) -> KeyValue {
        let value = self
            .revision_values
            .get(mod_revision)
            .expect("visible KeyIndex revision must have a stored value");
        assert!(
            value.value.is_some(),
            "visible KeyIndex revision must not point to a tombstone"
        );
        value.clone()
    }

    pub(super) fn get(&self, index_key: &[u8], at_revision: i64) -> Option<KeyValue> {
        let index = self.key_index.lookup(index_key, at_revision)?;
        Some(self.visible_value(index.mod_revision))
    }

    pub(super) fn values(
        &self,
        range: &KeyRange,
        at_revision: i64,
        limit: usize,
    ) -> (Vec<KeyValue>, usize) {
        match range {
            KeyRange::Point(key) => {
                let values = self.get(key, at_revision).into_iter().collect::<Vec<_>>();
                let count = values.len();
                (values, count)
            }
            KeyRange::Interval { start, end } => {
                let indexes = self
                    .key_index
                    .range(start, end.as_deref(), at_revision, limit);
                let count = indexes.count;
                let values = indexes
                    .mod_revisions
                    .into_iter()
                    .map(|revision| self.visible_value(revision))
                    .collect();
                (values, count)
            }
        }
    }

    pub(super) fn count(&self, range: &KeyRange, at_revision: i64) -> usize {
        match range {
            KeyRange::Point(key) => self.key_index.lookup(key, at_revision).is_some() as usize,
            KeyRange::Interval { start, end } => {
                self.key_index.count(start, end.as_deref(), at_revision)
            }
        }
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
        let current = self.get(index_key.as_ref(), LATEST_REVISION);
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
            self.key_index.tombstone(&index_key, write_revision);
            PutResult::Applied(None)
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

/// 验证最新的KeyValue是否满足PutOption,不存在为0是正确语义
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
    count: usize,
    option: RangeOption,
) -> RangeResult {
    let more = count > values.len();
    if option.keys_only {
        for value in &mut values {
            value.value = Some(Bytes::new());
        }
    }
    RangeResult {
        kvs: values,
        count: count.try_into().expect("range count must fit i64"),
        more,
    }
}

/// 仅TripleMapBackend（ADR-002保留候选）消费，生产默认后端不经过该编码。
#[allow(dead_code)]
pub(super) fn revision_bytes(revision: i64) -> [u8; 8] {
    assert!(revision > 0, "stored revision must be positive");
    revision.to_be_bytes()
}
