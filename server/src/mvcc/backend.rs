//! MVCC 后端：`Backend` 存储接口与 Prefix/Etcd/TripleMap 三种实现，及共享的
//! DualTree 索引、条件判定与 range 收尾。

mod etcd;
mod prefix;
mod triple_map;

use bytes::Bytes;
#[allow(unused_imports)]
pub(crate) use etcd::EtcdBackend;
pub(crate) use prefix::PrefixBackend;
#[allow(unused_imports)]
pub(crate) use triple_map::TripleMapBackend;

use super::key_index::{KeyIndex, LATEST_REVISION};
use super::revision_value::RevisionValueStore;
use crate::command::{KeyRange, KeyValue, RangeOption, RangeResult, TxnOption, ValidatedRange};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PutResult {
    /// 条件成立，新记录已写入。
    Put(KeyValue),
    /// 条件成立，墓碑已写入；prev 为删除前最新记录。
    Delete { prev: KeyValue },
    /// 条件成立但 key 不存在且为删除：无 keyspace change。
    Noop,
    /// 条件不成立，携带判定时的当前值。
    CompareFailed(Option<KeyValue>),
}

pub(crate) trait Backend: Clone + Default {
    fn range(&self, range: &ValidatedRange, at_revision: i64, option: RangeOption) -> RangeResult;

    fn put(
        &mut self,
        key: Bytes,
        value: Option<Bytes>,
        write_revision: i64,
        option: TxnOption,
    ) -> PutResult;

    fn records(&self) -> Vec<KeyValue>;

    fn restore(records: Vec<KeyValue>) -> Self;
}

#[derive(Debug, Clone, Default)]
pub(super) struct DualTree {
    key_index: KeyIndex,
    revision_values: RevisionValueStore,
}

impl DualTree {
    fn value_at(&self, mod_revision: i64) -> KeyValue {
        self.revision_values
            .get(mod_revision)
            .expect("visible KeyIndex revision must have a stored value")
            .clone()
    }

    /// 点读实现：range 的 Point 分支与 put 的条件判定共用。
    fn get(&self, index_key: &[u8], at_revision: i64) -> Option<KeyValue> {
        let index = self.key_index.lookup(index_key, at_revision)?;
        Some(self.value_at(index.mod_revision))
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
                    .map(|revision| self.value_at(revision))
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
        option: TxnOption,
    ) -> PutResult {
        assert!(write_revision > 0, "write revision must be positive");
        let current = self.get(index_key.as_ref(), LATEST_REVISION);
        if !condition_matches(current.as_ref(), option) {
            return PutResult::CompareFailed(current);
        }

        let Some(current) = current else {
            // key 不存在：put 创建新记录；delete 无 keyspace change。
            if value.is_none() {
                return PutResult::Noop;
            }
            let stored = KeyValue {
                key,
                value,
                create_revision: write_revision,
                mod_revision: write_revision,
                version: 1,
            };
            self.revision_values.insert(stored.clone());
            self.key_index.put(index_key, write_revision);
            return PutResult::Put(stored);
        };

        let stored = KeyValue {
            key,
            value,
            create_revision: current.create_revision,
            mod_revision: write_revision,
            version: current.version + 1,
        };
        self.revision_values.insert(stored.clone());

        if stored.value.is_some() {
            self.key_index.put(index_key, write_revision);
            PutResult::Put(stored)
        } else {
            self.key_index.tombstone(&index_key, write_revision);
            PutResult::Delete { prev: current }
        }
    }

    pub(super) fn records(&self) -> impl Iterator<Item = &KeyValue> + '_ {
        self.revision_values.iter()
    }

    pub(super) fn replay(&mut self, index_key: Bytes, record: KeyValue) {
        let revision = record.mod_revision;
        let is_put = record.value.is_some();
        self.revision_values.insert(record);
        if is_put {
            self.key_index.put(index_key, revision);
        } else {
            self.key_index.tombstone(index_key.as_ref(), revision);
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

/// 校验最新 KeyValue 是否满足 TxnOption；key 不存在时按 revision 0 参与比较。
pub(super) fn condition_matches(current: Option<&KeyValue>, option: TxnOption) -> bool {
    match option {
        TxnOption::IfModRevision(expected) => {
            current.map_or(0, |value| value.mod_revision) == expected
        }
        TxnOption::IfVersion(expected) => current.map_or(0, |value| value.version) == expected,
    }
}

fn assert_strictly_ascending(records: &[KeyValue]) {
    assert!(
        records
            .windows(2)
            .all(|pair| pair[0].mod_revision < pair[1].mod_revision),
        "snapshot records must be globally unique and ascending"
    );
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
