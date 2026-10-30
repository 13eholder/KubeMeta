mod prefix;

use bytes::Bytes;
pub(crate) use prefix::PrefixBackend;

use super::key_index::{KeyIndex, LATEST_REVISION};
use super::revision_value::RevisionValueStore;
use crate::command::{KeyInterval, KeyRange, KeyValue, RangeOption, RangeResult, TxnOption};

#[derive(Debug, thiserror::Error)]
#[error("invalid MVCC record at revision {revision}: {reason}")]
pub(crate) struct RestoreError {
    revision: i64,
    reason: &'static str,
}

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
            KeyRange::PointKey(key) => {
                let values = self.get(key, at_revision).into_iter().collect::<Vec<_>>();
                let count = values.len();
                (values, count)
            }
            KeyRange::Interval(KeyInterval { start_key, end_key }) => {
                let indexes =
                    self.key_index
                        .range(start_key, end_key.as_deref(), at_revision, limit);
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
            KeyRange::PointKey(key) => self.key_index.lookup(key, at_revision).is_some() as usize,
            KeyRange::Interval(KeyInterval { start_key, end_key }) => {
                self.key_index
                    .count(start_key, end_key.as_deref(), at_revision)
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

    pub(super) fn replay(
        &mut self,
        index_key: Bytes,
        record: KeyValue,
    ) -> Result<(), RestoreError> {
        let valid = match self.key_index.lookup(index_key.as_ref(), LATEST_REVISION) {
            Some(current) => {
                record.create_revision == current.create_revision
                    && Some(record.version) == current.version.checked_add(1)
            }
            None => {
                record.value.is_some()
                    && record.create_revision == record.mod_revision
                    && record.version == 1
            }
        };
        if !valid {
            return Err(RestoreError {
                revision: record.mod_revision,
                reason: "record does not continue a live generation or start a new one",
            });
        }
        let revision = record.mod_revision;
        let is_put = record.value.is_some();
        self.revision_values.insert(record);
        if is_put {
            self.key_index.put(index_key, revision);
        } else {
            self.key_index.tombstone(index_key.as_ref(), revision);
        }
        Ok(())
    }

    pub(super) fn is_empty(&self) -> bool {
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
