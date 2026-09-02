use std::ops::Bound::{Excluded, Included, Unbounded};

use bytes::Bytes;

#[derive(Debug, Clone, Default)]
pub(crate) struct KeyIndex(imbl::OrdMap<Bytes, KeyHistory>);

#[derive(Debug, Clone)]
struct KeyHistory {
    modified_revision: i64,
    generations: Vec<Generation>,
}

/// 默认提供一个fake Generation,和墓碑行为对齐
impl Default for KeyHistory {
    fn default() -> Self {
        Self {
            modified_revision: 0,
            generations: vec![Generation::default()],
        }
    }
}

#[derive(Debug, Clone, Default)]
struct Generation {
    created: i64,
    version: i64, // 当前Generation中被修改的次数
    revisions: Vec<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct IndexRecord {
    pub(crate) create_revision: i64,
    pub(crate) mod_revision: i64,
    pub(crate) version: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct IndexRangeResult {
    pub(crate) mod_revisions: Vec<i64>,
    pub(crate) count: usize,
}

impl KeyIndex {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// 返回最新Generation的 (created, mod_revision, version)
    /// revision > 0 时返回指定历史快照可见的Generation
    pub(crate) fn lookup(&self, key: &[u8], revision: i64) -> Option<IndexRecord> {
        self.0.get(key).and_then(|history| history.lookup(revision))
    }

    pub(crate) fn put(&mut self, key: Bytes, revision: i64) {
        let history = self.0.entry(key).or_default();

        let generation = history
            .generations
            .last_mut()
            .expect("KeyHistory should always have at least one Generation");
        if generation.revisions.is_empty() {
            generation.created = revision;
        }
        generation.version += 1;
        generation.revisions.push(revision);
        history.modified_revision = revision;
    }

    pub(crate) fn tombstone(&mut self, key: &[u8], revision: i64) {
        let history = self.0.get_mut(key).unwrap();

        let generation = history
            .generations
            .last_mut()
            .expect("KeyHistory should always have at least one Generation");
        generation.version += 1;
        generation.revisions.push(revision);
        history.modified_revision = revision;
        history.generations.push(Generation::default());
    }

    pub(crate) fn range(
        &self,
        key: &[u8],
        range_end: Option<&[u8]>,
        revision: i64,
        limit: usize,
    ) -> IndexRangeResult {
        let start = Included(Bytes::copy_from_slice(key));
        let end = range_end.map_or(Unbounded, |end| Excluded(Bytes::copy_from_slice(end)));
        let mut mod_revisions = Vec::new();
        let mut count = 0;

        for (_, history) in self.0.range((start, end)) {
            let Some(record) = history.lookup(revision) else {
                continue;
            };
            count += 1;
            if limit == 0 || mod_revisions.len() < limit {
                mod_revisions.push(record.mod_revision);
            }
        }

        IndexRangeResult {
            mod_revisions,
            count,
        }
    }

    pub(crate) fn count(&self, key: &[u8], range_end: Option<&[u8]>, revision: i64) -> usize {
        let start = Included(Bytes::copy_from_slice(key));
        let end = range_end.map_or(Unbounded, |end| Excluded(Bytes::copy_from_slice(end)));
        self.0
            .range((start, end))
            .filter(|(_, history)| history.lookup(revision).is_some())
            .count()
    }

    pub(crate) fn split_prefix(&mut self, prefix: &[u8]) -> (Self, Vec<i64>) {
        let keys = self
            .0
            .keys()
            .filter(|key| key.starts_with(prefix))
            .cloned()
            .collect::<Vec<_>>();
        let mut split = Self::new();
        let mut revisions = Vec::new();

        for key in keys {
            let history = self
                .0
                .remove(key.as_ref())
                .expect("collected key must still exist");
            history.collect_revisions(&mut revisions);
            split.0.insert(key, history);
        }
        revisions.sort_unstable();
        (split, revisions)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl KeyHistory {
    fn lookup(&self, revision: i64) -> Option<IndexRecord> {
        for (index, generation) in self.generations.iter().enumerate().rev() {
            if generation.revisions.is_empty() || (revision > 0 && revision < generation.created) {
                continue;
            }

            let is_closed = index + 1 < self.generations.len();
            if is_closed {
                let tombstone_revision = *generation
                    .revisions
                    .last()
                    .expect("closed Generation must contain a tombstone");
                if revision == 0 || revision >= tombstone_revision {
                    return None;
                }
            }

            let visible_end = generation.revisions.len() - usize::from(is_closed);
            let position = if revision == 0 {
                visible_end.checked_sub(1)
            } else {
                generation.revisions[..visible_end]
                    .partition_point(|candidate| *candidate <= revision)
                    .checked_sub(1)
            }?;
            let mod_revision = generation.revisions[position];
            let later_revisions = generation.revisions.len() - position - 1;
            return Some(IndexRecord {
                create_revision: generation.created,
                mod_revision,
                version: generation.version - later_revisions as i64,
            });
        }
        None
    }

    fn collect_revisions(&self, target: &mut Vec<i64>) {
        target.extend(
            self.generations
                .iter()
                .flat_map(|generation| generation.revisions.iter().copied()),
        );
    }
}

#[cfg(test)]
mod tests {
    mod mvcc {
        mod key_index {
            use super::super::super::*;

            #[test]
            fn test_index_lifecycle() {
                let mut key_index = KeyIndex::new();
                let key = Bytes::from_static(b"/registry/pods/default");

                // 空KeyIndex查询返回None
                assert_eq!(key_index.lookup(&key, 0), None);

                // 同一代写入多个值,查询返回最新值: (created=1, mod_revision=3, version=3)
                key_index.put(key.clone(), 1);
                key_index.put(key.clone(), 2);
                key_index.put(key.clone(), 3);
                assert_eq!(
                    key_index.lookup(&key, 0),
                    Some(IndexRecord {
                        create_revision: 1,
                        mod_revision: 3,
                        version: 3,
                    })
                );

                // 写入tombstone后查询返回None
                key_index.tombstone(&key, 4);
                assert_eq!(key_index.lookup(&key, 0), None);

                // 再写入获得最新代: (created=5, mod_revision=5, version=1)
                key_index.put(key.clone(), 5);
                assert_eq!(
                    key_index.lookup(&key, 0),
                    Some(IndexRecord {
                        create_revision: 5,
                        mod_revision: 5,
                        version: 1,
                    })
                );
            }

            #[test]
            fn test_index_historical() {
                let mut key_index = KeyIndex::new();
                let key = Bytes::from_static(b"key");
                key_index.put(key.clone(), 1);
                key_index.put(key.clone(), 3);
                key_index.tombstone(&key, 4);
                key_index.put(key.clone(), 8);

                assert_eq!(key_index.lookup(&key, 0).unwrap().mod_revision, 8);
                assert_eq!(key_index.lookup(&key, 2).unwrap().mod_revision, 1);
                assert_eq!(key_index.lookup(&key, 3).unwrap().version, 2);
                assert_eq!(key_index.lookup(&key, 4), None);
                assert_eq!(key_index.lookup(&key, 7), None);
                assert_eq!(key_index.lookup(&key, 8).unwrap().create_revision, 8);
            }

            #[test]
            fn test_range_limits_and_counts_visible_revisions_after_tombstones() {
                let mut key_index = KeyIndex::new();
                for (key, revision) in [
                    (b"a".as_slice(), 1),
                    (b"b".as_slice(), 2),
                    (b"c".as_slice(), 3),
                    (b"d".as_slice(), 4),
                    (b"e".as_slice(), 5),
                ] {
                    key_index.put(Bytes::copy_from_slice(key), revision);
                }
                key_index.tombstone(b"b", 6);
                key_index.tombstone(b"d", 7);

                let latest = key_index.range(b"a", Some(b"f"), 0, 2);
                assert_eq!(latest.mod_revisions, [1, 3]);
                assert_eq!(latest.count, 3);

                let historical = key_index.range(b"a", Some(b"f"), 5, 2);
                assert_eq!(historical.mod_revisions, [1, 2]);
                assert_eq!(historical.count, 5);

                let unlimited = key_index.range(b"a", Some(b"f"), 0, 0);
                assert_eq!(unlimited.mod_revisions, [1, 3, 5]);
                assert_eq!(unlimited.count, 3);
            }
        }
    }
}
