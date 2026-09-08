use std::ops::Bound::{Excluded, Included, Unbounded};

use bytes::Bytes;

/// 读取接口的at_revision约定：0读取最新可见revision，正数选择指定历史快照。
pub(super) const LATEST_REVISION: i64 = 0;

#[derive(Debug, Clone, Default)]
pub(crate) struct KeyIndex(imbl::OrdMap<Bytes, KeyHistory>);

#[derive(Debug, Clone)]
struct KeyHistory {
    /// 对齐etcd KeyIndex的modified revision保留；当前读路径未消费，待Watch/Compact落地使用。
    #[allow(dead_code)]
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
        let end = range_end.map_or(Unbounded, Excluded);
        let mut mod_revisions = Vec::new();
        let mut count = 0;

        for (_, history) in self.0.range::<_, [u8]>((Included(key), end)) {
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
        let end = range_end.map_or(Unbounded, Excluded);
        self.0
            .range::<_, [u8]>((Included(key), end))
            .filter(|(_, history)| history.lookup(revision).is_some())
            .count()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl KeyHistory {
    fn lookup(&self, revision: i64) -> Option<IndexRecord> {
        for (index, generation) in self.generations.iter().enumerate().rev() {
            if generation.revisions.is_empty()
                || (revision > LATEST_REVISION && revision < generation.created)
            {
                continue;
            }

            let is_closed = index + 1 < self.generations.len();
            if is_closed {
                let tombstone_revision = *generation
                    .revisions
                    .last()
                    .expect("closed Generation must contain a tombstone");
                if revision == LATEST_REVISION || revision >= tombstone_revision {
                    return None;
                }
            }

            let visible_end = generation.revisions.len() - usize::from(is_closed);
            let position = if revision == LATEST_REVISION {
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
}
