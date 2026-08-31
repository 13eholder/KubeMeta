#![allow(dead_code)]
#![allow(unused_variables)]

use bytes::Bytes;
pub(crate) struct KeyIndex(imbl::OrdMap<Bytes, imbl::OrdMap<Bytes, KeyGeneration>>);

#[derive(Debug, Clone)]
pub(crate) struct KeyGeneration {
    latest: i64,
    generations: Vec<Generation>,
}

/// 默认提供一个fake Generation,和墓碑行为对齐
impl Default for KeyGeneration {
    fn default() -> Self {
        Self {
            latest: 0,
            generations: vec![Generation::default()],
        }
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct Generation {
    created: i64,
    version: i64, // 当前Generation中被修改的次数
    revisions: Vec<i64>,
}
impl KeyIndex {
    pub(crate) fn new() -> Self {
        Self(imbl::OrdMap::new())
    }

    /// 返回最新Generation的 (created, mod_revision, version)
    pub(crate) fn lookup(&self, prefix: &[u8], suffix: &[u8]) -> Option<(i64, i64, i64)> {
        self.0.get(prefix).and_then(|suffix_map| {
            suffix_map.get(suffix).and_then(|kg| {
                kg.generations.last().and_then(|g| {
                    g.revisions
                        .last()
                        .map(|mod_revision| (g.created, *mod_revision, g.version))
                })
            })
        })
    }

    pub(crate) fn put(&mut self, prefix: Bytes, suffix: Bytes, rev: i64) {
        let kg = self.0.entry(prefix).or_default().entry(suffix).or_default();
        kg.latest = rev;
        if let Some(g) = kg.generations.last_mut() {
            if g.revisions.is_empty() {
                g.created = rev;
            }
            g.version += 1;
            g.revisions.push(rev);
        } else {
            panic!("KeyGeneration should always have at least one Generation");
        }
    }

    pub(crate) fn tombstone(&mut self, prefix: Bytes, suffix: Bytes, rev: i64) {
        if let Some(suffix_map) = self.0.get_mut(&prefix) {
            if let Some(kg) = suffix_map.get_mut(&suffix) {
                kg.latest = rev;
                if let Some(g) = kg.generations.last_mut() {
                    g.version += 1;
                    g.revisions.push(rev);
                } else {
                    panic!("KeyGeneration should always have at least one Generation");
                }
                kg.generations.push(Generation::default());
            }
        }
    }
}
