#![allow(dead_code)]
#![allow(unused_variables)]

use std::sync::atomic::AtomicI64;

use bytes::Bytes;

/// ! K8S中的事务操作不会重叠,一次只修改一个Key,因此唯一对应一个Rev,不需要考虑(Main,Sub)布局,
/// 使用i64表示revision足够

/// State是内存状态机,数据模型和etcd一致,对应etcd中的key_index和bbolt
/// 不负责持久化和Revision分配,只维护Revision和Key两个维度的数据
pub(crate) struct State {
    key_index: KeyIndex,
    /// 存储时省略Key
    rev_value: imbl::OrdMap<i64, Value>,
}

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

#[derive(Debug, Clone)]
pub(crate) struct Value {
    value: Option<Bytes>,
    created_revision: i64,
    mod_revision: i64,
    version: i64,
    // lease: i64,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct PutOption {
    /// revision == 0 表示创建
    /// revision > 0 表示更新
    pub(crate) with_revision: i64,
    pub(crate) with_version: i64,
}

pub(crate) struct RangeOption {
    pub(crate) with_revision: i64,
    pub(crate) with_limit: i64,
    pub(crate) with_count_only: bool,
    pub(crate) with_keys_only: bool,
}

/// TODO(ZMY): 临时结构，后续从scheduler获取
pub(crate) struct RevisionAllocator {
    current: AtomicI64,
}

impl RevisionAllocator {
    pub(crate) fn new() -> Self {
        Self {
            current: AtomicI64::new(1),
        }
    }

    pub(crate) fn allocate(&self) -> i64 {
        self.current
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel)
    }
}

impl State {
    pub(crate) fn new() -> Self {
        Self {
            key_index: KeyIndex::new(),
            rev_value: imbl::OrdMap::new(),
        }
    }

    pub(crate) fn put(
        &mut self,
        key: Vec<u8>,
        value: Option<Bytes>,
        cur_rev: i64,
        _opt: PutOption,
    ) {
        let (prefix, suffix) = split_key(&key);
        let prefix = Bytes::copy_from_slice(prefix);
        let suffix = Bytes::copy_from_slice(suffix);

        // TODO(ZMY): 进行SetOption检查

        if let Some((created_revision, mod_revision, version)) =
            self.key_index.lookup(&prefix, &suffix)
        {
            // 追加Key的新版本
            self.rev_value.insert(
                cur_rev,
                Value {
                    value: value.clone(),
                    created_revision,
                    mod_revision: cur_rev,
                    version: version + 1,
                },
            );
        } else {
            // 创建Key
            self.rev_value.insert(
                cur_rev,
                Value {
                    value: value.clone(),
                    created_revision: cur_rev,
                    mod_revision: cur_rev,
                    version: 1,
                },
            );
        }

        // 区分写入和删除
        if let Some(value) = value {
            self.key_index.put(prefix, suffix, cur_rev);
        } else {
            self.key_index.tombstone(prefix, suffix, cur_rev);
        }
    }

    pub(crate) fn get(&self, key: Vec<u8>, rev: i64) -> Option<Value> {
        unimplemented!()
    }

    pub(crate) fn range(&self, key: Vec<u8>, _opt: RangeOption) -> Vec<Value> {
        unimplemented!()
    }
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

fn split_key(key: &Vec<u8>) -> (&[u8], &[u8]) {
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
    use super::*;

    #[test]
    fn test_key_index() {
        let mut key_index = KeyIndex::new();
        let key = b"/registry/pods/default".to_vec();
        let (prefix, suffix) = split_key(&key);
        let prefix = Bytes::copy_from_slice(prefix);
        let suffix = Bytes::copy_from_slice(suffix);

        // 空KeyIndex查询返回None
        assert_eq!(key_index.lookup(&prefix, &suffix), None);

        // 同一代写入多个值,查询返回最新值: (created=1, mod_revision=3, version=3)
        key_index.put(prefix.clone(), suffix.clone(), 1);
        key_index.put(prefix.clone(), suffix.clone(), 2);
        key_index.put(prefix.clone(), suffix.clone(), 3);
        assert_eq!(key_index.lookup(&prefix, &suffix), Some((1, 3, 3)));

        // 写入tombstone后查询返回None
        key_index.tombstone(prefix.clone(), suffix.clone(), 4);
        assert_eq!(key_index.lookup(&prefix, &suffix), None);

        // 再写入获得最新代: (created=5, mod_revision=5, version=1)
        key_index.put(prefix.clone(), suffix.clone(), 5);
        assert_eq!(key_index.lookup(&prefix, &suffix), Some((5, 5, 1)));
    }

    #[test]
    fn test_split_key() {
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

        let key4 = b"compact_rev_key".to_vec();
        let (prefix4, suffix4) = split_key(&key4);
        assert_eq!(prefix4, b"");
        assert_eq!(suffix4, b"compact_rev_key");
    }
}
