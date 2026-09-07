mod etcd;
mod prefix;
mod triple_map;

pub(crate) use etcd::EtcdBackend;
pub(crate) use prefix::PrefixBackend;
pub(crate) use triple_map::TripleMapBackend;

use std::borrow::Cow;

use bytes::Bytes;

use super::key_index::KeyIndex;
use super::revision_value::RevisionValueStore;
use super::state::{PutOption, PutResult, RangeOption};
use crate::command::{KeyValue, RangeError, RangeResult};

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
    fn range(
        &self,
        key: &[u8],
        range_end: &[u8],
        cur_revision: i64,
        option: RangeOption,
    ) -> Result<RangeResult, RangeError> {
        let range = NormalizedRange::new(key, range_end)?;
        let at_revision = effective_revision(cur_revision, option);
        Ok(self.range_normalized(range, at_revision, option.limit, option))
    }

    fn range_normalized(
        &self,
        range: NormalizedRange<'_>,
        at_revision: i64,
        limit: usize,
        option: RangeOption,
    ) -> RangeResult;

    fn put(
        &mut self,
        key: Bytes,
        value: Option<Bytes>,
        write_revision: i64,
        option: PutOption,
    ) -> PutResult;
}

fn effective_revision(cur_revision: i64, option: RangeOption) -> i64 {
    if option.at_revision == 0 {
        cur_revision
    } else {
        option.at_revision
    }
}

/// 单个key或半开区间[start, end)的借用视图。
///
/// `Point`明确表示单点读取；`Interval`的`end = None`表示范围内无上界。
/// 不使用空切片同时表达单点和无界范围。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeyRange<'a> {
    Point(&'a [u8]),
    Interval {
        start: &'a [u8],
        end: Option<&'a [u8]>,
    },
}

/// 一次Range调用内有效的正规化范围，字段借用原始入参，不复制内容。
///
/// 同一次读取的等价视图，各后端只取自己需要的部分：
/// - `full`：完整key视图，EtcdBackend使用；
/// - `resource` + `local`：canonical资源前缀与资源内suffix视图，
///   Prefix/TripleMapBackend定位唯一资源树后在suffix空间读取。
///
/// 仅`[/registry/pods, /registry/podt)`这类不带尾`/`的资源根范围
/// 需要合成一次canonical前缀，因此`resource`使用`Cow`；其余形态全部借用。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NormalizedRange<'a> {
    /// etcd backend使用
    pub(super) full: KeyRange<'a>,
    /// prefix/triple_map backend唯一的resource + local
    pub(super) resource: Cow<'a, [u8]>,
    pub(super) local: KeyRange<'a>,
}

impl<'a> NormalizedRange<'a> {
    /// 将原始[key, range_end)正规化为单资源语义子集内的等价视图。
    ///
    /// 接受Kubernetes v1.35.5已验证的五种调用形态（见`Backend::range`注释）：
    /// 点读、带或不带尾`/`的资源LIST、资源内续页、同资源有界区间。
    fn new(key: &'a [u8], range_end: &'a [u8]) -> Result<Self, RangeError> {
        // 单点读取: range_end为空,读取一个完整key
        if range_end.is_empty() {
            let (resource, suffix) = split_key(key);
            return Ok(Self {
                full: KeyRange::Point(key),
                resource: Cow::Borrowed(resource),
                local: KeyRange::Point(suffix),
            });
        }

        if key >= range_end {
            return Err(RangeError::InvalidBounds);
        }
        let full = KeyRange::Interval {
            start: key,
            end: Some(range_end),
        };

        // 形态2: [/registry/pods, /registry/podt),不带尾'/'的资源根LIST,
        // 合成canonical前缀后等价于该资源内无上界的完整扫描
        if let Some(resource) = normalize_resource_root(key, range_end) {
            return Ok(Self {
                full,
                resource: Cow::Owned(resource),
                local: KeyRange::Interval {
                    start: b"",
                    end: None,
                },
            });
        }

        let (resource, suffix) = split_key(key);
        if !is_resource_prefix(resource) {
            return Err(RangeError::UnsupportedRange);
        }

        let suffix_end = if is_prefix_range_end(resource, range_end) {
            // 形态3/4: [/registry/pods/, /registry/pods0)带尾'/'的资源LIST,
            // 以及续页[/registry/pods/ns/lastReadKey\0, /registry/pods0),
            // range_end恰为资源prefix-end,资源内无上界
            None
        } else {
            // 形态5: ["/registry/pods/default/", "/registry/pods/default0")
            // 这类namespace范围,range_end落在同一资源内,取资源内suffix上界。
            Some(
                range_end
                    .strip_prefix(resource)
                    .ok_or(RangeError::UnsupportedRange)?,
            )
        };
        Ok(Self {
            full,
            resource: Cow::Borrowed(resource),
            local: KeyRange::Interval {
                start: suffix,
                end: suffix_end,
            },
        })
    }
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
        range: KeyRange<'_>,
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
                let indexes = self.key_index.range(start, end, at_revision, limit);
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

    pub(super) fn count(&self, range: KeyRange<'_>, at_revision: i64) -> usize {
        match range {
            KeyRange::Point(key) => self.key_index.lookup(key, at_revision).is_some() as usize,
            KeyRange::Interval { start, end } => self.key_index.count(start, end, at_revision),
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

/// 验证最新的KeuValue是否满足PutOption,不存在为0是正确语义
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

/// 识别`[/registry/pods, /registry/podt)`这类不带尾`/`的资源根范围：
/// `range_end`恰为`key`的最小字典序后继，且`key + /`是canonical资源前缀时，
/// 返回合成的资源前缀；否则返回None。
///
/// 这是正规化中唯一需要分配的路径。
fn normalize_resource_root(key: &[u8], range_end: &[u8]) -> Option<Vec<u8>> {
    if !is_prefix_range_end(key, range_end) {
        return None;
    }

    let mut resource = Vec::with_capacity(key.len() + 1);
    resource.extend_from_slice(key);
    resource.push(b'/');
    is_resource_prefix(&resource).then_some(resource)
}

/// 判断 `range_end` 是否是 `prefix` 的最小字典序后继，即 etcd prefix range 的右开边界。
///
/// 构造规则是找到 `prefix` 中最右侧非 `0xff` 字节，将其加一，并丢弃其后的全部字节。
///
/// 合法示例：
/// - `/registry/pods/` → `/registry/pods0`；
/// - `/registry/pods` → `/registry/podt`；
/// - `[b'a', 0xff]` → `[b'b']`。
///
/// 不合法示例：
/// - end 等于 prefix、仍以 prefix 开头，或小于 prefix；
/// - `/registry/pods/` → `/registry/pods0/...`，因为递增字节后的内容必须截断；
/// - 全部由 `0xff` 组成的 prefix；本系统不把 `[0]` 视为全 keyspace 的合法 end。
fn is_prefix_range_end(prefix: &[u8], range_end: &[u8]) -> bool {
    let Some(last) = prefix.iter().rposition(|byte| *byte != u8::MAX) else {
        return false;
    };
    range_end.len() == last + 1
        && range_end[..last] == prefix[..last]
        && range_end[last] == prefix[last] + 1
}

pub(super) fn revision_bytes(revision: i64) -> [u8; 8] {
    assert!(revision > 0, "stored revision must be positive");
    revision.to_be_bytes()
}

/// 判断 `prefix` 是否是 `split_key` 可产生的 canonical Kubernetes 资源前缀。
///
/// 合法布局只有两种：
/// - 内置资源：`/registry/<resource>/`，例如 `/registry/pods/`；
/// - 带点 API group 的资源：`/registry/<group>/<resource>/`，
///   例如 `/registry/example.com/widgets/`。
///
/// 以下布局不合法：
/// - registry 根或错误根：`/registry/`、`/registryX/pods/`；
/// - 缺少尾 `/`：`/registry/pods`；
/// - 空 segment：`/registry//`、`/registry/example.com//`；
/// - 内置资源后还有 segment：`/registry/pods/default/`；
/// - group 含点但缺少 resource：`/registry/example.com/`；
/// - group 不含点却使用 group/resource 两级：`/registry/apps/deployments/`。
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

/// 通用前缀  /registry/resource/namespace/name
///
/// CRD前缀  /registry/group/resource/namespace/name; group必须包含'.',例如 apiservice.k8s.io
///
/// segment索引：`s0  s1  s2  s3  s4`
///
/// 无前缀特殊key compact_rev_key
///
/// 特殊Key /registry/health 从不写入,只读用于验证集群状态
///
/// 前缀取到资源类型
pub(super) fn split_key(key: &[u8]) -> (&[u8], &[u8]) {
    if !key.starts_with(b"/registry") {
        return (&[], key);
    }
    let segments = key.splitn(5, |k| *k == b'/').collect::<Vec<_>>();
    if segments.len() < 3 {
        return (&[], key);
    }
    let split_offset = std::cmp::min(
        segments.len() - 1,
        if segments[2].contains(&b'.') { 4 } else { 3 },
    );
    let prefix_end = segments[split_offset].as_ptr() as usize - key.as_ptr() as usize;
    (&key[..prefix_end], &key[prefix_end..])
}
