use bytes::Bytes;
use thiserror::Error;

#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RangeError {
    #[error("range key must not be empty")]
    EmptyKey,
    #[error("range revision must not be negative")]
    NegativeRevision,
    #[error("range bounds must be ordered")]
    InvalidBounds,
    #[error("range must stay within one Kubernetes resource")]
    UnsupportedRange,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum KvCommand {
    Range(RangeCommand),
    Txn(TxnCommand),
    Compact(CompactCommand),
}

/// Kubernetes 不使用嵌套事务，成功分支只执行单点 put/delete，
/// 失败分支只允许无操作或回读同一个 key 的最新数据。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TxnCommand {
    pub(crate) key: Bytes,
    pub(crate) compare: Compare,
    pub(crate) success: TxnSuccess,
    pub(crate) failure: TxnFailure,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TxnResponseKind {
    Put,
    Delete,
}

impl TxnCommand {
    pub(crate) fn response_kind(&self) -> TxnResponseKind {
        match &self.success {
            TxnSuccess::Put(_) => TxnResponseKind::Put,
            TxnSuccess::Delete(_) => TxnResponseKind::Delete,
        }
    }
}

/// Kubernetes 只使用 ModRevision/Version 等值比较。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Compare {
    ModRevision(i64),
    Version(i64),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TxnSuccess {
    Put(PutCommand),
    Delete(DeleteCommand),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PutCommand {
    pub(crate) value: Bytes,
    pub(crate) lease_id: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DeleteCommand {
    pub(crate) key: Bytes,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TxnFailure {
    Nothing,
    ReadCurrent,
}

/// Kubernetes 读取不使用 sort、min/max mod revision、min/max create revision 和 serializable。
/// 当前只保留单点/前缀读取、limit、revision、count_only 和 keys_only。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct RangeOption {
    /// 0使用本次MvccSnapshot的当前水位，非0选择指定历史revision。
    pub(crate) at_revision: i64,
    pub(crate) limit: usize,
    pub(crate) count_only: bool,
    pub(crate) keys_only: bool,
}

/// 单个key或半开区间[start, end)的owned视图。
///
/// `Point`明确表示单点读取；`Interval`的`end = None`表示资源内无上界。
/// 不使用空Bytes同时表达单点和无界范围。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum KeyRange {
    Point(Bytes),
    Interval { start: Bytes, end: Option<Bytes> },
}
/// K8S key range构造规则:
/// 1. 只存在资源类型或者命名空间内部的范围读取
/// 2. [/registry/pods, /registry/podt) 尾部不带'/'的资源类型范围读取
/// 3. [/registry/pods/, /registry/pods0) 尾部带'/'的资源类型范围读取
/// 4. [/registry/pods/ns/lastReadKey\0x00,/registry/pods0) 分页读取时,range_end不变，将lastKey + \0x00
///
/// 转换为内部命令时进行正规化
///
/// 同一次读取的等价视图，各后端只取自己需要的部分：
/// - `full`：完整key视图，EtcdBackend使用；
/// - `resource` + `local`：canonical资源前缀与资源内suffix视图，
///   Prefix/TripleMapBackend定位唯一资源树后在suffix空间读取。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ValidatedRange {
    /// EtcdBackend使用的完整keyspace视图。
    full: KeyRange,
    /// Prefix/TripleMapBackend使用的唯一resource与resource-local视图。
    resource: Bytes,
    local: KeyRange,
}

impl ValidatedRange {
    /// 将原始[key, range_end)正规化为单资源语义子集内的等价owned视图。
    ///
    /// 接受Kubernetes v1.35.5已验证的五种调用形态：
    /// 点读、带或不带尾`/`的资源LIST、资源内续页、同资源有界区间。
    fn new(key: Bytes, range_end: Bytes) -> Result<Self, RangeError> {
        // 单点读取：range_end为空，读取一个完整key。
        if range_end.is_empty() {
            let (resource, _) = split_key(&key);
            let resource_len = resource.len();
            let resource = key.slice(..resource_len);
            let local = KeyRange::Point(key.slice(resource_len..));
            return Ok(Self {
                full: KeyRange::Point(key),
                resource,
                local,
            });
        }

        if key >= range_end {
            return Err(RangeError::InvalidBounds);
        }
        // 形态2：[/registry/pods, /registry/podt)，不带尾'/'的资源根LIST；
        // 合成canonical前缀后等价于该资源内无上界的完整扫描。
        if let Some(resource) = normalize_resource_root(&key, &range_end) {
            return Ok(Self {
                full: KeyRange::Interval {
                    start: key,
                    end: Some(range_end),
                },
                resource,
                local: KeyRange::Interval {
                    start: Bytes::new(),
                    end: None,
                },
            });
        }

        let (resource, _) = split_key(&key);
        if !is_resource_prefix(resource) {
            return Err(RangeError::UnsupportedRange);
        }
        let resource_len = resource.len();
        let resource = key.slice(..resource_len);
        let local_start = key.slice(resource_len..);
        let local_end = if is_prefix_range_end(&resource, &range_end) {
            // 形态3/4：[/registry/pods/, /registry/pods0)带尾'/'的资源LIST，
            // 以及续页[/registry/pods/ns/lastReadKey\0, /registry/pods0)；
            // range_end恰为资源prefix-end，资源内无上界。
            None
        } else {
            // 形态5：["/registry/pods/default/", "/registry/pods/default0")；
            // namespace范围的range_end落在同一资源内，取资源内suffix上界。
            range_end
                .strip_prefix(resource.as_ref())
                .ok_or(RangeError::UnsupportedRange)?;
            Some(range_end.slice(resource_len..))
        };
        Ok(Self {
            full: KeyRange::Interval {
                start: key,
                end: Some(range_end),
            },
            resource,
            local: KeyRange::Interval {
                start: local_start,
                end: local_end,
            },
        })
    }

    pub(crate) fn full(&self) -> &KeyRange {
        &self.full
    }

    pub(crate) fn resource(&self) -> &[u8] {
        &self.resource
    }

    pub(crate) fn local(&self) -> &KeyRange {
        &self.local
    }
}

/// 已完成原始标量与Kubernetes单资源范围校验的读取命令。
///
/// Range定义半开区间[key, range_end)，range_end为空表示单点查询。
/// Kubernetes key range构造规则：
/// 1. 只存在资源类型或namespace内的范围读取；
/// 2. [/registry/pods, /registry/podt)表示无尾`/`的资源类型范围；
/// 3. [/registry/pods/, /registry/pods0)表示带尾`/`的资源类型范围；
/// 4. 分页读取保持range_end不变，并使用lastKey + `\0`作为下一页起点。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RangeCommand {
    range: ValidatedRange,
    option: RangeOption,
}

impl RangeCommand {
    pub(crate) fn new(
        key: Bytes,
        range_end: Bytes,
        option: RangeOption,
    ) -> Result<Self, RangeError> {
        if key.is_empty() {
            return Err(RangeError::EmptyKey);
        }
        if option.at_revision < 0 {
            return Err(RangeError::NegativeRevision);
        }
        Ok(Self {
            range: ValidatedRange::new(key, range_end)?,
            option,
        })
    }

    pub(crate) fn range(&self) -> &ValidatedRange {
        &self.range
    }

    pub(crate) fn option(&self) -> RangeOption {
        self.option
    }
}

/// 识别`[/registry/pods, /registry/podt)`这类不带尾`/`的资源根范围：
/// `range_end`恰为`key`的最小字典序后继，且`key + /`是canonical资源前缀时，
/// 返回合成的前缀；否则返回None。
///
/// 这是正规化中唯一需要分配新底层字节的路径。
fn normalize_resource_root(key: &[u8], range_end: &[u8]) -> Option<Bytes> {
    if !is_prefix_range_end(key, range_end) {
        return None;
    }
    let mut resource = Vec::with_capacity(key.len() + 1);
    resource.extend_from_slice(key);
    resource.push(b'/');
    is_resource_prefix(&resource).then(|| Bytes::from(resource))
}

/// 判断 `range_end` 是否是 `prefix` 的最小字典序后继，即etcd prefix range右开边界。
///
/// 构造规则是找到 `prefix` 中最右侧非 `0xff` 字节，将其加一，并丢弃其后的全部字节。
///
/// 合法示例：
/// - `/registry/pods/` → `/registry/pods0`；
/// - `/registry/pods` → `/registry/podt`；
/// - `[b'a', 0xff]` → `[b'b']`。
///
/// 不合法示例：
/// - end等于prefix、仍以prefix开头，或小于prefix；
/// - `/registry/pods/` → `/registry/pods0/...`，因为递增字节后的内容必须截断；
/// - 全部由 `0xff` 组成的prefix；本系统不把 `[0]` 视为全keyspace的合法end。
fn is_prefix_range_end(prefix: &[u8], range_end: &[u8]) -> bool {
    let Some(last) = prefix.iter().rposition(|byte| *byte != u8::MAX) else {
        return false;
    };
    range_end.len() == last + 1
        && range_end[..last] == prefix[..last]
        && range_end[last] == prefix[last] + 1
}

/// 判断 `prefix` 是否是 `split_key` 可产生的canonical Kubernetes资源前缀。
///
/// 合法布局只有两种：
/// - 内置资源：`/registry/<resource>/`，例如 `/registry/pods/`；
/// - 带点API group的资源：`/registry/<group>/<resource>/`，
///   例如 `/registry/example.com/widgets/`。
///
/// 以下布局不合法：
/// - registry根或错误根：`/registry/`、`/registryX/pods/`；
/// - 缺少尾 `/`：`/registry/pods`；
/// - 空segment：`/registry//`、`/registry/example.com//`；
/// - 内置资源后还有segment：`/registry/pods/default/`；
/// - group含点但缺少resource：`/registry/example.com/`；
/// - group不含点却使用group/resource两级：`/registry/apps/deployments/`。
fn is_resource_prefix(prefix: &[u8]) -> bool {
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

/// 通用前缀：`/registry/resource/namespace/name`。
///
/// CRD前缀：`/registry/group/resource/namespace/name`；group必须包含`.`，
/// 例如 `apiservice.k8s.io`。
///
/// segment索引：`s0  s1  s2  s3  s4`。
///
/// 无前缀特殊key `compact_rev_key` 使用空resource。
///
/// 特殊key `/registry/health` 从不写入，只读用于验证集群状态。
///
/// 返回resource类型前缀与资源内suffix。
pub(crate) fn split_key(key: &[u8]) -> (&[u8], &[u8]) {
    if !key.starts_with(b"/registry") {
        return (&[], key);
    }
    let segments = key.splitn(5, |byte| *byte == b'/').collect::<Vec<_>>();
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CompactCommand {
    pub(crate) revision: i64,
}
