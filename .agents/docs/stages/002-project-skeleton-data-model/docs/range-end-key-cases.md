# Range 读取 End Key 情况讨论

**日期**：2026-09-01  
**状态**：已由 [ADR-003](./adr/ADR-003-backend-range-normalization.md) 接受并实现

## 问题

> 讨论 range 读取的 end key 一共会有哪些情况。

## 回答

从两个层次看：etcd 协议允许更通用的区间，但 KubeMeta 只接受 Kubernetes v1.35.5 已验证的单资源语义子集；Backend 默认入口将其统一正规化为完整 key 与资源内 suffix 两个视图。

## 一、etcd 协议层：3 类

`RangeRequest` 定义的是半开区间：

```text
[key, range_end)
```

### 1. `range_end` 为空：单 Key 读取

```text
key       = /registry/pods/default/p1
range_end = []
```

语义：

```text
key == /registry/pods/default/p1
```

只读取一个完整 key。

当前实现由 `Backend::range` 默认方法将空 `range_end` 正规化为 full/local 两个 `KeyRange::Point`，具体后端不再分别判断。

### 2. `range_end == [0]`：从 key 到整个 keyspace 末尾

```text
key       = /registry/pods/
range_end = "\0"
```

语义：

```text
所有 candidate >= key
```

特殊情况：

```text
key       = "\0"
range_end = "\0"
```

表示整个 keyspace。

这是 etcd 的特殊哨兵，不应按普通字节序理解成：

```text
candidate < "\0"
```

#### 当前决定

Kubernetes 目标子集不使用 `WithFromKey()`。`Backend::range` 默认入口明确拒绝 `[0]`，不为其增加 `KeyspaceUnbounded` 分支，也不允许其落入普通资源范围。

### 3. 其他非空 `range_end`：普通半开区间

```text
[key, range_end)
```

其中又有两个常见来源。

#### 3.1 Prefix 查询

etcd client 会计算 prefix 的字典序后继：

```text
key       = /registry/pods/
range_end = /registry/pods0
```

因为最后的 `/` 加一是 `0`，所以它覆盖：

```text
/registry/pods/...
```

但不覆盖：

```text
/registry/pods0...
/registry/secrets/...
```

这不是新的协议类型，本质仍然是普通半开区间，只是 `range_end` 由 `prefixEnd(key)` 算出。

#### 3.2 任意有界区间

例如：

```text
key       = /registry/pods/default/a
range_end = /registry/pods/default/z
```

或者跨资源：

```text
key       = /registry/pods/
range_end = /registry/secrets/
```

协议允许这种范围，但 Kubernetes 当前目标子集不一定需要跨资源读取。

官方定义见 [etcd v3.6.5 RangeRequest](https://github.com/etcd-io/etcd/blob/v3.6.5/api/etcdserverpb/rpc.proto)。

## 二、映射到资源分片后的最终实现

Backend 默认入口使用两个内部类型：

```rust
enum KeyRange<'a> {
    Point(&'a [u8]),
    Interval {
        start: &'a [u8],
        end: Option<&'a [u8]>,
    },
}

struct NormalizedRange<'a> {
    full: KeyRange<'a>,
    resource: Cow<'a, [u8]>,
    local: KeyRange<'a>,
}
```

- `full` 是 EtcdBackend 使用的完整 key 视图；
- `resource + local` 是 PrefixBackend 和 TripleMapBackend 使用的唯一资源及 suffix 视图；
- `Point` 明确表示单点，不再与空 end 或无界范围混淆；
- `Interval { end: None }` 只表示当前资源内无上界。

### 1. 单点

空 `range_end` 同时生成完整 key 和 suffix 的 `Point`。特殊单点如 `compact_rev_key` 仍可读取；“非 registry”拒绝仅适用于范围读取。

### 2. 不带尾 `/` 的资源范围

```text
[/registry/pods, /registry/podt)
```

正规化器验证追加 `/` 后得到 canonical resource `/registry/pods/`，并生成：

```text
full     = [/registry/pods, /registry/podt)
resource = /registry/pods/
local    = ["", resource-end)
```

这是唯一需要分配 canonical resource prefix 的形态；其他形态借用原输入。

### 3. 资源 prefix-end 与续页

```text
[/registry/pods/, /registry/pods0)
[/registry/pods/default/p1\0, /registry/pods0)
```

两者都属于 Pods 资源，local end 为 `None`；local start 分别为空 suffix 和 continue suffix。PrefixBackend 与 TripleMapBackend 只扫描 Pods 资源树。

### 4. 同资源有界范围

namespace LIST：

```text
[/registry/pods/default/, /registry/pods/default0)
```

正规化为：

```text
resource = /registry/pods/
local    = [default/, default0)
```

其他起点和终点都属于同一 canonical resource 的有界区间使用相同表示。

### 5. 被拒绝的范围

跨资源范围、`[0]`、逆序或退化区间、非 registry 范围都属于内部调用契约违例，由 Backend 默认入口统一断言拒绝。具体后端不再包含 `ResourceRangeEnd`、`CrossResource`、全资源扫描或扫描后完整 key 二次过滤。

单个 `OrdMap` 已按目标顺序迭代，固定 resource 下 suffix 顺序与完整 key 顺序一致，因此结果收尾只处理 count、limit、more 和 keys-only，不再重新排序。

## 三、还需要考虑退化区间

普通非空 `range_end` 还可能出现以下情况。

### `range_end == key`

```text
[key, key)
```

该退化区间不属于支持子集，由 Backend 默认入口拒绝。

### `range_end < key`

例如：

```text
key       = /registry/secrets/
range_end = /registry/pods/
```

该逆序区间同样由 Backend 默认入口拒绝。

State 和具体后端不分别处理这些情况；统一正规化保证三个候选实现不会产生分叉。

## 四、Kubernetes 实际需要的范围

基于当前目标子集，主要只有：

| 场景 | key | range_end |
|---|---|---|
| 单对象 Get | 完整对象 key | 空 |
| 完整资源 LIST | 资源前缀 | 资源 prefix-end |
| 不带尾 `/` 的完整资源 LIST | 不带尾 `/` 的资源根 | 资源根的 prefix-end |
| Namespace LIST | namespace 前缀 | namespace prefix-end |
| LIST 续页 | continue key | 原始 LIST 的 prefix-end |
| keys-only/count-only | 同上述 LIST | 同上述 LIST |

`keys_only`、`count_only`、`limit` 和 `revision` 不改变范围边界类型。

因此建议当前正式支持范围收敛为：

1. 单 Key；
2. 同资源有界范围；
3. 资源 prefix-end 范围；
4. 同资源续页范围。

明确拒绝：

1. `range_end == [0]` 的全 keyspace/FromKey 查询；
2. 跨资源任意 Range；
3. `range_end <= key` 的退化或逆序 Range。

这样既覆盖 Kubernetes，又避免让 `CrossResource` 和全 keyspace 扫描成为必须长期维护的公开契约。

## 五、Revision 参数边界

Range 的范围边界和读取快照是两组正交参数：

```rust
State::range(
    key,
    range_end,
    cur_revision,
    RangeOption { at_revision, /* ... */ },
)
```

- `cur_revision > 0` 由上层在读取开始时保证、固定并委派给 State；
- `at_revision` 来自 `RangeCommand.revision`，`0` 表示读取 `cur_revision`，正数表示指定历史快照；
- 负 revision 与 FutureRev 均由掌握全局 revision watermark 的读取上层在调用 State 前拒绝；
- State、Backend 和 effective revision 选择逻辑不重复断言 revision 合法性。

State 不提供独立的公共 `get`；空 `range_end` 是唯一的单点读取接口。Backend 可以保留私有 `get(key, read_revision)` 作为内部优化，但必须与空 `range_end` 的 Range 语义一致。
