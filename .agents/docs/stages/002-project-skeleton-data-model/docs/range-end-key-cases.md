# Range 读取 End Key 情况讨论

**日期**：2026-09-01  
**状态**：讨论稿，尚未形成最终实现决策

## 问题

> 讨论 range 读取的 end key 一共会有哪些情况。

## 回答

从两个层次看：**etcd 协议语义有 3 类；映射到当前按资源分片的 Backend 后，建议明确成 5 类执行情况。**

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

当前代码在 `key_in_range`、三个 Backend 中都单独处理了这种情况。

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

#### 当前实现的问题

当前 `key_in_range` 将所有非空 `range_end` 都解释为：

```rust
candidate >= key && candidate < range_end
```

所以 `range_end == [0]` 会被错误处理。`EtcdBackend` 的 `OrdMap::range(start..end)` 还可能遇到 `start > end`。

目前 Kubernetes 目标子集看起来不需要 `WithFromKey()`，因此有两个选择：

1. **明确拒绝 `[0]`**：最符合“只实现 Kubernetes 实际使用子集”的约束。
2. 支持它，并增加独立的 `KeyspaceUnbounded` 分支。

不建议让它继续落入普通 `CrossResource`。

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

## 二、映射到当前资源分片后：建议区分 5 类

当前 `PrefixBackend` 和 `TripleMapBackend` 需要先判断范围落在哪些资源分片。建议逻辑上定义为：

```rust
enum RangeEnd<'a> {
    Exact,
    KeyspaceUnbounded,
    SameResourceBounded(&'a [u8]),
    ResourcePrefixEnd,
    CrossResource(&'a [u8]),
}
```

### 1. `Exact`

```text
range_end = []
```

单 Key Get。

### 2. `KeyspaceUnbounded`

```text
range_end = [0]
```

读取从 `key` 开始的所有后续资源。

当前未正确实现。若不属于 Kubernetes 子集，应在 Service 转换阶段拒绝。

### 3. `SameResourceBounded`

起点和终点都属于同一个资源分片。

例如 namespace LIST：

```text
key       = /registry/pods/default/
range_end = /registry/pods/default0
```

拆分后：

```text
resource = /registry/pods/
start    = default/
end      = default0
```

只扫描 Pods 分片中的一个 suffix 区间。

分页也属于这一类：

```text
key       = /registry/pods/default/p1\0
range_end = /registry/pods0
```

这里 start 是 continue key，end 仍是 Pods 资源的 prefix end。

### 4. `ResourcePrefixEnd`

完整资源 LIST：

```text
key       = /registry/pods/
range_end = /registry/pods0
```

表示：

```text
从 Pods 分片的某个起点，一直扫描到该资源分片末尾
```

当前 `ResourceRangeEnd::Unbounded` 表示的其实是这种情况——**资源内无上界**，不是 etcd 的 `range_end == [0]` 全 keyspace 无上界。

这个名称容易误解，建议以后改成：

```rust
ResourceRangeEnd::ResourceEnd
```

或者：

```rust
ResourceRangeEnd::SuffixUnbounded
```

### 5. `CrossResource`

普通 end key 不属于起点的资源分片，也不是该资源前缀的字典序后继。

例如：

```text
key       = /registry/pods/
range_end = /registry/secrets/
```

必须：

1. 扫描 Pods；
2. 扫描中间资源；
3. 扫描 Secrets 之前的 key；
4. 最后按完整 key 执行 `[key, range_end)` 过滤。

当前两个资源分片后端通过扫描所有资源再过滤来实现，正确但不是最优路径。

## 三、还需要考虑退化区间

普通非空 `range_end` 还可能出现以下情况。

### `range_end == key`

```text
[key, key)
```

结果为空。

### `range_end < key`

例如：

```text
key       = /registry/secrets/
range_end = /registry/pods/
```

同样应得到空范围，或者在内部接口边界明确拒绝。

当前 Service 没有验证 `range_end > key`，而不同 Backend 对逆序范围可能出现行为差异，特别是：

```rust
OrdMap::range(start..end)
```

因此必须二选一：

- 在 `RangeCommand::try_from` 拒绝普通非空且 `range_end <= key` 的请求；
- 或在统一 State/Backend 边界提前返回空结果。

对于当前 Kubernetes 专用实现，**拒绝更简单，也更不容易让三个 Backend 分叉**。

## 四、Kubernetes 实际需要的范围

基于当前目标子集，主要只有：

| 场景 | key | range_end |
|---|---|---|
| 单对象 Get | 完整对象 key | 空 |
| 完整资源 LIST | 资源前缀 | 资源 prefix-end |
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

- `cur_revision` 是上层在读取开始时固定并委派给 State 的全局已应用 revision；
- `at_revision` 来自 `RangeCommand.revision`，`0` 表示读取 `cur_revision`，正数表示指定历史快照；
- FutureRev 由掌握全局 revision watermark 的上层在调用 State 前校验；
- 一次跨资源 Range 的所有分片必须使用同一个 `cur_revision`。

State 不提供独立的公共 `get`；空 `range_end` 是唯一的单点读取接口。Backend 可以保留私有 `get(key, read_revision)` 作为内部优化，但必须与空 `range_end` 的 Range 语义一致。
