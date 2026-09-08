# ADR-003：在 Backend 默认 Range 入口统一正规化单资源范围

## 状态

已被 [ADR-011](../../../003-fake-raft-facade/docs/adr/ADR-011-validate-range-at-command-boundary.md) 取代：Range 正则化职责从 `Backend::range` 默认入口迁至 `RangeRequest → RangeCommand` 边界，借用型 `NormalizedRange` 由 owned `ValidatedRange` 替代，非法范围在 Command 边界返回 `RangeError` 而非内部断言。本 ADR 归纳的五种已验证 Kubernetes 调用形态与单资源语义子集继续有效，由 `ValidatedRange::new` 实现。

## 日期

2026-09-01

## 上下文

Stage 002 的 `Backend::range` 接收原始 `key`、`range_end`、`cur_revision` 和 `RangeOption`。空 `range_end` 表示单点读取，非空 `range_end` 表示半开区间。当前三个候选后端分别解释这些原始参数：EtcdBackend 使用完整 key 范围，PrefixBackend 和 TripleMapBackend 还需判断资源 prefix、suffix 上界以及是否跨资源。

现有实现为了支持任意完整 key 区间，引入了跨资源分类、全资源扫描、扫描后按完整 key 二次过滤和排序。该能力超过本系统唯一上层 Kubernetes v1.35.5 的实际需求，也使同一个范围约束分散在多个后端中。部分既有测试将跨资源区间当作统一成功契约，与已经验证的 Kubernetes 调用约束不符。

Kubernetes v1.35.5 在本系统中的 Range 使用模式已经验证，可归纳为：

1. 空 `range_end` 的单点读取；
2. `[/registry/pods, /registry/podt)` 这类不带尾 `/` 的资源范围；
3. `[/registry/pods/, /registry/pods0)` 这类带尾 `/` 的资源范围；
4. `[lastKey + \0, resource-prefix-end)` 这类资源内续页；
5. `[namespace-prefix, namespace-prefix-end)` 这类 namespace 内范围。

这些模式都能归一为单个 canonical resource 下的点查询或 suffix 半开区间。系统不需要支持跨资源 Range、etcd `[0]` 全 keyspace 哨兵或非 registry 范围查询。

ADR-002 已决定 State 只接收协议无关的存储参数，不直接依赖 `RangeCommand`，并以同一个 Backend trait 维护三个候选后端。本 ADR 补充并收窄 ADR-002 的 Range 输入契约，不取代其数据布局、完整 `KeyValue` 历史记录或静态分发决策。

## 决定

### 保持 State 调用接口简单

正规化不在 Command 转换层或 query 执行层显式进行。`RangeCommand` 继续保存协议转换后的原始确定性参数；调用方继续以原始借用参数调用 State：

```text
State::range(key, range_end, cur_revision, RangeOption)
```

State 直接委派 `Backend::range`。读取上层负责保证 revision 输入满足前置条件；调用方不需要构造 MVCC 专用范围类型，也不在 Command 与 State 之间增加一次显式转换。

### Backend::range 是统一默认入口

`Backend::range` 由各后端必须重复实现的方法改为 trait 默认方法。默认方法负责：

1. 在一次 Range 调用开始时将原始 `key`、`range_end` 正规化；
2. 当 `RangeOption.at_revision == 0` 时选择 `cur_revision`，否则选择指定历史 revision；
3. 将已正规化范围和 effective revision 交给具体后端的 `range_normalized` 实现。

接口形态为：

```rust
trait Backend {
    fn range(
        &self,
        key: &[u8],
        range_end: &[u8],
        cur_revision: i64,
        option: RangeOption,
    ) -> RangeResult {
        // 统一正规化、选择 effective revision，再调用 range_normalized。
    }

    fn range_normalized(
        &self,
        range: NormalizedRange<'_>,
        at_revision: i64,
        option: RangeOption,
    ) -> RangeResult;
}
```

三个具体后端只能在 `range_normalized` 中处理已满足单资源约束的范围，不再分别解释原始 `range_end`。

读取上层保证 `cur_revision > 0`，并保证 `RangeOption.at_revision` 为 `0` 或有效的正历史 revision；FutureRev 也由掌握全局 watermark 的上层拒绝。State、Backend 和 `effective_revision` 不重复断言 revision 非负或 effective revision 非零，也不为 `cur_revision == 0` 定义空结果分支。该约束与写路径由串行 apply 层提供合法正 `write_revision` 的职责划分一致。

### 使用借用型内部范围

默认入口拿到的是 `&[u8]`，从切片重新构造拥有型 `Bytes` 会复制内容。因此正规化结果使用仅在本次 Backend 调用期间存在的借用型内部结构：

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

- `full` 供 EtcdBackend 在完整 key 空间读取；
- `resource` 供 PrefixBackend 和 TripleMapBackend 定位唯一资源树；
- `local` 供 PrefixBackend 和 TripleMapBackend 在 suffix 空间读取；
- `KeyRange::Point` 明确表示单点读取；
- `KeyRange::Interval { end: None }` 仅表示当前资源内无上界，不再用空字节同时表达单点和无界范围。

除不带尾 `/` 的资源根外，三个字段都借用原输入，不分配。对于 `[/registry/pods, /registry/podt)`，正规化器只分配一次 `/registry/pods/` canonical resource prefix，因此 `resource` 使用 `Cow<[u8]>`。

### 接受单资源语义子集

正规化器不逐一硬编码五种调用模板，而接受它们共同构成的单资源语义子集：

- 空 `range_end` 正规化为完整 key 和资源内 suffix 的单点读取；
- 不带尾 `/` 的 canonical resource root 配合其 prefix-end，正规化为该资源内从空 suffix 开始的无界范围；
- 带 canonical resource prefix 的起点配合 resource prefix-end，正规化为从起始 suffix 开始的资源内无界范围；
- `range_end` 与起点属于同一 canonical resource 时，正规化为资源内有界 suffix 范围。

以下输入属于 Backend 内部调用契约违例，使用断言立即拒绝：

- 空 key；
- 非空 `range_end` 不大于 key；
- 跨资源范围；
- etcd `[0]` 全 keyspace 范围；
- 非 registry 范围读取；
- 无法归属 canonical resource 的范围读取。

不返回空结果掩盖契约错误，也不为内部约束引入 `RangeError`、`Result<RangeResult, _>` 或 `tonic::Status`。本决定依赖“唯一上层是 Kubernetes v1.35.5，且 Range 调用模式已经验证”的项目约束；未来若允许不受信任的通用 etcd 客户端直接访问，必须在暴露前另行决定可恢复的请求错误边界，不能沿用 panic 作为外部协议行为。

### 后端只选择对应视图

- EtcdBackend 只读取 `NormalizedRange.full`；
- PrefixBackend 和 TripleMapBackend 只读取 `NormalizedRange.resource` 对应的单棵资源树，并在其中读取 `NormalizedRange.local`；
- 具体后端不再拥有跨资源回退路径。

单个 `OrdMap` 的迭代顺序已经是目标 key 顺序。固定 resource 下 suffix 的字典序与完整 key 的字典序一致，因此结果收尾阶段不再按完整 key 二次过滤或排序，只处理 `count`、`count_only`、`limit`、`more` 和 `keys_only`。

KeyIndex 不依赖 Backend 内部的 `KeyRange` 类型。其范围接口使用显式可选上界：`Some(end)` 表示有界范围，`None` 表示无界范围；点查询继续使用 `lookup`。这样保持 `Backend -> KeyIndex` 的单向依赖。

### 修正测试契约

既有跨资源成功用例 `[/registry/pods/, /registry/secrets0)` 不再属于三后端统一行为契约，应改为 Backend 默认 Range 入口拒绝该输入的契约测试。

正规化测试必须覆盖五种已验证的 Kubernetes 形态，以及 built-in、CRD、namespace 和分页边界；同时覆盖空 key、逆序或空区间、跨资源、`[0]` 和非 registry 范围的拒绝。三后端差分测试只能使用正规化后合法的单资源输入，并补充当前缺失的不带尾 `/` 的资源范围。

## 考虑的替代方案

### 在 Command 或 query 层构造 NormalizedRange

优点：State 和 Backend 从类型上只能接收合法范围，非法请求可以自然映射为领域错误或 `INVALID_ARGUMENT`。

拒绝原因：这会把 MVCC 范围表示带到调用层，增加 `RangeCommand` 到 State 之间的显式转换和错误传递；当前唯一上层的调用形态已经验证，额外边界没有带来对应收益。Backend 默认入口可以在不扩大外部接口的前提下提供同样的后端内部约束。

### 在 State::range 内正规化

优点：三个后端同样只接收统一参数，且正规化发生在状态外观边界。

拒绝原因：Backend trait 自身仍无法保证直接调用者遵守同一规则，effective revision 也仍可能在后端重复解析。将 `range` 设为 Backend 默认方法能把所有候选后端必须共享的入口行为收敛到同一处，同时保持 State 的委派逻辑简单。

### 由三个 Backend 分别解释原始范围

优点：不增加内部正规化类型，每个后端可按自身布局优化。

拒绝原因：资源边界、prefix-end、单点哨兵和 revision 解析会继续重复，三个实现容易产生语义漂移，也迫使通用结果收尾逻辑二次过滤和排序。

### 保留跨资源扫描作为通用 etcd 兼容能力

优点：支持更大的 etcd Range 子集，EtcdBackend 可以自然执行完整 key 区间，PrefixBackend 和 TripleMapBackend 也可通过扫描全部资源模拟。

拒绝原因：Kubernetes v1.35.5 不需要该能力。它使分区后端的 Range 成本从单资源扫描退化为全资源扫描，并使测试维护一个项目明确不支持的行为。

### 将正规化结果保存为拥有型 Bytes

优点：没有生命周期参数，多个字段可以通过 `Bytes::slice` 共享底层空间。

拒绝原因：当前 Backend 接口使用只读 `&[u8]`，无法从任意切片无复制恢复其原始 `Bytes` handle。为一次同步调用复制完整 key 和 range_end 没有收益；借用型表示只在不带尾 `/` 的资源根场景分配 canonical prefix。

## 后果

- State 和所有现有调用方继续使用简单的原始 `key/range_end` 接口，不新增命令层转换。
- Backend trait 拥有唯一的 Range 正规化和 effective revision 选择入口，三个候选实现只负责数据布局相关读取；revision 合法性由读取上层保证，不在 State 或 Backend 重复校验。
- PrefixBackend 和 TripleMapBackend 的一次 Range 最多访问一个资源树，不再扫描或归并多个资源。
- 可以删除跨资源分类、全资源扫描、扫描后 key 过滤、重新排序及相关辅助方法。
- 单点、有界范围和资源内无界范围在内部类型中不再共享空字节哨兵。
- 不带尾 `/` 的资源范围每次调用产生一次 canonical prefix 小分配；其他已验证形态只借用原始字节。
- 非法范围触发内部断言而非可恢复错误；该行为不得作为通用 etcd 服务能力对外承诺。
- 既有跨资源成功测试必须移除或改为拒绝测试；最终三后端行为契约只覆盖 Kubernetes 单资源语义子集。

## 关联决策与依据

- [ADR-002：以静态分发维护三种 MVCC State 候选后端](./ADR-002-mvcc-state-backend-candidates.md)
- Kubernetes registry key 约束：<https://github.com/kubernetes/kubernetes/blob/v1.35.5/staging/src/k8s.io/apiserver/pkg/registry/generic/registry/store.go#L121-L129>
- Kubernetes recursive key 补尾斜杠：<https://github.com/kubernetes/kubernetes/blob/v1.35.5/staging/src/k8s.io/apiserver/pkg/storage/interfaces.go#L395-L422>
- Kubernetes etcd3 最终 key 拼接：<https://github.com/kubernetes/kubernetes/blob/v1.35.5/staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go#L1110-L1119>
