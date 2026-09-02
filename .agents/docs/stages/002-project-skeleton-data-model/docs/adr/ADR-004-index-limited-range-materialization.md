# ADR-004：在索引阶段限量物化 Range 结果并过滤墓碑

## 状态

已接受

## 日期

2026-09-01

## 上下文

ADR-003 已将三个候选 Backend 的 Range 收敛为单资源、有序扫描，但当前读取路径仍先收集范围内全部可见索引和完整 `KeyValue`，最后才在 `finish_range` 中按 `RangeOption.limit` 截断。对于包含大量对象的资源 LIST，这会产生与完整范围大小成正比的索引 key clone、revision 查找、`KeyValue` clone 和临时 `Vec` 空间，即使调用方只请求很小的一页。

当前 `KeyIndex::range` 返回 `Vec<(Bytes, IndexRecord)>`。revision 历史已经直接保存完整外部 `KeyValue`，DualTree 取值只使用 `IndexRecord.mod_revision`，因此返回并 clone index key 没有用途。

墓碑过滤也存在重复。`KeyHistory::lookup` 已根据目标 revision 排除已关闭 Generation 的 tombstone，但 DualTree 在 RevisionValueStore 取值后仍以 `value.is_some()` 再次过滤。这会把“可见索引错误地指向墓碑”静默解释为对象不存在，掩盖 KeyIndex 与 revision store 的内部不一致。TripleMap 没有独立 KeyIndex，也需要在选择目标 revision 的历史条目时完成墓碑过滤，而不是在结果收尾阶段处理。

同时，现有 Range 契约要求 `RangeResult.count` 是 limit 截断前的完整可见数量，`more` 表示完整数量大于实际返回数量。仅扫描 `limit + 1` 条虽能判断 `more`，却无法得到精确 `count`。

## 决定

### 保留精确 count，限制索引收集和 value 物化

范围扫描继续遍历目标区间内全部索引，以目标 revision 判断每个 key 是否可见并计算精确 `count`；只保存前 `limit` 个可见 revision。`limit == 0` 表示不限制，保存全部可见 revision。

内部扫描结果表达为：

```rust
struct IndexRangeResult {
    mod_revisions: Vec<i64>,
    count: usize,
}
```

KeyIndex 在一次有序遍历中完成：

1. 调用 `KeyHistory::lookup(at_revision)` 判断目标 revision 下的可见性；
2. `lookup` 返回 `None` 时跳过不存在或已被墓碑关闭的 key；
3. 每遇到一个可见索引就递增完整 `count`；
4. 仅在 `limit == 0` 或已收集数量小于 `limit` 时保存 `mod_revision`。

DualTree 随后只为保存的 revision 查询和 clone 完整 `KeyValue`。由于 revision store 已保存完整 key，不再从 KeyIndex 返回或 clone candidate key，也不需要返回完整 `IndexRecord`。

### 墓碑可见性由索引或历史选择阶段决定

DualTree 以 KeyIndex 为普通读取可见性的唯一来源：

- tombstone `KeyValue { value: None }` 继续保存在 RevisionValueStore，供历史保存、拆分和未来 Watch replay 使用；
- `KeyHistory::lookup` 永远不为普通读取返回 tombstone revision；
- RevisionValueStore 取值阶段删除 `value.is_some()` 过滤；
- 可见索引缺少对应 value 或指向 tombstone 都属于内部不变量破坏，必须通过 `expect`/断言暴露，不能静默返回缺失。

TripleMap 在 `entry_at` 之上提供统一的可见普通记录选择，先按目标 revision 选择历史条目，再排除 `value = None`。范围计数和限量收集都只消费该可见结果，避免 count 与 values 使用两套墓碑判断。

### count-only 与普通 Range 分离

`count_only` 由各 Backend 在物化 value 前处理：遍历完整索引或历史范围得到精确数量，返回空 `kvs` 和 `more = false`。`finish_range` 不再重复判断 `count_only`。

普通 Range 的扫描阶段已经应用 limit，`finish_range` 接收受限 `values` 和完整 `count`：

```rust
finish_range(values, count, option)
```

它不再截断 `Vec`，只负责：

- `more = count > values.len()`；
- `keys_only` 将返回记录的 value 改为 `Some(Bytes::new())`；
- 组装 `RangeResult`。

点查询最多产生一个可见结果；`limit == 0` 或任意正 limit 都不会产生 `more`。

### 三后端保持同一可观察契约

- EtcdBackend：在完整 key 的 KeyIndex 范围内完整计数，限量保存 revision；
- PrefixBackend：在唯一 resource 的 suffix KeyIndex 范围内执行相同逻辑；
- TripleMapBackend：在唯一 resource tree 中完整遍历并判断历史可见性，只 clone 前 `limit` 个普通 `KeyValue`；
- 三者都返回 limit 截断前的精确 `count`、最多 limit 条 `kvs` 和准确的 `more`。

### 测试固定边界

契约测试必须使用“完整数量大于 `limit + 1`”的输入，避免把只扫描 `limit + 1` 误认为精确计数。至少覆盖：

1. 五个可见 key、`limit = 2`：返回两个、`count = 5`、`more = true`；
2. 五个 key 中删除两个、`limit = 2`：返回前两个普通 key、`count = 3`、`more = true`；
3. 在删除前的历史 revision 读取同一范围：墓碑尚不可见，恢复当时的完整 count 和顺序；
4. `count_only + limit`：忽略 limit，返回完整 count、空 `kvs`、`more = false`；
5. `limit = 0`：返回全部可见值，`count == kvs.len()`、`more = false`。

## 考虑的替代方案

### 保留全量 values 后在 finish_range 截断

优点：实现简单，`finish_range` 可独立计算 count 和 more。

拒绝原因：小分页仍为整个资源范围 clone 索引 key、查询 revision store、clone 完整 `KeyValue` 并分配全量 Vec，limit 没有约束主要资源开销。

### 扫描 limit + 1 后立即停止

优点：扫描、可见性判断和 value 物化都限制在 O(limit)，能通过额外一条记录判断 more。

拒绝原因：只能证明完整数量至少为 `limit + 1`，不能维持当前精确 count 契约；`count_only` 仍需完整扫描。

### 先 count 再执行一次限量扫描

优点：实现边界清晰，能同时得到精确 count 和有限 values。

拒绝原因：相同索引范围和历史可见性被判断两次。一次完整遍历中计数并限量保存 revision 更直接。

### 为每个范围维护聚合计数

优点：理论上可以同时做到亚线性计数和限量读取。

拒绝原因：任意历史 revision、删除、重建和资源拆分需要版本化的顺序统计结构，显著扩大当前三个候选数据布局的实现与验证成本。Stage 002 尚无代表性负载证明这种复杂度必要。

## 后果

- 有 limit 的普通 Range 仍需 O(N) 扫描索引并判断历史可见性，以维持精确 count。
- candidate key、mod revision 列表和完整 `KeyValue` 的临时空间从 O(N) 降为 O(limit)；RevisionValueStore 查询和 `KeyValue` clone 也降为 O(limit)。
- `KeyIndex::range` 不再返回无用的 candidate key 和完整 `IndexRecord`，其返回值同时携带精确 count。
- tombstone 只在索引/历史可见性阶段过滤；value 阶段把指向墓碑视为内部不变量错误。
- `finish_range` 不再负责 count-only 或 limit 截断，避免已经发生全量物化后再做表面裁剪。
- 三个候选后端必须通过相同的 limit、count、more、tombstone 和历史 revision 差分测试。

## 关联决策与依据

- [ADR-002：以静态分发维护三种 MVCC State 候选后端](./ADR-002-mvcc-state-backend-candidates.md)
- [ADR-003：在 Backend 默认 Range 入口统一正规化单资源范围](./ADR-003-backend-range-normalization.md)
- etcd v3.6.5 `treeIndex.Revisions`：限量保存 revision，同时继续统计不受 limit 影响的 total：<https://github.com/etcd-io/etcd/blob/v3.6.5/server/storage/mvcc/index.go#L109-L132>
- etcd v3.6.5 Range 读取：只为受限 revisions 查询完整 value，并将 total 写入 RangeResult：<https://github.com/etcd-io/etcd/blob/v3.6.5/server/storage/mvcc/kvstore_txn.go#L72-L131>
