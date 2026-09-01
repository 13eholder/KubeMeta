# ADR-002：以静态分发维护三种 MVCC State 候选后端

## 状态

已接受

## 日期

2026-09-01

## 上下文

Stage 002 需要实现 Kubernetes v1.35.5 使用的 MVCC Get、Range 和单 key 条件写语义，并为后续 Raft 与 multi-Raft 按资源类型拆分状态做准备。

最初计划直接延续当前 `KeyIndex(prefix → suffix → generations)` 与全局 `revision → value` 双树结构。讨论发现该方案存在两类未验证假设：

1. etcd 使用完整 key 索引与 revision backend，兼顾按 key 查询和按 revision 回放，但该布局包含历史演进因素，不应在没有真实负载数据时直接视为最优；
2. 按资源 prefix 拆分 KeyIndex 虽能快速定位子树，但如果 revision-value 仍是全局 map，迁移资源时仍需扫描和重建 value，不能完整发挥资源分片优势。

另一候选是单一 `prefix → suffix → revision → value` 版本树。它消除双树重复和 generation 状态，但未来按 revision 回放 Watch 可能需要扫描或派生索引。当前没有代表性 Kubernetes 负载、长版本链、Watch replay、ArcSwap clone 和 snapshot 迁移数据，无法用事实排除任一方案。

同时，State 是存储过程边界，不应直接接收 `TxnCommand` 或 `RangeCommand`。Command 是进入 Raft 或查询执行层的确定性意图，应在 apply/query 层转换成协议无关的 key、value、revision 和 option 参数。

## 决定

### 三种候选后端

本 Stage 实现并保持以下三个内部候选：

1. `EtcdBackend`：完整 key KeyIndex 与全局 revision-value 双树；
2. `PrefixBackend`：`prefix → ResourceState`，每个 ResourceState 同时拥有 suffix KeyIndex 与 revision-value store；
3. `TripleMapBackend`：`prefix → suffix → revision_be → value` 单一版本树。

`PrefixBackend` 不采用“只拆 KeyIndex、value 仍全局”的半分区结构。索引与 value 必须封装在同一个 ResourceState 中，保证资源子树可整体迁移。

三种实现是待真实负载验证的候选后端，不是对外承诺的三种产品模式。最终选型必须依据 benchmark 和运行数据形成后续 ADR；选定后原则上删除未采用路径。

### 模块布局

使用 Rust 文件式父模块与目录式子模块组合：

```text
mvcc/backend.rs
mvcc/backend/etcd.rs
mvcc/backend/prefix.rs
mvcc/backend/triple_map.rs
```

不创建 `mvcc/backend/mod.rs`。

`backend.rs` 定义统一 Backend trait、声明三个子模块并承载共享的 key 路由辅助逻辑。`state.rs` 定义协议无关的公共输入/输出类型和泛型 State 外观。

### 静态分发

不使用 `Box<dyn Backend>` 或运行时后端 selector。统一外观采用泛型静态分发：

```rust
struct State<B: Backend = PrefixBackend> {
    backend: B,
}
```

生产默认类型暂时选择 `PrefixBackend`；契约测试、差分测试和后续 benchmark 显式实例化三个具体类型。该选择避免虚调用和 trait-object clone 问题，也避免把候选实现泄漏为用户配置。

### State 与 Command 边界

State 接口只接收存储参数：

```text
get(key, at_revision)
range(key, range_end, at_revision, RangeOption)
put(key, value, write_revision, PutOption)
```

State、Backend、KeyIndex 和 revision-value store 均不得依赖 Command、proto、tonic 或具体 Raft 类型。未来 TxnCommand 在串行 apply 层转换为一次条件 `State::put`；RangeCommand 在 query 层转换为一次 `State::range`。

### Revision 与字节边界

- multi-Raft revision 采用全局作用域；State 不负责 revision 分配或 FutureRev 校验；
- `revision = 0` 只表示读取最新值，不作为版本写入；
- TripleMapBackend 把正 i64 revision 编码成 8-byte 大端序，保持字典序与数值序一致；
- 拥有型 key/value 使用 `Bytes`，只读借用使用 `&[u8]`；MVCC 接口不使用 `Vec<u8>` 或 `&Bytes`。

### 统一语义与验证

三个后端必须通过同一套泛型行为契约测试，并对确定性操作序列进行差分比较。统一语义包括：

- 条件创建、更新、删除和 compare 失败；
- latest/historical Get；
- tombstone 空档与重建 generation；
- 完整 key 字节序的半开区间 Range；
- limit、count、more、count-only、keys-only；
- 资源 prefix LIST、续页与资源拆分前后状态。

既有 `test_index_lifecycle`、`test_key_split`、相关断言、注释和 TODO 只能随职责迁移，不能删除或由新测试替代。

## 考虑的替代方案

### 立即选择 etcd 双树

优点：数据模型成熟，按 key 查询和按 revision 回放都有自然索引，后续 Watch 设计风险较低。

拒绝原因：完整 key 双树的资源拆分需要扫描和重建；当前没有证据证明双树重复、generation 和 snapshot clone 成本适合 Kubernetes 资源分片场景。

### 立即选择 Prefix 双树

优点：兼顾按 key、按 revision 查询和资源子树迁移，是当前代码最接近的布局。

拒绝原因：每个资源维护两棵持久树，写入路径复制和元数据重复成本尚未测量；不能在缺少真实数据时宣布优于单一版本树。

### 立即选择 TripleMap

优点：单一事实来源，没有 KeyIndex/revision-value 双写和 generation 状态，资源拆分直接。

拒绝原因：未来 Watch 按 revision 回放缺少自然顺序；大量小 revision map、长历史链和 compaction 成本尚未测量。

### 使用动态分发和运行时配置

优点：同一个二进制可按配置切换后端，实验方便。

拒绝原因：引入虚调用、trait-object clone/快照复杂度和永久配置契约；候选后端是内部选型实验，不应成为外部产品模式。

### 只实现一个后端，后续再重写

优点：当前代码最少。

拒绝原因：三种布局的关键差异位于数据结构和资源拆分路径，后补实现难以共享同一时点的契约与负载，容易把既有实现误当基准事实。

## 后果

- MVCC 模块增加三个后端文件和统一泛型契约，当前实现与测试规模上升。
- 每项当前统一行为都必须由三个后端实现，差分测试成为阻止语义漂移的质量门禁。
- `PrefixBackend` 和 `TripleMapBackend` 可按资源外层子树进行逻辑拆分；`EtcdBackend` 提供扫描式基线。
- 本轮不实现 Watch/Compaction，但其未来访问模式必须纳入最终选型 benchmark。
- 本轮不提供运行时切换配置；默认后端只是编译期选择，不代表最终选型。
- 获得代表性负载后必须比较 Get/Range、热 key、clone、split、snapshot、compaction 和 Watch replay，并用后续 ADR 记录最终选择。
- 最终选型后继续永久维护三个产品后端必须有新的数据和显式决策，否则删除落选实现。