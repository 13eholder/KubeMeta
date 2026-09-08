# ADR-002：以静态分发维护三种 MVCC State 候选后端

## 状态

已接受

## 日期

2026-09-01

## 上下文

Stage 002 需要实现 Kubernetes v1.35.5 使用的 MVCC Get、Range 和单 key 条件写语义，并为后续 Raft 与 multi-Raft 按资源类型拆分状态做准备。

最初计划直接延续当前 `KeyIndex(prefix → suffix → generations)` 与全局 revision store 双树结构。讨论确定：历史 revision 记录直接保存完整 `KeyValue`，这样按 revision 读取和未来 Watch replay 都能直接取得完整事件载荷。

候选布局的差异仍然存在：etcd 使用完整 key 索引与 revision store，PrefixBackend 按资源 prefix 封装索引和版本树，TripleMapBackend 使用单一版本树。它们都遵循同一完整记录契约；PrefixBackend 的资源整体迁移无需依赖全局 revision store。

同时，State 是存储过程边界，不应直接接收 `TxnCommand` 或 `RangeCommand`。Command 是进入 Raft 或查询执行层的确定性意图，应在 apply/query 层转换成协议无关的 key、value、revision 和 option 参数。

完整 `KeyValue` 包含 `key: Bytes`、`value: Option<Bytes>`、`create_revision`、`mod_revision` 和 `version`。`value = None` 是删除墓碑，也是未来 Watch replay 的事件载荷；墓碑可存储、可参与历史定位，但普通 Get/Range 不可见。

`Bytes` 的 clone 是轻量句柄复制，共享底层字节，不复制 key/value 内容。本设计明确选择以重复句柄空间换取读取时直接取得完整 key，避免从 KeyIndex 或 map 路径重建 key。

普通 Get/Range 只返回目标 revision 下 `value = Some(...)` 的可见版本；`keys_only` 保留可见版本的 key 和元数据，并将 value 改为 `Some(Bytes::new())`，绝不使用 `None` 表示 keys-only。删除的 `PutResult` 继续返回 `Applied(None)`，但底层 revision 历史仍保存完整墓碑 `KeyValue`。


## 决定

### 三种候选后端

本 Stage 实现并保持以下三个内部候选：

1. `EtcdBackend`：完整 key `KeyIndex` 与全局 revision store 双树；
2. `PrefixBackend`：`prefix → ResourceState`，每个 `ResourceState` 同时拥有 suffix `KeyIndex` 与 revision store；
3. `TripleMapBackend`：`prefix → suffix → revision_be → KeyValue` 单一版本树。

三种候选都使用同一版本记录：revision 对应的记录直接是完整 `KeyValue`，包含外部完整 key、`Option<Bytes>` value 及 create/mod revision、version。`value = None` 表示可持久保存的 tombstone；普通 Get/Range 过滤 tombstone，`keys_only` 仅把可见记录的 value 改为 `Some(Bytes::new())`。

`Bytes` clone 只复制共享底层字节的轻量句柄。本设计接受重复 key/value 句柄所占的空间，以换取读取时直接取得完整 key；Range 不需要 `result_key` 重建闭包。删除的 `PutResult` 仍为 `Applied(None)`，不改变底层完整 tombstone `KeyValue` 的历史记录。

`PrefixBackend` 不采用“只拆 KeyIndex、value 仍全局”的半分区结构。索引与 revision store 必须封装在同一个 ResourceState 中，保证资源子树可整体迁移。

三种实现是待真实负载验证的候选后端，不是对外承诺的三种产品模式。数据记录形态、墓碑可见性、静态分发和读取转换已在本 ADR 决定；最终选型必须依据 benchmark 和运行数据形成后续 ADR，选定后原则上删除未采用路径。

### 模块布局

使用 Rust 文件式父模块与目录式子模块组合：

```text
mvcc/backend.rs
mvcc/backend/etcd.rs
mvcc/backend/prefix.rs
mvcc/backend/triple_map.rs
```

不创建 `mvcc/backend/mod.rs`。

`backend.rs` 定义统一 Backend trait、协议无关的公共输入/输出类型（`PutOption`/`PutResult`），声明三个子模块并承载共享的 key 路由辅助逻辑。`state.rs` 只承载泛型 State 外观。

### 静态分发

不使用 `Box<dyn Backend>` 或运行时后端 selector。统一外观采用泛型静态分发：

```rust
struct State<B: Backend = PrefixBackend> {
    backend: B,
}
```

生产默认类型暂时选择 `PrefixBackend`；契约测试、差分测试和后续 benchmark 显式实例化三个具体类型。该选择避免虚调用和 trait-object clone 问题，也避免把候选实现泄漏为用户配置。

### State 与 Command 边界

State 对外接口只接收存储参数：

```text
range(key, range_end, cur_revision, RangeOption { at_revision, ... })
put(key, value, write_revision, PutOption)
```

State、Backend、KeyIndex 和 revision store 均不得依赖 Command、proto、tonic 或具体 Raft 类型。未来 TxnCommand 在串行 apply 层转换为一次条件 `State::put`；RangeCommand 在 query 层转换为一次 `State::range`。

`get` 不属于 State 对外能力；空 `range_end` 表示单点读取。具体 Backend 可以保留私有 `get` 作为单点查询优化，但不能形成第二套公开读取语义。


### Revision 与字节边界

- multi-Raft revision 采用全局作用域；串行 apply 层负责分配全局唯一、单调推进的正 `write_revision`，State 和 Backend 将其视为调用前置条件，不负责跨 key 检测重复 revision；
- `cur_revision` 是上层在开始读取时固定并委派给 State 的正全局已应用 revision，State 和 Backend 不自行推导“当前 revision”；
- `RangeOption.at_revision` 来自 `RangeCommand.revision`：`0` 表示读取 `cur_revision`，正数表示读取该历史快照；负数与 FutureRev 均由掌握全局 revision watermark 的读取上层拒绝，State 和 Backend 不重复校验；
- Range 的具体输入范围、正规化位置和单资源约束由 [ADR-003](./ADR-003-backend-range-normalization.md) 补充并收窄；

- TripleMapBackend 把正 i64 revision 编码成 8-byte 大端序，保持字典序与数值序一致；
- 拥有型完整 key/value 与历史记录使用 `Bytes`，clone 只复制共享底层字节的轻量句柄；只读借用使用 `&[u8]`；MVCC 接口不使用 `Vec<u8>` 或 `&Bytes`。

- 三个候选后端检测重复 revision 的局部能力不同：EtcdBackend 的全局 revision store 能检测跨 key 重复，PrefixBackend 只能在单资源内检测，TripleMapBackend 只能检测单 key 历史内重复。这些检查用于尽早暴露局部错误，不构成全局 revision 分配机制。


### Kubernetes key 与资源拆分边界

Kubernetes v1.35.5 的通用 registry 明确规定 `KeyRootFunc` 不带尾斜杠；进入 etcd3 存储时，`storage.PrepareKey` 会为 recursive LIST/WATCH 补上尾斜杠，单对象操作则使用带资源名和对象名的完整 key。因此本系统实际接收的存储 key 是完整对象 key，或以 `/` 结尾的资源/命名空间范围前缀；`/registry`、`/registryX` 不属于 Kubernetes 产生的存储 key。本轮保留只面向该已验证子集的 `split_key` 行为。

- Kubernetes registry key 约束：<https://github.com/kubernetes/kubernetes/blob/v1.35.5/staging/src/k8s.io/apiserver/pkg/registry/generic/registry/store.go#L121-L129>
- recursive key 补尾斜杠：<https://github.com/kubernetes/kubernetes/blob/v1.35.5/staging/src/k8s.io/apiserver/pkg/storage/interfaces.go#L395-L422>
- etcd3 最终 key 拼接：<https://github.com/kubernetes/kubernetes/blob/v1.35.5/staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go#L1110-L1119>

`State::split_resource` 只接受 `split_key` 产生的非空 canonical 资源前缀，且必须以 `/` 结尾；State 在进入 Backend 前统一验证该前置条件。Backend 无需为 `/registry/pods`、空字节串等非规范迁移输入定义行为。

### 统一语义与验证


三个后端必须通过同一套泛型行为契约测试，并对确定性操作序列进行差分比较。统一语义包括：

- 条件创建、更新、删除和 compare 失败；
- latest/historical Get；
- tombstone 空档与重建 generation；
- 经 Backend 默认入口正规化的 Kubernetes 单资源完整 key 半开区间 Range；
- 普通 Get/Range 过滤 `value = None` 的墓碑；
- `keys_only` 对可见记录返回 `Some(Bytes::new())`，而非 `None`；
- limit、count、more、count-only、keys-only；
- 资源 prefix LIST、namespace 范围、续页与资源拆分前后状态；
- 删除返回 `Applied(None)`，同时保留完整墓碑 `KeyValue` 历史。

既有 `test_index_lifecycle`、`test_key_split`、相关断言、注释和 TODO 只能随职责迁移，不能删除或由新测试替代。

## 考虑的替代方案

### 立即选择 etcd 双树

优点：数据模型成熟，按 key 查询和按 revision 回放都有自然索引，后续 Watch 设计风险较低。

拒绝原因：完整 key 双树的资源拆分需要扫描和重建；当前没有证据证明双树重复、generation 和 snapshot clone 成本适合 Kubernetes 资源分片场景。

### 立即选择 Prefix 双树

优点：兼顾按 key、按 revision 查询和资源子树迁移，是当前代码最接近的布局。

拒绝原因：每个资源维护两棵持久树，写入路径复制和元数据重复成本尚未测量；不能在缺少真实数据时宣布优于单一版本树。

### 立即选择 TripleMap

优点：单一事实来源，没有 KeyIndex/revision store 双写和 generation 状态，资源拆分直接。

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
- 三种后端都能直接取得完整 Watch 事件载荷而无需重建 key；EtcdBackend 有全局 revision 顺序，PrefixBackend 有资源内 revision 顺序，TripleMapBackend 的跨 key 回放仍需扫描归并或未来增加可重建派生索引。
- 本轮不提供运行时切换配置；默认后端只是编译期选择，不代表最终选型。
- 获得代表性负载后必须比较 Get/Range、热 key、clone、split、snapshot、compaction 和 Watch replay，并用后续 ADR 记录最终选择。
- 最终选型后继续永久维护三个产品后端必须有新的数据和显式决策，否则删除落选实现。