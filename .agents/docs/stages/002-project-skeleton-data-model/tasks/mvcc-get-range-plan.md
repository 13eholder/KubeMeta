# MVCC 三后端 Get/Range 实现计划

## 1. 目标

完成内存 MVCC 的单点 Get、范围 Range、条件 Put/Delete 与资源类型拆分能力，并以统一的静态分发接口维护三种候选状态后端：

1. 不按资源前缀拆分的 etcd 双树后端；
2. 按资源前缀拆分的双树后端；
3. `prefix → suffix → revision → KeyValue` 三重有序映射后端。

三种后端共享同一已决定的数据契约：每个 revision 直接存储完整 `KeyValue`，包含完整外部 key、`Option<Bytes>` value 与 create/mod revision、version；`None` 是可存储的删除墓碑和未来 Watch replay 事件载荷。本轮不提前选择最终后端胜者。三种后端共享同一行为契约、契约测试和差分测试；待取得真实 Kubernetes 工作负载、快照与资源迁移数据后再基准测试并形成选型 ADR。State 不接收 Command，Command 只在未来的 query/apply 层转换为 `key + value + revision + option` 存储参数。

## 2. 已确认边界

- 上层唯一应用是 Kubernetes v1.35.5，行为对标 etcd v3.6.5 的实际 API 子集。
- Range 只实现现有 `RangeCommand` 已保留的 `key`、`range_end`、`limit`、`revision`、`count_only`、`keys_only`。
- State 接口不依赖 `RangeCommand`、`TxnCommand`、proto、tonic 或 Raft 类型。
- 拥有型 key/value 与历史记录中的完整 key 使用 `Bytes`；clone 只是共享底层字节的轻量句柄。本设计接受重复句柄空间，以换取读取时不重建 key；只读借用参数使用 `&[u8]`，不使用 `Vec<u8>` 或 `&Bytes`。
- `cur_revision > 0` 由读取上层保证并在一次读取开始时固定后委派给 State；`RangeOption.at_revision = 0` 表示读取 `cur_revision`，正数表示历史快照。负 revision 与 FutureRev 均由掌握全局 revision watermark 的上层拒绝，State、Backend 和 `effective_revision` 不重复校验。
- multi-Raft 使用全局 revision；串行 apply 层负责分配全局唯一、单调推进的正 write revision，State 和 Backend 只消费上层委派的 revision，不自行推导当前值，也不负责跨 key 检测重复 revision。
- 每个受支持的写事务最多修改一个 key，删除使用 `value = None` 表达 tombstone；删除的 `PutResult` 仍为 `Applied(None)`，底层历史保留完整墓碑 `KeyValue`。
- 普通 Get/Range 只返回 `value = Some(...)` 的可见版本并过滤墓碑；`keys_only` 将可见版本的 value 改为 `Some(empty Bytes)`，不使用 `None`。
- 本轮不实现 tonic handler、Raft proposal/ReadIndex、全局 revision sequencer、ArcSwap、Watch、Compaction、持久化、迁移 fencing 或物理 snapshot 传输。
- 不使用动态分发；不引入 `Box<dyn Backend>`。实现和测试使用泛型静态分发或 `impl Backend`。
- 保留既有注释、TODO 和测试。职责迁移时只移动并按新 API 调整，不删除或用新测试替代 `test_index_lifecycle`、`test_key_split`。

## 3. 模块布局

采用文件式父模块和目录式子模块组合，不创建 `backend/mod.rs`：

```text
server/src/mvcc.rs
server/src/mvcc/state.rs
server/src/mvcc/backend.rs
server/src/mvcc/backend/etcd.rs
server/src/mvcc/backend/prefix.rs
server/src/mvcc/backend/triple_map.rs
server/src/mvcc/key_index.rs
server/src/mvcc/revision_value.rs
```

- `state.rs`：统一输入、结果和 option 类型；泛型 `State<B>` 外观。
- `backend.rs`：声明三个子模块、定义私有/`pub(crate)` Backend 契约、共享 key 拆分与范围归一化逻辑。
- `backend/etcd.rs`：完整 key 双树后端。
- `backend/prefix.rs`：资源 prefix 到双树资源状态的映射。
- `backend/triple_map.rs`：prefix/suffix/revision 三重映射后端。
- `key_index.rs`：仅供双树后端复用的完整组件 key 历史索引；组件 key 在 etcd 后端是完整 key，在 prefix 后端是 suffix。
- `revision_value.rs`：定义共享的完整历史 `KeyValue` 记录与 revision store；revision 记录不省略外部 key。

## 4. 统一接口

### 4.1 静态分发外观

```rust
pub(crate) trait Backend: Clone + Default {
    fn range(
        &self,
        key: &[u8],
        range_end: &[u8],
        cur_revision: i64,
        option: RangeOption,
    ) -> RangeResult {
        // 正规化单资源范围，选择 effective revision，再委派。
    }
    fn range_normalized(
        &self,
        range: NormalizedRange<'_>,
        at_revision: i64,
        option: RangeOption,
    ) -> RangeResult;
    fn put(
        &mut self,
        key: Bytes,
        value: Option<Bytes>,
        write_revision: i64,
        option: PutOption,
    ) -> PutResult;
    fn split_resource(&mut self, prefix: &[u8]) -> Option<Self>;
}

pub(crate) struct State<B: Backend = PrefixBackend> {
    backend: B,
}
```

`State<B>` 不解释 Command，不包含基于后端类型的条件分支；它接收上层固定的正 `cur_revision`，并将原始 Range 存储参数委托给 B。`Backend::range` 默认方法统一正规化、选择 effective revision 并调用 `range_normalized`。默认类型参数选择当前代码最接近的 `PrefixBackend`，但契约测试和差分测试显式实例化三种后端。

`get` 不作为 State 或 Backend trait 的对外能力。单点读取统一表示为 `range_end` 为空；Backend MAY 使用私有 `get` 辅助函数优化该路径。`NormalizedRange` 是 Backend 内部借用型约束，包含 full、resource 和 local 三个视图；除无尾 `/` 的资源根需要合成 canonical prefix 外不分配。

### 4.2 公共语义类型

- `PutOption` 使用 `IfModRevision(i64)` / `IfVersion(i64)` 枚举，类型上排除同时设置、未设置和零值含混。
- `RangeOption` 保存来自 `RangeCommand` 的 `at_revision`、`limit`、`count_only`、`keys_only`；`cur_revision` 是执行上下文，不属于请求 option。
- `KeyValue` 使用拥有型 `Bytes` 封装完整 key、`Option<Bytes>` value 与 create/mod/version 元数据；`Bytes` clone 仅复制共享底层字节的轻量句柄。
- `PutResult` 区分 `Applied` 和 `CompareFailed`，两者均可携带操作时观察到的当前 KV；删除的 `Applied` 继续携带 `None`，但历史 tombstone 仍保存完整 `KeyValue`；compare 失败不修改状态。
- `RangeResult` 保存 `kvs`、limit 前总数 `count` 与 `more`；普通读取结果不包含 tombstone。

## 5. 三种后端

### 5.1 EtcdBackend：完整 key 双树

```text
KeyIndex:           full_key → generations/revisions
RevisionValueStore: revision → full KeyValue
```

- `KeyIndex` 负责按完整 key 定位历史 revision，`RevisionValueStore` 直接保存完整外部 key 和 `Option<Bytes>` value。
- Get/Range 先从 KeyIndex 定位 revision，再从 RevisionValueStore 取得完整 `KeyValue`；读取不需要 `result_key` 重建闭包。
- 普通 Get/Range 过滤 `value = None` 的墓碑；`keys_only` 对可见版本返回 `Some(empty Bytes)`。
- `split_resource` 扫描匹配 prefix 的完整 key，迁移相应历史 revision 与完整 `KeyValue`；这是需要测量的基线成本。
- revision tree 保留未来按 revision 回放的自然顺序；未来 Watch 直接使用其中的完整记录，本轮不实现 Watch。

### 5.2 PrefixBackend：资源分区双树

```text
prefix → ResourceState {
    KeyIndex:           suffix → generations/revisions,
    RevisionValueStore: revision → full KeyValue,
}
```

- prefix 和 suffix 使用既有 `split_key` 算法获得。
- `KeyIndex` 可用 suffix 定位 revision，但 ResourceState 内的 RevisionValueStore 始终保存完整外部 key、`Option<Bytes>` value 与全部元数据。
- 必须把 KeyIndex 与 RevisionValueStore 封装进同一个 ResourceState，禁止只按 prefix 拆 KeyIndex、却保留全局 revision store。
- 普通 Get/Range 过滤墓碑；`keys_only` 只将可见记录的 value 改为 `Some(empty Bytes)`。
- `split_resource` 从外层映射中整体移除 ResourceState；逻辑切分不扫描资源内部历史。
- 未来 Watch replay 读取资源内完整历史记录时，删除墓碑作为 `None` value 事件载荷。

### 5.3 TripleMapBackend：单一版本树

```text
prefix → suffix → revision_be → full KeyValue
```

- revision 使用非负 `i64::to_be_bytes()`，正 revision 的字典序与数值序一致；0 只用于查询最新，不写入。
- 每个历史版本直接保存完整 `KeyValue`，包括完整外部 key、`Option<Bytes>` value、create revision、mod revision 与 version；mod revision 不从 map key 推导。
- 普通 Get/Range 过滤 `value = None` 的墓碑；`keys_only` 对可见版本返回 `Some(empty Bytes)`。
- 不使用 Generation 或独立 revision store。
- `split_resource` 整体移除外层资源子树。
- 未来 Watch replay 可直接使用完整 `KeyValue` 事件载荷，墓碑 `None` 表示删除且无需重建 key；但 TripleMapBackend 缺少跨 key revision 顺序，仍需扫描归并或未来增加可重建派生索引。

## 6. 行为契约

### 6.1 Put/Delete

- `IfModRevision(0)` 和 `IfVersion(0)` 对不存在 key 匹配。
- 对存在 key，条件按最新可见值的 mod revision/version 比较。
- compare 失败返回当前值且状态不变。
- 创建：`create_revision = mod_revision = write_revision`，`version = 1`。
- 更新：继承 create revision，`version += 1`，mod revision 使用 write revision。
- 删除：只在当前 key 存在且 compare 成功时追加完整 tombstone `KeyValue`；删除的 `PutResult` 为 `Applied(None)`，删除后的普通当前值为 None。
- tombstone 后重建开启新的生命周期，create revision 和 version 重新开始；历史 tombstone 仍可供历史定位和未来 Watch replay 使用。

### 6.2 内部单点读取优化

- State 和 Backend trait 不暴露独立 `get`；空 `range_end` 的 `State::range` 是唯一单点读取接口。
- Backend 可以通过私有 `get(key, read_revision)` 避免范围扫描，但其结果必须与空 `range_end` 的 Range 完全一致。
- 目标 revision 早于创建、位于 tombstone 后重建前，或最后记录为 tombstone 时，普通读取返回空结果。

### 6.3 Range

- `cur_revision` 是上层在一次读取开始时固定的正全局已应用 revision。
- `RangeOption.at_revision = 0` 时实际读取 `cur_revision`；正数读取 `<= at_revision` 的最后一个可见版本。revision 合法性与 FutureRev 均由读取上层保证，State 和 Backend 不重复校验。
- 空 `range_end` 表示单点读取；非空区间由 Backend 默认 `range` 入口正规化为完整 key 视图、canonical resource 和资源内 suffix 视图。
- 支持 Kubernetes v1.35.5 的单资源语义子集：带或不带尾 `/` 的资源 LIST、namespace 子范围、`last_key + "\0"` 续页及其他同资源有界区间。
- 跨资源、逆序、etcd `[0]` 全 keyspace 和非 registry 范围属于内部契约违例，以断言拒绝。
- EtcdBackend 使用完整 key 视图；PrefixBackend 和 TripleMapBackend 只访问一个 resource 并使用 suffix 视图。
- 单棵 `OrdMap` 已按目标 key 顺序迭代，结果收尾不再二次过滤或排序。
- `limit = 0` 表示无限制；正 limit 只截断 kvs，不截断 count。
- `more` 仅表示正 limit 截断了匹配结果；`count_only` 不返回 KV 且 `more = false`。
- `count_only` 优先于 `keys_only`，只查询可见 key 数量，不读取或复制 value。
- `keys_only` 保留可见版本的 key 与 revision/version 元数据，value 返回 `Some(empty Bytes)`；墓碑不会因 keys-only 重新可见。

### 6.4 资源拆分

- `State::split_resource` 只接受 `split_key` 产生的非空 canonical 资源前缀，且必须以 `/` 结尾。
- 非规范迁移前缀在 State 边界统一拒绝，不由三个 Backend 分别解释。
- Kubernetes v1.35.5 的 recursive LIST/WATCH 会由 `storage.PrepareKey` 补上尾斜杠；单对象操作使用完整 key，`/registry`、`/registryX` 不属于实际输入子集。

## 7. 实现任务与依赖

### 任务 1：锁定统一行为契约

- 先迁移并保留 `test_index_lifecycle`、`test_key_split`。
- 编写可对任意 `B: Backend` 运行的 Range/Put 契约测试；单点读取通过空 `range_end` 覆盖。
- 测试在后端实现完成前应失败或无法编译，随后由三个实现共同满足。

### 任务 2：实现双树共享组件

- 将 KeyIndex 收敛为“组件 key → 历史 revision”，支持 latest、历史、tombstone、重建和范围查询。
- 提取 RevisionValueStore，保存完整历史 `KeyValue`（包括完整 key、`Option<Bytes>` value 和全部元数据）。
- 不让 State 直接访问内部 OrdMap。

### 任务 3：实现 EtcdBackend

- 使用完整 key 的 KeyIndex 与保存完整 `KeyValue` 的 RevisionValueStore；Range 直接返回记录中的完整 key。
- 实现统一接口及扫描式 `split_resource`。
- 运行统一契约测试。

### 任务 4：实现 PrefixBackend

- 迁移 `split_key` 原算法和全部说明注释。
- 使用 `prefix → DualTreeResource` 布局，资源内 revision store 的每条历史记录均为完整 `KeyValue`。
- 实现 Kubernetes 单资源范围语义和常数级逻辑资源切分。
- 运行统一契约测试。

### 任务 5：实现 TripleMapBackend

- 使用三重 OrdMap 和 8-byte 大端 revision key，每个历史版本直接保存完整 `KeyValue`。
- 直接从完整版本记录计算 latest/history/tombstone/recreate。
- 实现 Kubernetes 单资源范围语义和资源切分。
- 运行统一契约测试。

### 任务 6：差分验证

- 对三个后端运行相同确定性操作序列。
- 比较每次 Get、Range、PutResult 和 split 前后可见状态。
- 验证三个实现无可观察语义差异。

### 任务 7：全量验证与文档回填

- 运行聚焦测试、server 全量测试、测试列表、格式检查、Clippy 和 LSP diagnostics。
- 进行正确性、可读性、架构、性能与资源生命周期审查。
- 回填 Stage 的实然结构、应然差异和验证证据。
- 不提交本轮实现，保留工作区等待用户审批。

## 8. 风险与缓解

| 风险 | 影响 | 缓解 |
|---|---|---|
| 三种实现语义漂移 | 相同请求产生不同结果 | 单一契约测试 + 每步差分测试 |
| PrefixBackend 只迁移索引未迁移 value | 新状态机数据不完整 | ResourceState 类型同时拥有两棵树 |
| TripleMap tombstone 处理错误 | 历史读穿越删除空档 | 覆盖删除前、删除时、空档和重建后 revision |
| 大端 revision 误处理 0 | 历史顺序错误 | 写入只接受正 revision；0 只在后端内部 latest 查询中使用；读取 revision 由上层保证合法 |
| Range 正规化错误 | LIST 泄露其他资源或漏项 | 覆盖五种 Kubernetes 构造、built-in/CRD、namespace、续页和非法范围拒绝，并对三个后端差分比较 |
| 泛型外观泄漏实现分支 | 调用方依赖后端细节 | State 只委托 Backend 默认入口；不提供 dyn 或运行时 selector |
| 三候选长期演变为永久三套产品 | Watch/Compaction 成本乘三 | ADR 明确候选状态、选型指标和后续删除条件 |
| 旧注释或测试在重构中丢失 | 历史约束不可追踪 | 文本检查名称与注释仍存在，新增测试不得替代旧测试 |

## 9. 后续选型条件

本轮不根据合成微基准宣布胜者。取得代表性 Kubernetes 工作负载后，至少比较：

- latest/historical Get 和 Range 的吞吐、p99 与分配；
- 热 key 长版本链和大量冷 key；
- State clone 与 clone 后首次写入；
- 资源逻辑切分、snapshot 序列化/恢复和峰值内存；
- compaction 成本；
- Watch 从历史 revision 回放的成本和派生索引需求。

结果必须形成新的选型 ADR；选定后删除未采用的产品路径，除非用户基于数据明确决定继续保留。