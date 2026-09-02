# Stage 002 代码实现评审报告

**日期**：2026-09-01  
**评审对象**：`server/`、`proto/` 当前工作区代码（未提交，等待审批）  
**评审基准**：[STAGE.md](../../STAGE.md)、[MODULE-LAYOUT-DESIGN.md](../../MODULE-LAYOUT-DESIGN.md)、[KV-STATE-MACHINE-DESIGN.md](../../KV-STATE-MACHINE-DESIGN.md)、[API-SUBSET.md](../../API-SUBSET.md)、[ADR-001](../adr/ADR-001-command-conversion-boundary.md)、[ADR-002](../adr/ADR-002-mvcc-state-backend-candidates.md)  
**评审方式**：对照 Kubernetes v1.35.5 官方源码、Stage 设计与当前实现逐项复核，并独立运行聚焦测试、全量测试、格式检查、Clippy 和 LSP diagnostics。

> 本报告记录 ADR-003 实施前的评审快照。其关于跨资源 Range、负 revision State 校验和 `cur_revision = 0` 空快照的描述已由 [ADR-003](../adr/ADR-003-backend-range-normalization.md) 取代；最终 Range 契约以 ADR-003 和 Stage 最新验证记录为准。

## 裁决

**批准** —— 本轮发现的 MVCC 输入契约和差分测试问题已经处理；当前实现满足 Stage 002 已定义范围，没有阻塞提交的 Required 发现。

## Kubernetes key 模式核验

Kubernetes v1.35.5 的通用 registry 规定 `KeyRootFunc` 不带尾斜杠。进入 etcd3 存储前，`storage.PrepareKey` 会为 recursive LIST/WATCH 补上尾斜杠，单对象操作使用带资源名、命名空间和对象名的完整 key；etcd3 store 再将它与配置的存储根前缀拼接。

因此 KubeMeta 实际需要处理的 key 是：

- 完整对象 key，例如 `/registry/pods/default/pod-a`；
- 以 `/` 结尾的 recursive 范围前缀，例如 `/registry/pods/`、`/registry/pods/default/`；
- CRD 的 group/resource 形式，例如 `/registry/example.com/widgets/default/widget-a`。

`/registry`、`/registryX` 不属于 Kubernetes 产生的存储 key，本轮不扩展 `split_key` 对这些子集外输入的行为。资源迁移使用单独的内部契约，由 `State::split_resource` 拒绝非 canonical 资源前缀。

官方来源：

- registry key root 约束：<https://github.com/kubernetes/kubernetes/blob/v1.35.5/staging/src/k8s.io/apiserver/pkg/registry/generic/registry/store.go#L121-L129>
- recursive key 补尾斜杠：<https://github.com/kubernetes/kubernetes/blob/v1.35.5/staging/src/k8s.io/apiserver/pkg/storage/interfaces.go#L395-L422>
- etcd3 最终 key 拼接：<https://github.com/kubernetes/kubernetes/blob/v1.35.5/staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go#L1110-L1119>

## 已处理发现

### 1. 统一资源拆分输入契约

`State::split_resource` 现在只接受 `split_key` 产生的非空 canonical 资源前缀，并要求尾斜杠。非规范输入在进入 Backend 前统一拒绝，Etcd、Prefix、TripleMap 不再分别解释 `/registry/pods`、空字节串等迁移输入。

契约测试覆盖空前缀、registry 根、缺尾斜杠、命名空间前缀和非 registry 前缀。

### 2. 显式委派 Range revision

`State::range` 现在接收上层在读取开始时固定的 `cur_revision`；客户端请求的历史读取点进入 `RangeOption.at_revision`：

- `at_revision = 0`：读取 `cur_revision`；
- `0 < at_revision <= cur_revision`：读取指定历史快照；
- 负 `cur_revision` 或负 `at_revision`：在 State 边界立即拒绝；
- FutureRev：继续由掌握全局 revision watermark 的上层校验。

State 和 Backend trait 不再暴露独立 `get`；空 `range_end` 是唯一的单点读取接口，PrefixBackend 和 TripleMapBackend 仅保留私有 `get` 作为内部优化。`test_range_revision_delegated` 使用“Backend 已有 revision 4、上层委派 `cur_revision = 2`”的错位水位，统一覆盖三后端的单点、范围和 count-only；未来 revision 3 新增第三个 key，使委派水位 count 为 2、latest count 为 3，能够识别错误的 latest 读取。测试另固定 `cur_revision = 0` 返回空快照，避免落回内部“0 表示 latest”的存储哨兵。

### 3. 补齐三后端差分验证

差分测试新增覆盖：

- `limit`；
- `count_only + limit`；
- `keys_only`；
- tombstone 到重建之间的历史 Range；
- `split_resource` 后源状态、目标状态和历史快照结果；
- compare 失败和空删除不产生空资源状态。

泛型契约同时固定 `count_only` 返回全量 count、空 `kvs` 和 `more = false`。

### 4. 避免 no-op 写入创建空资源状态

最终代码评审发现 PrefixBackend 会在 compare 失败或删除不存在 key 时提前创建空 `DualTree`，使后续 `split_resource` 返回 `Some(empty)`，与另外两个后端不一致。PrefixBackend 现在先在临时 `DualTree` 上执行首次写入，仅当 keyspace 实际变化后才插入外层资源 map；已有资源继续原地更新。

新增 `test_backends_noop_equivalence`，分别验证 compare 失败和空删除之后三个后端都不产生可拆分资源。

### 5. 明确全局 revision 归属

全局唯一、单调推进的正 `write_revision` 是未来串行 apply/revision allocator 必须满足的前置条件，不是三个候选 Backend 当前都能独立验证的结构性保证：

- EtcdBackend 可通过全局 revision-value store 检测跨 key 重复；
- PrefixBackend 只能检测单资源内重复；
- TripleMapBackend 只能检测单 key 历史内重复。

State 和 Backend 不负责 revision 分配或跨 key 重复检测。该边界已经同步到 State 注释、ADR-002、KV 状态机设计和实现计划。

## 架构与实现结论

- 保持纯 `模块名.rs + 模块名/` 布局，没有 `mod.rs`。
- State 不接收 Command；Command/proto 校验仍位于 Service 适配层。
- MVCC 不依赖 proto、tonic、Command 或具体 Raft 类型。
- 三候选后端继续通过泛型静态分发，不存在 `dyn Backend` 或运行时 selector。
- Range 的 `cur_revision` 由上层委派并在跨资源扫描期间保持不变；请求 `at_revision` 不再与执行上下文混为一个位置参数。
- State 和 Backend trait 不暴露独立 `get`，单点读取统一走空 `range_end` 的 Range。
- `KeyIndex` 与 `RevisionValueStore` 只服务于双树实现；TripleMap 仅复用 `RevisionValue`。
- crate 级 `allow(dead_code, unused_imports, unused_variables)` 是原型阶段的明确决定，不作为本轮阻塞项；退出原型阶段时应重新收紧。
- RPC `unimplemented!()`、候选后端重复代码、keys-only value 加载优化和最终后端选型均不属于本 Stage 的阻塞范围。

## 验证记录

| 检查项 | 结果 |
|--------|------|
| `cargo test -p server mvcc::` | 15 passed，0 failed |
| `cargo test -p server` | 38 passed，0 failed |
| `cargo fmt --all -- --check` | 通过；stable rustfmt 仅提示 nightly-only 配置项 |
| `cargo clippy -p server -- -D warnings` | 通过 |
| LSP diagnostics `server/src/**/*.rs` | 无诊断 |
| `git diff --check` | 通过 |

## 后续非阻塞事项

- 获得代表性 Kubernetes 负载后运行 Get/Range、长版本链、ArcSwap clone、资源 split、snapshot、compaction 和 Watch replay benchmark，再通过后续 ADR 选择最终 Backend。
- 实现串行 apply 层时验证全局 revision 唯一性、单调推进以及 compare 失败/空删除不推进 revision。
- Service 真正接入前将 RPC stub 替换为业务实现或明确的 gRPC `UNIMPLEMENTED` 响应。
