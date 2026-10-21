# Task Contract：context 静态类型与心跳 DTO 归属

## Status

COMPLETED

## Task

- ID：TASK-001
- Source：`../tasks/todo.md` § TASK-001（AC-01、AC-02）
- Result：建立 `context` 模块，以单 Arc `NodeContext` 承载 `Config + StoreMeta`，迁移 `StoreMeta`/`RegionMeta`/`PeerNode` 与描述校验，心跳 DTO 移入 peer，消除 `peer → node` 依赖；行为与校验语义不变。

## Authority Sources

- Repository policy：`AGENTS.md` 硬规则（代码不新增注释；迁移代码原样保留已有注释；只处理当前 Stage）；`.agents/docs/architecture/invariants.md`「Store 描述与 Peer 登记」；`.agents/docs/architecture/module-boundaries.md` 顶层依赖白名单（现文更新归 TASK-006）。
- ADR：`../docs/adr/ADR-061-node-storage-lifecycle-router-and-context.md` D1（context 归属与单 Arc、不拆分、不加包装层）。
- Spec：`../spec/raft-node-lifecycle-and-registry.md` R1、R9（PeerStartMode 不入 context）、AC01、AC06。
- Depends on：无前置 Task；ADR-061 已接受、Spec 已批准。
- Input Revisions：ADR-061 已接受（2026-10-21，含 D7–D9 复审）；Spec v1（2026-10-21 批准）；`tasks/todo.md` v2；源码符号 2026-10-21 于本工作区逐项核对。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-001/AC-01 | C1、C2、C3 / P1 | V1、V2、V5 |
| TASK-001/AC-02 | C4 / P2 | V3、V5 |

## Change Targets

### C1：context 模块与 NodeContext

- File：`server/src/context.rs`（新增）；`server/src/lib.rs`（修改：新增 `mod context;`）
- Type / Structure：`NodeContext`（拟新增；由 `node::GlobalCtx` 更名迁移，定义见 `server/src/node/global_ctx.rs:12-15`）
- Function / Method：不适用（结构体无自有方法）
- Current Behavior：`GlobalCtx { pub(crate) config: Config, pub(crate) store_meta: StoreMeta }` 是节点级不可变共享对象，经单 Arc 发布。
- Target Behavior：纯迁移并更名，语义逐项不变：仍为每节点唯一 `Config + StoreMeta` 不可变共享对象、单 Arc 发布、字段可见性不变；不包含启动方式、Peer 表、TaskSet 或生命周期方法；不是进程静态全局。
- Interface：见 Interfaces 的 I1。

### C2：StoreMeta/RegionMeta/PeerNode 与校验迁入 context

- File：`server/src/context.rs`（承接迁移）；`server/src/node/global_ctx.rs`（删除，含其 `#[cfg(test)] #[path]` 测试模块声明）；`server/src/node.rs`（修改：删除 `mod global_ctx;` 与 `pub(crate) use global_ctx::{GlobalCtx, RegionMeta, StoreMeta};`）；`server/src/raft.rs`（修改：删除 `PeerNode` 定义于 `:61-65`，`TypeConfig` 的 `Node = PeerNode` 改为消费 `crate::context::PeerNode`）；`server/src/lib.rs`（修改：`pub use raft::{PeerNode, …}` 拆分，`PeerNode` 改自 `context` 导出，`RaftStartError`/`SnapshotStoreError` 仍自 `raft` 导出）
- Type / Structure：`StoreMeta`、`RegionMeta`、`PeerNode`（迁移，符号名不变）；私有函数 `region_bounds`、`bounded_interval`（迁移）
- Function / Method：`StoreMeta::new`、`StoreMeta::add_region`、`StoreMeta::regions`、`RegionMeta::interval`（`#[cfg(test)]`）、`RegionMeta::with_peers`、`RegionMeta::interval_bounds`（迁移，签名与行为不变）
- Current Behavior：`StoreMeta`/`RegionMeta` 与描述校验位于 `node/global_ctx.rs`；`PeerNode { pub(crate) store_id: u64, pub(crate) peer_address: String }`（derive `Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize`）位于 `raft.rs` 并被 `TypeConfig`、`RaftStartError` 变体与 `raft/net.rs` 引用。
- Target Behavior：三类类型与全部校验逻辑原样迁入 `context.rs`；`add_region` 的 fail-fast 校验（ID 合法、区间有限非空、不重叠、本地 Store 一致、store 唯一、多副本地址非空）逐项保持；`PeerNode` 迁移后 derive、字段可见性、serde 行为不变（`tests/unit/node/global_ctx.rs` 的 `test_peer_node_serde` 继续通过）；crate 根 `PeerNode` 导出保持可用。
- Interface：见 Interfaces 的 I2。

### C3：生产消费方导入迁移到 context

- File：`server/src/peer.rs`（修改：`use crate::node::{GlobalCtx, HeartbeatPeer, HeartbeatProgress, HeartbeatSnapshot, RegionMeta, StoreMeta}` 改为 `crate::context::{NodeContext, RegionMeta, StoreMeta}`；`Peer.ctx` 字段与 `Peer::new` 第 3 参类型改 `Arc<NodeContext>`）；`server/src/node.rs`（修改：`NodeStorage.ctx` 字段与 `NodeStorage::new`/`create_peer` 类型改 `Arc<NodeContext>`，导入改 context）；`server/src/node/router.rs`（修改：`use crate::node::GlobalCtx` 改 `crate::context::NodeContext`，`Router.ctx`/`Router::new` 类型随改）；`server/src/bootstrap.rs`（修改：`use crate::node::{RegionMeta, StoreMeta}` 与 `crate::raft::PeerNode` 改经 context）；`server/src/bootstrap/node.rs`（修改：`GlobalCtx` 字面量与导入改 `NodeContext`）；`server/src/service.rs` 与 `server/src/service/kv.rs`（修改：`use crate::node::StoreMeta` 改 `crate::context::StoreMeta`）；`server/src/raft/net.rs`（修改：`use super::{PeerNode, …}` 改经 `crate::context::PeerNode`）
- File / Function：`server/src/peer/execution.rs`（修改：`client_write_error` 的 `ClientWriteError<u64, crate::raft::PeerNode>` 改为 `ClientWriteError<u64, crate::context::PeerNode>`；仅类型路径替换，错误分类与映射行为不变）
- Type / Structure / Function：仅导入路径与类型名替换，无签名语义变化（`Peer::new` 参数列表长度不变）
- Current Behavior：上述文件经 `crate::node` 或 `crate::raft` 取得上游类型；peer 因此反向依赖 node。
- Target Behavior：peer、router、bootstrap、service、net 与 `client_write_error` 全部改经 `crate::context`；`server/src/peer.rs`、`server/src/peer/` 不再出现 `crate::node` 或生产 `crate::raft::PeerNode` 引用。

### C4：心跳 DTO 移入 peer，node 只汇集

- File：`server/src/node.rs`（修改：删除 `HeartbeatPeer`/`HeartbeatProgress`/`HeartbeatSnapshot` 定义于 `:22-47`）；`server/src/peer.rs`（新增：三个 DTO 定义于 peer 模块根）；`server/src/server.rs`（修改：`use crate::node::{HeartbeatSnapshot, NodeStorage}` 拆为 `crate::node::NodeStorage` 与 `crate::peer::HeartbeatSnapshot`）
- Type / Structure：`HeartbeatPeer`、`HeartbeatProgress`、`HeartbeatSnapshot`（迁移；字段、derive、可见性逐项不变，`HeartbeatSnapshot` 的 12 个字段照旧）
- Function / Method：不适用（无新方法）
- Current Behavior：三 DTO 定义于 node 模块根；`NodeStorage::heartbeat_snapshot` 经 `Router::peer` 取 Peer 后调用 `Peer::heartbeat_snapshot` 汇集。
- Target Behavior：DTO 归 peer 模块根定义；`Peer::heartbeat_snapshot` 构造本模块 DTO（行为不变）；`NodeStorage::heartbeat_snapshot` 仍只汇集；server 心跳路径（`heartbeat_identity`、`is_heartbeat_leader`、`listener_gate_open`、`region_heartbeat_input`）行为不变。
- Interface：见 Interfaces 的 I4。

### C5：受影响测试更新

- File：`server/tests/unit/node/global_ctx.rs`（移动至 `server/tests/unit/context.rs`，随 C2 的 `#[cfg(test)] #[path]` 声明迁移）；`server/tests/unit/node.rs`、`server/tests/unit/node/router.rs`、`server/tests/unit/peer.rs`、`server/tests/unit/raft.rs`、`server/tests/unit/service.rs`、`server/tests/unit/server.rs`、`server/tests/unit/server/raft.rs`、`server/tests/unit/server/snapshot_replication.rs`、`server/tests/unit/raft/net.rs`、`server/tests/unit/bootstrap.rs`（修改：仅导入路径与类型名 `GlobalCtx → NodeContext`、DTO/PeerNode 导入源调整）
- Type / Structure / Function：不适用（测试夹具机械更新）
- Current Behavior：测试经 `crate::node::{GlobalCtx, StoreMeta, RegionMeta, HeartbeatPeer, …}`、`crate::raft::PeerNode` 构造夹具。
- Target Behavior：全部改经 `crate::context`（类型）与 `crate::peer`（心跳 DTO）；`crate::PeerNode` 根导出路径不变（`tests/unit/bootstrap.rs` 无需改 PeerNode 导入）；断言与测试逻辑不放宽、不删除。
- Interface：见 Interfaces 的 I3/I4。

## Preconditions

- ADR-061 已接受、Spec v1 已批准、Stage 16 活动。
- 现有源码与本 Contract 符号一致（2026-10-21 核对）。
- `StoreMeta::add_region` 的校验与 panic 语义、`Peer::assert_identity` 三方核对、`Peer::new` 的 Region 描述存在性检查均为上游固定行为基线，本任务不得改动。

## Postconditions

- P1：`server/src/context.rs` 拥有 `NodeContext`/`StoreMeta`/`RegionMeta`/`PeerNode` 与全部描述校验；`node/global_ctx.rs` 及其旧出口不复存在；`server/src/peer.rs` 与 `server/src/peer/execution.rs` 无任何 `crate::node` 依赖；`context.rs` 的 `use` 集不含 node/peer/raft/server/bootstrap。
- P2：心跳 DTO 由 peer 定义、node 只汇集；描述校验与静态身份门禁行为不变（既有测试不改动断言即通过）；`Peer::start` 的 bootstrap/join 分流逻辑保持读取 `ctx.config.cluster.bootstrap` 不变（PeerStartMode 属 TASK-004/005）。

## Owns

- C1–C5 全部文件与符号的迁移、更名、导入更新及测试机械更新。
- 迁移中既有注释的同步名称替换（`GlobalCtx` 字样随更名替换为 `NodeContext`，仅限名称替换）。

## Does Not Own

- Router 单表与 ready 阶段、`NodeStorage::start`/`stop`、`Peer::close`/`stop`（TASK-004）。
- `PeerStartMode`、启动计划、`region_has_state`（TASK-003/004/005）。
- bootstrap/Server 公共生命周期切换、crate 根出口收口（TASK-005）。
- `module-boundaries.md` 等活文档同步（TASK-006）。

## Invariants

- `invariants.md`「Store 描述与 Peer 登记」：描述唯一性/不可变/三阶段身份核对/add_region fail-fast 语义逐项不变。
- ADR-061 D1：单 Arc、不拆分 Config 与 StoreMeta、不建立第二层 Wrapper/ContextHandle/TopologyManager；`PeerStartMode`、Peer 表、TaskSet、生命周期方法不进入 `NodeContext`。
- ADR-061 D1 后果段：`PeerNode` 从 raft 迁至 context，`TypeConfig` 消费 `context::PeerNode`。
- AGENTS.md：不新增注释；迁移代码原样保留已有注释（含 doc 注释；仅允许既有注释中的类型名随更名同步替换）。

## Interfaces

- Consumes：`crate::config::Config`、`crate::command::{KeyRange, RegionEpoch}`；openraft 对 `Node` 类型的 serde 约束（经 `PeerNode` derive 满足）。
- Produces：`crate::context::{NodeContext, StoreMeta, RegionMeta, PeerNode}` 模块根出口；crate 根 `PeerNode` 导出仅作为 TASK-005 收口前的过渡出口，最终由 TASK-005 删除；`crate::peer::{HeartbeatPeer, HeartbeatProgress, HeartbeatSnapshot}`（心跳 DTO 新归属）。
- I1 Changes：`GlobalCtx` 更名 `NodeContext` 并迁至 `crate::context`；字段与可见性不变。
- I2 Changes：`StoreMeta`/`RegionMeta` 自 `crate::node` 出口迁至 `crate::context`；`PeerNode` 自 `crate::raft`（及 crate 根 re-export 源）迁至 `crate::context`；符号签名均不变。
- I3 Callers：C3 所列 `peer.rs`、`peer/execution.rs::client_write_error`、`node.rs`、`node/router.rs`、`bootstrap.rs`、`bootstrap/node.rs`、`service.rs`、`service/kv.rs`、`raft.rs`、`raft/net.rs`、`lib.rs` 逐文件同步；`node.rs` 不再 re-export 上下文类型。
- I4 Changes：心跳三 DTO 自 `crate::node` 迁至 `crate::peer`，字段与 derive 不变；`node.rs` 不再定义或导出 DTO。I4 Callers：`server/src/server.rs` 心跳函数群、`NodeStorage::heartbeat_snapshot`（返回类型改引 peer 定义，行为不变）。

## Allowed

- 修改 C1–C5 所列文件与符号；`context.rs` 内部模块组织（如私有 helper 摆放）由执行者决定。
- 测试仅机械更新（导入、类型名、文件移动）；断言不放宽。
- 既有注释中 `GlobalCtx` 字样的同步名称替换。

## Ask First

- 若完成迁移需要修改 `add_region` 校验、`assert_identity` 门禁或 `Peer::start` 分流逻辑。
- 若需要保留任何旧路径出口（如 `crate::node::GlobalCtx` alias）才能编译。

## Forbidden

- 新增兼容 alias、re-export 旧路径、旧新双出口。
- 修改 Router/register 语义、`raft_groups` 表、bootstrap 编排、`Peer::start` 分流条件。
- 触碰 `server/src/tasks.rs`（属 TASK-002）、TASK-003 的 `region_has_state`/RaftGroup 窄能力。
- 新增依赖、注释、文档文件；修改 `.agents/docs/**`；故障注入/mock/冒烟测试。

## Verification

- V1（架构）：`server/src/peer.rs` 与 `server/src/peer/` 检索无 `crate::node` 引用，且无生产 `crate::raft::PeerNode` 引用；`server/src/context.rs` 的 `use` 集不含 node/peer/raft/server/bootstrap；`node.rs` 无 `global_ctx` 残留 → 检索结果为空。
- V2（行为）：`cargo test --locked -p server` 中迁移后的 `server/tests/unit/context.rs`（描述校验、`test_peer_node_serde`、`test_add_region_*`）全部通过，断言未修改。
- V3（行为）：`tests/unit/node.rs`（`test_heartbeat_snapshot_reflects_registered_peer`、`test_heartbeat_snapshot_unregistered_region`）与 `tests/unit/server.rs` 心跳回归不变通过。
- V4（行为）：`tests/unit/peer.rs` 身份门禁（`test_peer_new_rejects_identity_mismatch`、`test_peer_start_initializes_voter_with_peer_id`）与读写回归不变通过。
- V5（架构/编译）：`cargo clippy --locked --workspace --all-targets -- -D warnings` 通过；`cargo +nightly fmt -p server -- --check` 通过。全仓 `cargo +nightly fmt --all -- --check` 仍受既有 scheduler 格式基线阻断，保持为 AC10/TASK-006 统一验证项，不在本任务修改 scheduler。

## Required Evidence

- 修改文件与符号列表（2026-10-21 实施）：
  - 新增/移动：`server/src/context.rs`（`NodeContext`、`StoreMeta`、`RegionMeta`、`PeerNode`、`region_bounds`、`bounded_interval`、`#[cfg(test)] #[path = "../tests/unit/context.rs"]`）；`server/tests/unit/node/global_ctx.rs` → `server/tests/unit/context.rs`；删除 `server/src/node/global_ctx.rs`。
  - 生产：`lib.rs`、`node.rs`、`node/router.rs`、`peer.rs`、`peer/execution.rs`、`raft.rs`、`raft/net.rs`、`bootstrap.rs`、`bootstrap/node.rs`、`service.rs`、`service/kv.rs`、`server.rs` 的导入、类型与 DTO 归属迁移；`raft/snapshot.rs`、`raft/snapshot/store.rs` 仅 nightly rustfmt 格式同步。
  - 测试：`tests/unit/{node,node/router,peer,raft,service,service/kv,server,server/raft,server/snapshot_replication}.rs` 机械导入更新；`tests/unit/bootstrap.rs` 继续消费 crate 根 `PeerNode`。
- 执行的命令与结果：
  - V1：主模型检索 `peer.rs`/`peer/**` 无 `crate::node` 与生产 `crate::raft::PeerNode`；`context.rs` use 集仅 std/bytes/serde/command/config；`server/` 无 `GlobalCtx`/`global_ctx`/旧路径残留，通过。
  - V2/V3/V4：主模型执行 `cargo test --locked -p server`，179 passed、0 failed（4 suites），覆盖指定描述校验、serde、心跳、身份门禁与读写回归。
  - V5：主模型执行 `cargo clippy --locked --workspace --all-targets -- -D warnings`，Finished、0 warnings；执行 `cargo +nightly fmt -p server -- --check`，通过。全仓 nightly fmt 检查 exit 1，仅剩既有 scheduler 格式差异。
- Contract deviation：
  1. `server/src/service/kv.rs` 是 C3 遗漏的必然调用方（消费 `crate::node::StoreMeta`），主模型已把该文件补入 C3/I3 后验收；仅导入路径替换。
  2. `server/src/raft/snapshot.rs`、`raft/snapshot/store.rs` 发生格式-only 变更：TASK-001 前基线即不满足 nightly fmt，为通过本任务 server 包格式门禁同步；不改语义。scheduler 的既有格式差异不属本任务，保留给 TASK-006 统一门禁处理。
- 与真实代码冲突的上游假设：全仓 nightly fmt 在变更前基线即失败（scheduler 多文件）；已将 TASK-001 的格式验收收敛为 server 包，完整 AC10 门禁仍由 TASK-006 承担。其余 none。

## Stop Conditions

- 源码符号与本文 Change Targets 不符（迁移点缺失或行为依赖差异）。
- 迁移需要触碰 TASK-004/005 边界（Router 表、start/stop 生命周期、bootstrap 编排切换）才能编译或通过测试。
- 需要兼容 shim、旧路径出口或新增依赖。
- `invariants.md` 固定的校验/门禁语义与现实现存在冲突。
