# Task Contract：Router 单表与 Node/Peer 生命周期

## Status

COMPLETED

## Task

- ID：TASK-004
- Source：`.agents/docs/stages/016-raft-node-lifecycle/tasks/todo.md` TASK-004（AC-01～AC-03）
- Result：Router 成为唯一 Peer 注册表（stage/register 两阶段发布复制与业务视图），NodeStorage 拥有 start(plan)/stop 聚合生命周期，Peer 拥有 start(mode, deadline)/close/stop，身份门禁按静态描述与实际 membership 分阶段保留。

## Authority Sources

- Repository policy：`AGENTS.md`（硬规则：不新增注释、迁移保留已有注释、只处理当前 Stage）；`.agents/docs/architecture/invariants.md`「Store 描述与 Peer 登记」（三阶段身份核对、单描述单登记、重复登记 fail-fast）
- ADR：`docs/adr/ADR-061-node-storage-lifecycle-router-and-context.md` D2（Router 单表）、D3（对象拥有构造与生命周期）、D4（两阶段 Node.start）、D5（停止顺序与错误边界）、D6（最小能力出口）、D8（PeerStartMode 仅参数）
- Spec：`spec/raft-node-lifecycle-and-registry.md` R2、R4、R5、R6、R9；AC02、AC04、AC05、AC06
- Depends on：TASK-001（context 模块 / `NodeContext` / 心跳 DTO 归 peer，READY 前置）、TASK-002（`server/src/tasks.rs` 的 `TaskSet`，`Peer::new` 末位注入 `tasks: Arc<TaskSet>`，`TaskSetError::{Closed, Cancelled}`，READY 前置）、TASK-003（`RaftGroup` 窄接口 `metrics()/client_write_ff/vote/append_entries/install_snapshot/shutdown()/core_stop_reason()` 与 `SharedStorage::region_has_state`，READY 前置）
- Input Revisions：ADR-061 已接受（2026-10-21）；Spec v1 已批准（2026-10-21）；todo v2；源码符号均按 2026-10-21 工作区 `KubeMeta.stage16` 核对（行号仅辅助）

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-004/AC-01 | C1 / P1、P2 | V1、V5 |
| TASK-004/AC-02 | C2、C3、C4 / P3、P4、P5 | V2、V3、V5 |
| TASK-004/AC-03 | C1、C3 / P6 | V4 |

## Change Targets

### C1：Router 唯一 PeerState 单注册表

- File：`server/src/node/router.rs`（修改）
- Type / Structure：`PeerState`（现有私有结构）、`Router`（现有 `pub(super)` 结构）
- Function / Method：`PeerState` 拟新增 `ready: bool` 字段；`Router::stage(peer: Peer)` 拟新增；`Router::register(peer: Peer)` 修改；`Router::peer(region_id: u64) -> Option<Peer>` 语义固定不变；`Router::peers() -> Vec<Peer>` 拟新增；`Router::resolve(&CommandMeta)` 修改；`Router::clear()` 拟新增
- Current Behavior：`PeerState { peer }` 无 ready；`register` 是唯一登记入口（同 Region 重复登记 fail-fast，`router.rs:35-44`）；`peer()`/`resolve()` 只按 region_id 与 epoch 查找。
- Target Behavior：
  - `stage`：Peer 构造后核对静态描述（Region 已描述、本地 peer_id、本地 Peer 承载 Store 与节点 store_id 一致、成员描述有效），确认 Region 唯一后以 `ready=false` 登记复制视图；同 Region 重复 stage 是装配不变量破坏，fail-fast 且不覆盖旧实例；成形前不要求运行时 membership 已匹配。
  - `register`：仅在对应 Region 已 stage 后调用；核对实际完整 membership（经 C3 的 `Peer::assert_membership`，比较 peer、Store、通告地址全映射，不只比较 voter ID）后置 `ready=true`；未 stage 的 register 或已 ready 的重复 register 均 fail-fast。
  - `peer(region_id)` 为复制查找，忽略 ready；`peers()` 返回全部已登记 Peer 快照（忽略 ready），供停止、健康检查与心跳汇集；`resolve` 为业务查找，要求 `ready` 且请求 epoch 与不可变描述严格相等，未 ready 返回 `PeerError::Unavailable { diagnostic }`，epoch 不符保持现有 `EpochMismatch`。
  - `clear()`：清空登记，仅由 `NodeStorage::finish_stop` 在 peer listener 停止并退出后调用；`NodeStorage::stop` 不得提前清空。
- Interface：见 Interfaces 的 C1 条目。

### C2：NodeStorage 生命周期与错误

- File：`server/src/node.rs`（修改）
- Type / Structure：`NodeStorage`（现有）；`NodeStartError`、`NodeStopError`、`NodeRuntimeError` 拟新增
- Function / Method：删除 `raft_groups` 字段、`create_peer`（`node.rs:76`）、`add_peer`（`node.rs:111`）、`raft_group`（`node.rs:107`）；`NodeStorage::new`、`store_meta`、`heartbeat_snapshot`、`txn`、`range` 保持现有签名（`ctx` 类型为 TASK-001 更名后的 `Arc<NodeContext>`）；拟新增 `stopping` 状态字段、`start(plan)`、`stop()`、`finish_stop()`、`check_raft_groups()`、`tasks()`、`#[cfg(test)] registered_raft_group_for_test(region_id)`
- Current Behavior：NodeStorage 持有 `raft_groups: RwLock<BTreeMap<u64, RaftGroup>>` 复制入站注册表与 Router 业务注册表两张表；`create_peer` 构造 RaftGroup 并登记 raft_groups；调用方以 `bootstrap_region` 的 create→start→add 顺序装配。
- Target Behavior：
  - `pub(crate) async fn start(&self, plan: BTreeMap<u64, PeerStartMode>) -> Result<(), NodeStartError>`：按 ADR D4 固定顺序执行——① 校验 plan 恰好覆盖 `store_meta` 全部 Region，缺失或多余返回 `NodeStartError::PlanMismatch { missing, extra }`；② 为每个 Region 构造 RaftGroup（`create_raft`）与 Peer（`Peer::new(peer_id, region_id, ctx, raft_group, tso, tasks)`，TASK-002 注入签名），按 Region 顺序全部经 `Router::stage` 以 ready=false 登记；③ 按 Region 顺序逐组 `Peer::start(mode, deadline)`，每组独立绝对期限 `Instant::now() + region_start_timeout_ms`；④ 每组成功后经 `Router::register` 发布 ready；全部 ready 后返回 `Ok(())`。
  - 任一步骤失败立即返回 `NodeStartError::Region { region_id, source: RaftStartError }`（期限耗尽经 `RaftStartError::Deadline` 呈现，不设独立超时变体）；start 不自行收尾，已创建资源由 Router 持有并纳入 `NodeStorage::stop` 统一收尾（调用方负责调用，见 ADR-061 对 ADR-033 的取代说明）。
  - `NodeStorage::txn/range` 在进入 stopping 后立即返回 `PeerError::Unavailable { diagnostic: None }`，不再路由到 Router；`finish_stop` 之后才表现为 RegionNotFound/未登记。
  - `pub(crate) async fn stop(&self) -> Result<(), NodeStopError>`：幂等（stopping 已置位时不重复执行 close/stop/wait，直接返回 `Ok(())`；首个调用的错误由唯一 `Server::run` 收尾路径消费并保真进入 `RunError`，重复调用不重建可克隆错误）；顺序为置 stopping → 经 `Router::peers()` 快照逐组 `Peer::close` → 关闭 TaskSet 外部生产者（此后已接纳父任务仍可登记子任务）→ 逐组 `Peer::stop`（单组失败记录后继续剩余组，保留首个错误）→ `TaskSet::wait` 稳定归零。stop 返回时 Router 登记保留，peer listener 仍可把已停止组映射为真实 RemoteError。
  - `pub(crate) fn finish_stop(&self)`：仅由 Server/run 在 peer listener 停止并等待 PeerServer 任务退出后调用，幂等清空 Router 登记；此后复制查找按未登记处理。
  - `pub(crate) async fn check_raft_groups(&self) -> Result<(), NodeRuntimeError>`：对全部已登记组调用 `Peer::core_stop_reason()`（C3 转发 TASK-003 运行期可用的窄接口）；stopping 状态下豁免 `Fatal::Stopped`，其余 `Some(fatal)`（含非 stopping 下的 Stopped）返回 `NodeRuntimeError::GroupFatal { region_id, source: fatal }`；本任务不接线生产调用方（Server 心跳 tick 由 TASK-005 接线）。
  - `#[cfg(test)] pub(crate) fn registered_raft_group_for_test(&self, region_id: u64) -> Option<RaftGroup>`：经 Router 复制视图取得已登记 Peer，再调用 C3 的 `Peer::raft_group_for_test()` 返回同一组句柄；仅测试编译，不构成生产 getter、第二注册表或行为注入。
  - 错误定义（crate 内部类型化，保留 source）：`NodeStartError::{PlanMismatch { missing: Vec<u64>, extra: Vec<u64> }, Region { region_id: u64, source: RaftStartError }}`；`NodeStopError::{Region { region_id: u64, source: RaftStopError }, Tasks { source: TaskSetError }}`；`NodeRuntimeError::GroupFatal { region_id: u64, source: openraft::error::Fatal<u64> }`。
- Interface：见 Interfaces 的 C2 条目。

### C3：Peer 生命周期与执行入口

- File：`server/src/peer.rs`（修改）
- Type / Structure：`Peer`（现有）、`PeerStartMode` 拟新增（`pub(crate) enum { Initialize, Join }`，归属 peer 模块）、`RaftStopError` 拟新增
- Function / Method：`Peer::new`、`region_id`、`assert_identity`、`heartbeat_snapshot`、`txn`、`range` 保持签名（心跳 DTO 为 TASK-001 迁移后的 peer 模块类型）；`Peer::start` 修改为 `(mode: PeerStartMode, deadline: Instant)`；拟新增 `Peer::close()`、`Peer::stop() -> Result<(), RaftStopError>`、`Peer::core_stop_reason() -> Option<Fatal<u64>>`、`Peer::assert_membership()`、`Peer::vote/append_entries/install_snapshot` 复制转发、`#[cfg(test)] Peer::raft_group_for_test()`
- Current Behavior：`Peer::start(deadline)` 内部读取 `ctx.config.cluster.bootstrap` 选择 `start_bootstrap/start_join`（`peer.rs:120-129`）；无 close/stop；复制入站直接经 NodeStorage 的 raft_groups 表取得 RaftGroup。
- Target Behavior：
  - `start(mode, deadline)`：按 mode 参数选择 `start_bootstrap`/`start_join`，不再读取 `config.cluster.bootstrap`；返回前复核本地 Raft 身份（现有 `assert_identity`）。`PeerStartMode` 只存在于本调用帧，不写入 NodeContext、RegionMeta 或 Peer 字段。
  - `stop()`：调用 `RaftGroup::shutdown()`（TASK-003，返回 `Result<(), tokio::task::JoinError>`），再取 `core_stop_reason()`：预期 `Fatal::Stopped` 豁免为 `Ok(())`；JoinError 保真进入 `RaftStopError::Join { source }`，非 Stopped 的 core fatal 进入 `RaftStopError::Fatal { source }`。不停止其他 Peer。
  - `close()`：关闭本组业务接纳（见 C4），幂等；不取消已发送提案、不提前释放底层任务 permit。
  - `assert_membership()`：经 `RaftGroup::metrics()` 读取实际完整 membership（nodes 全映射：peer_id → store_id + 通告地址），与 `RegionMeta.peers` 严格比对，不符即 fail-fast；供 `Router::register` 调用。
  - `core_stop_reason()`：转发本组 RaftGroup 的同名窄接口；健康运行返回 `None`，可观察 fatal 保真返回，供 NodeStorage 运行期健康检查与 Peer.stop 关闭后核对共用。
  - `raft_group_for_test()`：仅 `cfg(test)` 下返回本 Peer 内同一 RaftGroup 句柄，供 NodeStorage 测试基础设施与既有组级真实测试消费；不改变生产行为。
  - `vote/append_entries/install_snapshot`：请求/响应/错误类型与 TASK-003 固定的 RaftGroup 窄接口一致，Peer 透传本组 RaftGroup；vote/append 的 fatal 语义与 install_snapshot 的完整结果保真沿用现 `server/src/server/raft.rs` 处理器的现有行为。
- Interface：见 Interfaces 的 C3 条目。

### C4：close 接纳门禁

- File：`server/src/peer/execution.rs`（修改）、`server/src/peer.rs`（`Peer::close` 转发）
- Type / Structure：`PeerExecution`（现有）
- Function / Method：`PeerExecution` 拟新增共享接纳门禁与关闭状态（内部表示由执行者决定）；`PeerExecution::txn/range` 首次 enqueue、写任务 Waiting→Admitting、RevisionReject 重入、读批次 Advance 提交前均必须经过同一门禁
- Current Behavior：无关闭语义；enqueue、admission 与重入各自检查，无线性化边界。
- Target Behavior：`Peer::close` 关闭该共享接纳门禁。关闭后新的首次 enqueue、已离队但尚未 admission 的写/读工作、RevisionReject 重入与读 Advance 提交确定拒绝（`PeerError::Unavailable`，permit 随拒绝释放）；已 admission 的工作按真实结果结清；停止期间不再产生替换提案；不取消已发送提案，不提前释放底层任务 permit。与 TASK-002 的 `TaskSetError::Closed` root spawn 拒绝语义衔接，不重复实现任务侧拒绝。
- Interface：见 Interfaces 的 C4 条目。

### C5：复制入站经 NodeStorage 窄入口（过渡收线）

- File：`server/src/server/raft.rs`（修改，最小范围）；`server/src/node.rs`（新增转发入口）
- Type / Structure：`RaftService`（现有）
- Function / Method：`NodeStorage` 拟新增 `vote/append_entries/install_snapshot` 窄入口（Router 复制查找转交 C3 的 Peer 转发）；`RaftService::route`（`server/raft.rs:31-70`）返回值中的 `RaftGroup` 改为经 NodeStorage 复制入口派发；三个 RPC 处理器（`server/raft.rs:78-145`）改调窄入口
- Current Behavior：`route` 经 `node.raft_group(region_id)` 取得 raw `RaftGroup`，处理器直接 `group.raft().vote(rpc)` 等调用 OpenRaft。
- Target Behavior：envelope/cluster/Region/to_peer_id 校验与错误映射行为不变；Region 未登记仍返回 `Status::unavailable`；server::raft 不再取得 RaftGroup 或 raw OpenRaft。`PeerServer::serve/into_parts` 本任务不改（归 TASK-005 编排）。
- Interface：见 Interfaces 的 C5 条目。

### C6：bootstrap 过渡到 NodeStorage.start

- File：`server/src/bootstrap/node.rs`（修改）；`server/src/bootstrap/region.rs`（删除）；`server/src/bootstrap.rs`（修改：仅删除 `mod region;` 声明，其余装配逻辑归 TASK-005）
- Type / Structure：`bootstrap_node`（现有 `pub(crate)` 自由函数）
- Function / Method：`bootstrap_node(config, store_meta, tso, peer_socket) -> Result<(Arc<NodeStorage>, PeerServer), BootstrapError>` 签名保持；内部删除 `bootstrap_regions` 并发启动循环与 `bootstrap/region.rs` 的 create→start→add 分步调用
- Current Behavior：`bootstrap_node` 构造 NodeStorage 后经 `bootstrap_regions`/`bootstrap_region` 以 JoinSet 并发启动各 Region（当前生产每 Store 恰一个 Region），失败请求取消其余 task 并关闭 peer server。
- Target Behavior：保持目录准备、共享存储、NodeContext、`NodeStorage::new`、peer listen 与 `PeerServer::serve` 的既有顺序；随后构造过渡启动计划（按 `config.cluster.bootstrap` 选择 Initialize/Join，全部 Region——`region_has_state` 正式分流归 TASK-005）并调用 `node.start(plan)`；失败时先执行 `node.stop()`，再关闭并等待 peer server 退出，最后调用 `node.finish_stop()`，映射返回 `BootstrapError::Region { region_id, source }`（`PlanMismatch` 按构造保证不可达，映射 `BootstrapError::Topology` 保留原因）。
- Interface：见 Interfaces 的 C6 条目。

### C7：相关单元测试迁移

- File：`server/tests/unit/node/router.rs`、`server/tests/unit/node.rs`、`server/tests/unit/peer.rs`、`server/tests/unit/raft.rs`、`server/tests/unit/context.rs`、`server/tests/unit/server.rs`（修改）；`server/tests/unit/server/raft.rs`、`server/tests/unit/server/snapshot_replication.rs`、`server/tests/unit/server/cluster.rs`（最小迁移以保持编译与既有真实行为断言）
- Type / Structure：不适用（测试函数）
- Function / Method：改写引用已删除符号的测试并新增覆盖新语义的测试（见 Verification）
- Current Behavior：测试经 `create_peer`/`add_peer`/`raft_group()`/raw `raft()` 与 `Peer::start(deadline)` 装配；`test_peer_registration_visibility` 断言"已创建未登记"返回 `RegionNotFound`。
- Target Behavior：装配改经 `NodeStorage::start(plan)`、失败留驻 stage（start 失败不收尾的合同行为可用于构造未成形复制场景）、`NodeStorage::stop/finish_stop`、`Peer::stop`；需要已登记组句柄的既有测试经 `NodeStorage::registered_raft_group_for_test(region_id)` 取得同一 Peer 内 RaftGroup，再调用 TASK-003 的 `raft_for_test()`；"已 stage 未 register"的业务查找断言改为 `PeerError::Unavailable`；系统性测试迁移与断言形态清理归 TASK-006。
- Interface：见 Interfaces 的 C7 条目。

## Preconditions

- TASK-001～TASK-003 的 Contract 已 READY 且实现 COMPLETED：`crate::context::NodeContext`（含描述校验）、心跳 DTO 位于 peer 模块、`server/src/tasks.rs` 的 `TaskSet` 及 `Peer::new` 末位 `tasks: Arc<TaskSet>` 注入、`SharedStorage::region_has_state`、`RaftGroup` 窄接口（`metrics`/`client_write_ff`/vote/append_entries/install_snapshot/`shutdown`/`core_stop_reason`）及 `cfg(test)` raw 测试入口。
- peer 模块不再依赖 node（TASK-001 已消除回边）；`AGENTS.md` 注释禁令与不变量文档现行有效。

## Postconditions

- P1：Router 是唯一 Peer 注册表；NodeStorage 中不存在 PeerEntry、Peer map 或 `raft_groups` 表（引用 C1/C2）。
- P2：`stage` 后复制视图即可用（ready=false 可处理 vote/append/install_snapshot），业务 txn/range 在 register 前确定拒绝、register 后要求 ready+epoch；重复 stage/register fail-fast 不覆盖旧 Peer（引用 C1）。
- P3：`NodeStorage::start` 是 Peer 集合唯一启动入口，先全部 stage 后按 Region 顺序逐组 start/register，每组独立绝对期限；失败返回类型化错误且已创建资源可经 `NodeStorage::stop` 统一收尾（引用 C2）。
- P4：`NodeStorage::stop` 覆盖 close→关闭外部生产者→stop（错误继续剩余组）→TaskSet 稳定归零，幂等；Router 登记保留到 peer listener 退出后的 `finish_stop()`（引用 C2）。
- P5：`Peer::close/stop` 只作用于本组；close 与首次 enqueue、Waiting→Admitting、RevisionReject 重入、读 Advance 提交共用接纳门禁，关闭后未 admission 工作确定拒绝、已 admission 按真实结果结清、不产生替换提案（引用 C3/C4）。
- P6：构造/stage 仅核对静态描述与本地身份、Store 归属、成员描述有效性；start 返回与 register 核对实际完整 membership；三阶段门禁保留且 stage 不替代 register（引用 C1/C3）。

## Owns

- Router 单表语义、NodeStorage 与 Peer 的生命周期方法、close 接纳门禁、NodeStorage 复制窄入口与 `server/src/server/raft.rs` 的对应最小改写、bootstrap 启动路径到 `NodeStorage::start` 的过渡、上述范围内的单元测试改写。

## Does Not Own

- context 模块、TaskSet 与数据任务纳管、RaftGroup 窄接口与 `region_has_state`（TASK-001～003）。
- Server bind/run 编排、公共 API 导出切换、bootstrap 正式装配层（assemble/plan 的 `region_has_state` 分流）、心跳健康检查接线（TASK-005）。
- 测试系统性迁移、实现形状断言清理、活文档与统一验证（TASK-006）。

## Invariants

- `invariants.md`「Store 描述与 Peer 登记」：一个 Store 对同一 Region 至多一个描述、一个已登记 Peer；重复登记是装配不变量破坏，不得实现为可继续服务的拒绝分支；peer_id 三方一致于构造、start 返回、Router 登记三阶段核对；完整成员映射不只比较 voter ID。
- ADR-061 D2/D3/D4/D5：Router 单表与两阶段发布；对象拥有自己的构造与生命周期；Node.start 固定顺序（架构约束，非实现建议）；停止顺序与「stopping 只豁免预期 Fatal::Stopped」。
- ADR-061 D8：`PeerStartMode` 只作为启动计划与 `Peer::start` 参数，不进入 NodeContext、RegionMeta 或 Peer 长期字段。
- Spec R9：`PeerStartMode` 归 peer 模块、`pub(crate)`；`NodeStartError`/`NodeStopError`/`NodeRuntimeError`/`RaftStopError` 为 crate 内部类型化错误。
- `AGENTS.md`：代码不新增注释；迁移代码原样保留已有注释。

## Interfaces

- Consumes：TASK-001 `NodeContext`/描述校验/心跳 DTO；TASK-002 `TaskSet`、`TaskSetError`、`Peer::new` 注入签名；TASK-003 RaftGroup 窄接口、`cfg(test)` raw 测试入口；现有 `create_raft`、`start_bootstrap/start_join`、`RaftStartError`、`PeerError`。
- Produces：`Router::{stage, register, peer, peers, resolve, clear}`（`pub(super)`）、`NodeStorage::{start, stop, finish_stop, check_raft_groups, tasks, vote, append_entries, install_snapshot}`（`pub(crate)`）、`NodeStorage::registered_raft_group_for_test`（仅 `cfg(test)`）、`Peer::{start(mode, deadline), close, stop, core_stop_reason, assert_membership, vote, append_entries, install_snapshot}`、`Peer::raft_group_for_test`（仅 `cfg(test)`）、`PeerStartMode`、`NodeStartError`、`NodeStopError`、`NodeRuntimeError`、`RaftStopError`（均 crate 内部）。
- C1 Changes：`Router` 对外可见性不变（`pub(super)`）；`PeerState` 增加 `ready` 字段；`register` 语义从"唯一登记"改为"stage 后发布 ready"；`clear` 仅由 `finish_stop` 调用。
- C2 Changes：`NodeStorage` 删除 `create_peer/add_peer/raft_group` 及 `raft_groups` 字段；新增 `start/stop/finish_stop/check_raft_groups/tasks`、复制窄入口与 `cfg(test)` 的 `registered_raft_group_for_test`；`NodeStorage::new/store_meta/heartbeat_snapshot/txn/range` 签名不变。
- C3 Changes：`Peer::start` 签名固定为 `start(&self, mode: PeerStartMode, deadline: Instant) -> Result<(), RaftStartError>`；新增 `close(&self)`、`stop(&self) -> Result<(), RaftStopError>`、`core_stop_reason()` 与 `cfg(test)` 的 `raft_group_for_test()`；`RaftStopError::{Join { source: tokio::task::JoinError }, Fatal { source: openraft::error::Fatal<u64> }}`。
- C4 Changes：`PeerExecution` 私有结构新增共享接纳门禁与关闭状态；`pub(super)` 方法面不变。
- C5 Changes：`RaftService::route` 返回值以 Peer/窄入口派发取代 RaftGroup；`NodeStorage` 新增三个 `pub(crate)` 复制入口，请求/响应/错误类型与 TASK-003 RaftGroup 窄接口一致。
- C6 Changes：`bootstrap_node` 签名不变；`bootstrap/region.rs` 删除且 `bootstrap.rs` 删除 `mod region;`；`BootstrapError` 变体集合本任务不变（Region 映射复用现有变体）。
- C7 Changes：测试仅改装配路径与断言目标，不改变被测行为面。
- C1 Callers：`NodeStorage::{heartbeat_snapshot, txn, range, start, stop, finish_stop, check_raft_groups}` 与 `bootstrap_node` 过渡路径；`server/src/service/kv.rs` 的 KvStore 经 `NodeStorage::txn/range` 消费，无需修改。
- C2 Callers：`bootstrap_node`（过渡）与 TASK-005 的 `Server::run`；`finish_stop` 仅在 peer listener 退出后由过渡路径或 run 调用；当前 `bootstrap/region.rs` 的调用点随 C6 删除。
- C3 Callers：`NodeStorage::start/stop/check_raft_groups` 与 C5 复制入口；C7 所列测试调用点随新签名适配。
- C5 Callers：`server/src/server/raft.rs` 三个 RPC 处理器；PeerServer 生命周期消费归 TASK-005。
- C6 Callers：`bootstrap.rs::start`（保持调用 `bootstrap_node`，签名不变，仅删除 region 模块声明）；`tests/unit/service/kv.rs` 直接调用 `bootstrap_node`，签名不变无需修改。

## Allowed

- 编辑 C1～C7 列出的文件与符号；`server/src/node.rs` 内部私有 helper（如 RaftGroup/Peer 构造步骤拆分）由执行者决定。
- 在 C7 范围内改写与新增 `server/tests/unit/**` 中引用已删除符号或覆盖新语义的测试；可使用 start 失败留驻 stage、TASK-003 `cfg(test)` raw 入口构造真实场景。
- 运行 `cargo test --locked -p server`、`cargo check` 及单测子集命令佐证（最终统一验证归 TASK-006）。

## Ask First

- 需要修改 `server/src/{context.rs,tasks.rs,raft.rs,raft/log_store.rs,lib.rs,bin/server.rs}`、TASK-001～003 冻结签名，或 `bootstrap.rs` 中 C6 明确的 `mod region;` 删除以外的装配逻辑时。
- `close` 门禁需要在 `peer/execution.rs` 之外引入跨组共享状态，或需要改变 `PeerError` 公开变体集合时。
- 测试迁移需要新增生产测试钩子或配置开关时。

## Forbidden

- 复活 `create_peer/add_peer` 双注册路径或新增兼容 alias/shim；引入第二张 Peer 表。
- 修改 KV/TSO/MVCC/Raft 成员成形算法、日志/快照格式、deadline/permit/RevisionReject/OutcomeUnknown 语义、`PeerError` 既有错误分类。
- 修改 crate 根公共导出（`lib.rs` 切换归 TASK-005）。
- 新增注释、新增依赖、故障注入、mock、模拟集群或冒烟测试。
- 顺手重构无关代码或修改其他 Stage 文档。

## Verification

- V1：C1 → `server/tests/unit/node/router.rs`：stage 后复制查找命中且业务 resolve 返回 `Unavailable`；register 后业务可用且 epoch 严格相等沿用既有测试；重复 stage、重复 register、未 stage 的 register 均 fail-fast → `cargo test --locked -p server` 对应测试通过。
- V2：C2 → `server/tests/unit/node.rs`：计划缺失/多余 Region 返回 `NodeStartError::PlanMismatch`；部分启动失败（真实不可达成员 + 小 `region_start_timeout_ms`）返回 `Region` 错误且经 `NodeStorage::stop` 收尾（stop 后业务查找为 `Unavailable`，`finish_stop` 后为 RegionNotFound）；全部成功后真实写读、多 Region 隔离与心跳快照沿用既有断言。
- V3：C3/C4 → `server/tests/unit/peer.rs`：`start(PeerStartMode::Initialize)` pristine 成功且重复 start 返回原生 NotAllowed（迁移现有测试）；Join 分流经参数生效；`stop` 对已停组豁免 Stopped；close 后新的 txn/range 确定 `Unavailable`；已离队但尚未 admission 的写/读工作在 close 后确定拒绝；close 与 Waiting→Admitting 竞争时未 admission 工作不提交；RevisionReject 在 close 后不再产生替换提案；已 admission 工作按真实结果结清且 permit 不提前释放。全部场景使用真实任务与真实请求。
- V4：C1/C3 → `server/tests/unit/node.rs` 与 `router.rs`：构造/stage 阶段静态身份与 Store 归属不符 fail-fast（迁移 `test_add_peer_rejects_identity_mismatch`/`test_peer_new_rejects_identity_mismatch`）；register 期实际 membership 核对以源码审查与 stage 静态门禁测试覆盖（不以注入构造不可真实发生的 register 期偏差）。
- V5：架构合规 → 源码检查：`node.rs` 无 `raft_groups/PeerEntry/create_peer/add_peer` 残留；`server/src/server/raft.rs` 不再取得 `RaftGroup`；`grep` 无 `create_peer|add_peer|\.raft_group\(` 生产残留；逐组顺序与独立期限以 start 实现结构审查核验（ADR D4）。
- V6：C6 → `server/tests/unit/bootstrap.rs` 全部既有测试经过渡路径通过（行为不变）。

## Required Evidence

- 修改文件与符号列表（2026-10-21 实施）：
  - `node/router.rs`：`PeerState { peer, ready }`、`Router::{stage, register, peers, clear}`、ready 版 `resolve`；删除旧单阶段登记语义。
  - `node.rs`：删除 `raft_groups/create_peer/add_peer/raft_group`；新增 `NodeStartError/NodeStopError/NodeRuntimeError`、`start/stop/finish_stop/check_raft_groups/tasks/replication_peer/{vote,append_entries,install_snapshot}`、`registered_raft_group_for_test`、私有 `assemble_peer` 与 `stopping`。
  - `peer.rs`：`PeerStartMode`、`RaftStopError`、`start(mode, deadline)`、`close/stop/core_stop_reason/assert_membership/raft_group_for_test` 与复制转发。
  - `peer/execution.rs`：`AdmissionGate` 与 `PeerExecution::close`，首次 enqueue、写 Waiting→Admitting、RevisionReject 重入、读批次与 Advance 提交共用接纳门禁。
  - `server/raft.rs` 改经 NodeStorage 复制入口；`bootstrap/node.rs` 过渡到 `start(plan)` 并统一失败收尾；删除 `bootstrap/region.rs`；C7 测试迁移。
- 执行的命令与结果：
  - V1：`cargo test --locked -p server node::router`，3 passed/0 failed（stage/register/重复登记/epoch）。
  - V2/V3/V4/V6：`cargo test --locked -p server` 覆盖 PlanMismatch、真实不可达成员启动失败、stop/finish_stop 状态迁移、Initialize/Join、stop 豁免 Stopped、close 拒绝、身份门禁与 bootstrap 过渡；主模型复跑 197 passed/0 failed（4 suites）。
  - V5：主模型检索生产代码无 `create_peer/add_peer/raft_groups` 与 `server/raft.rs` 取得 `RaftGroup`；`start` 先全部 stage、后按序 start/register且每组独立期限。
  - 编译/风格：主模型执行 `cargo clippy --locked --workspace --all-targets -- -D warnings` 与 `cargo +nightly fmt -p server -- --check`，均通过；注释清理后复跑 router 测试与 fmt 通过。
- Contract deviation：
  1. stop 幂等语义修正为“重复调用不重复执行并返回 Ok”：`NodeStopError` 及其 source 冻结为非 Clone，无法向任意重复调用者重建首次错误；首次错误由唯一 run 收尾消费。C2 已同步。
  2. `NodeStorage::{check_raft_groups, tasks}` 在 TASK-005 接线前临时 `expect(dead_code)`；`TaskSet::next_completed` 与 `region_has_state/RaftStateError` 的既有临时 expect 保留。
  3. `NodeStopError` 沿用既有 large-enum 先例 `allow(lippy::large_enum_variant)`；`run_write_batch` 参数承载冻结语义，临时 `allow(clippy::too_many_arguments)`。
  4. close 后 RevisionReject 重入分支以源码审查验证：诚实 TSO 下生产路径的写提案 revision 永远高于已发布水位，真实 RevisionReject 需注入/mock 构造，属本 Stage 禁止项。
  5. 实现首版为新增 `Router::register` 写了两行文档注释，违反“不新增注释”；主模型验收发现后已删除并复跑测试/fmt。
- 与真实代码冲突的上游假设：none。

## Stop Conditions

- TASK-001～003 前置符号（NodeContext/TaskSet/窄接口/`region_has_state`/`cfg(test)` 入口）在源码中不存在或签名与本契约引用不符。
- 发现 Router 单表、三阶段身份门禁与 `invariants.md` 或 ADR-061 的强制语义存在不可调和冲突。
- 保持编译所需的修改超出 Allowed 范围（如必须改动 TASK-005 拥有的文件主体或冻结接口）。
- ADR、Spec、invariants、Task 之间对同一行为出现来源冲突。
