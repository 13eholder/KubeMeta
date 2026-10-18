# Task Contract：入站 Raft 服务、注册表与 peer listener

## Status

COMPLETED

已通过 READY 门禁。

## Task

- ID：TASK-007
- Source：[任务列表 TASK-007](../tasks/todo.md#task-007)，修订 1。
- Result：peer listener 先于 Raft 成形提供入站分发，learner 等待期可接收 append/snapshot。

## Authority Sources

- Repository policy：`/home/zmy/work/k8s/KubeMeta/AGENTS.md`。
- ADR：[ADR-054](../docs/adr/ADR-054-multi-node-raft-network-snapshot.md) D03、D04、D07。
- Spec：[Spec](../spec/multi-node-raft-snapshot.md) R03、AC04、AC08、AC09。
- Interfaces：[interfaces](../spec/interfaces.md) S1.3、S4.4、S5.3。
- Depends on：TASK-006（proto/出站/PeerNode TypeConfig）。
- Input Revisions：ADR-054 2026-10-18；Spec 修订 1；interfaces 修订 1；Plan 修订 1；Task 修订 1。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-007/AC-01 | C1 / P1 | V1 |
| TASK-007/AC-02 | C2 / P2 | V2 |
| TASK-007/AC-03 | C3 / P3 | V3 |
| TASK-007/AC-04 | C2、C3 / P4 | V4 |
| TASK-007/AC-05 | C1～C4 / P5 | V5 |
| TASK-007/AC-06 | C1 / P6 | V6 |

## Change Targets

### C1：入站 Raft 服务

- File：`server/src/server/raft.rs`（新增）、`server/src/server.rs`（修改，声明子模块并接线）。
- Type / Structure：`RaftService`/`RaftServer` 适配；实现 `kubemeta_proto::kubemeta::raft_server::Raft`。
- Function / Method：`vote`、`append_entries`、`install_snapshot`。
- Current Behavior：无入站 Raft 服务。
- Target Behavior：校验 envelope `cluster_id == StoreMeta.cluster_id`、`region_id` 存在于注册表、`to_peer_id` 等于本地 peer；按 region 取 `RaftGroup` 调用对应方法；结果按 TASK-006 envelope 编码；未知 region 返回 `Status::unavailable`；错投返回不可重试状态；不自动创建副本。
- Interface：I1。

### C2：Raft 实例注册表

- File：`server/src/node.rs`（修改）。
- Type / Structure：`NodeStorage` 新增私有 Raft 实例注册表（建议 `RwLock<BTreeMap<u64, RaftGroup>>`；精确同步原语由执行者决定）；新增 `pub(crate) fn raft_group(&self, region_id: u64) -> Option<RaftGroup>`。
- Function / Method：`NodeStorage::create_peer`、`NodeStorage::add_peer`、`NodeStorage::raft_group`。
- Current Behavior：`create_peer` 构造 RaftGroup 后直接返回；`add_peer` 只登记 Router；无入站入口。
- Target Behavior：`create_peer` 在 `RaftGroup` 构造成功后、`Peer::start` 前登记注册表；`add_peer` 仍只登记数据面 Router；注册表只读出口供入站服务使用；start 前数据面不可路由。
- Interface：I2。

### C3：peer listener 生命周期

- File：`server/src/bootstrap.rs`（修改，`start` 接线）、`server/src/bootstrap/node.rs`（修改）、`server/src/server.rs`（修改）。
- Type / Structure：`PeerServerHandle`（精确类型由执行者选择，必须可监督异常退出与 shutdown）；`Server` 持有句柄。
- Function / Method：`bootstrap::start`、`bootstrap_node`、`Server::new`、`Server::serve`。
- Current Behavior：`bootstrap::start` 只把 client socket/NodeStorage 交给 `Server::new`；`bootstrap_node` 不接受 peer socket；`Server` 只监督心跳。
- Target Behavior：`bootstrap::start` 把 TASK-004 已 bind 的 peer socket 传给 `bootstrap_node`，接收 `(Arc<NodeStorage>, PeerServerHandle)` 并把 handle 交给 `Server::new`；`bootstrap_node` 先 `peer_socket.listen`、启动受监督 Raft 服务，再创建/登记 Raft 实例；`Server::serve` 监督 peer server，异常退出终止节点，正常 shutdown 与 client listener 一并收束。
- Interface：I3。

### C4：入站限额与等待期入站

- File：`server/src/server/raft.rs`、`server/src/bootstrap/node.rs`（修改）。
- Type / Structure：tonic 服务 max decoding/encoding。
- Function / Method：`RaftService` 构造/服务注册。
- Current Behavior：无入站限额。
- Target Behavior：生产 `RaftServer` 显式设置 16 MiB max decoding/encoding；learner 在 `Peer::start` 等待期间可接收 append/install_snapshot（因为注册表先登记、listener 先启动）。
- Interface：I1/I3。

## Preconditions

- TASK-006 已提供 Raft proto、NetworkFactory、TypeConfig::Node。
- `NodeStorage::create_peer` 是唯一创建 RaftGroup 的生产入口。
- `Peer::start` 由 TASK-008 迁移；本任务不实现成形逻辑。

## Postconditions

- P1：入站 envelope 校验与分发正确；未知 region 可重试、不创建副本。
- P2：Raft 实例先于 `Peer::start` 入站；Router 后登记；数据面 start 前不可路由。
- P3：peer listener 先 listen 并受监督；异常退出终止节点；shutdown 收束。
- P4：learner 等待期可接收 append/snapshot。
- P5：真实收发/shutdown 用例通过。
- P6：生产入站 16 MiB 限额生效。

## Owns

- C1～C4；server/src/server.rs 与 server/raft.rs、node.rs注册表、bootstrap.rs::start的socket/handle接线、bootstrap/node.rs启动；授权server入站测试。必要消费者迁移还包括 tests/unit/node.rs 的重复登记语义用例、tests/unit/bootstrap.rs 的动态peer端口监听行为，以及 tests/unit/service/kv.rs 的两处 bootstrap_node 调用（传已bind socket并消费返回句柄）；不改业务请求语义。

## Does Not Own

- TypeConfig/NetworkFactory/create_raft（TASK-006）；Peer::start/成形（TASK-008）；SnapshotFile/策略（TASK-010）；心跳/NotLeader（TASK-012/013）；数据 Router 行为。

## Invariants

- peer listener listen 先于 Raft 实例创建/入站登记；Raft 实例先于 `Peer::start`；Router 在 start 成功后登记。
- 入站只分发到已登记 region；不因未知 region 创建副本。
- 数据面 Router 在 start 前不可路由；注册表与 Router 分离。
- 不新增 raft→node/scheduler 依赖；入站适配在 server 层。

## Interfaces

- Consumes：TASK-006 的 proto/TypeConfig/NetworkFactory；`Peer::start` 的现有/目标签名。
- Produces：`RaftService`、`NodeStorage::raft_group`、`PeerServerHandle`、`Server` 监督。
- I1 Changes：新增入站服务；envelope 校验/编码。
- I2 Changes：注册表与 `raft_group`；`create_peer`/`add_peer` 行为。
- I3 Changes：`bootstrap::start` 传递 peer socket/handle；`bootstrap_node` 先 listen/启动服务；`Server` 监督。
- Callers：`bootstrap::start` 由本任务接线；TASK-004 只 bind peer socket，TASK-005 负责 discovery 段，TASK-007 负责把 socket 送入 `bootstrap_node`/`Server`；TASK-008 依赖入站可用。

## Allowed

- 修改 C1～C4；私有注册表类型、handle 类型、错误映射与测试组织由执行者决定。
- 在 `server/src/server.rs` 增加子模块声明与最小接线。
- server 的 raft 子模块保持私有，PeerServer 通过 server 根最小 re-export，bootstrap 只经根消费；NetworkFactory 不为测试扩大生产出口，必要时仅添加 cfg(test) 根测试出口。监听顺序保持目录/DB/NodeStorage → peer listen/serve → create/start。

## Ask First

- 需要修改 Raft proto/TypeConfig、Peer::start 或数据 Router 语义。
- 需要新增公共 Server API 或改变 shutdown 约定。

## Forbidden

- 在 Router 登记前让数据请求可路由；在 `Peer::start` 后才登记 Raft 实例。
- 未知 region 自动创建 Peer/副本；静默忽略错投 envelope。
- 把 peer server 错误塞进 `BootstrapError` 而不监督。
- 修改 Scheduler、raft/mvcc 内部或生成物（除 Raft proto 生成物由 TASK-006）。

## Verification

- V1：C1 → `server/tests/unit/server/raft.rs` 的合法分发、未知 region、错 cluster/region/to_peer；真实 tonic 收发。
- V2：C2 → `create_peer` 先登记、`add_peer` 后 Router；`raft_group` 只读；start 前数据路由失败。
- V3：C3 → `bootstrap_node` 先 listen/启动服务；peer server 异常退出终止节点；shutdown 收束。
- V4：C2/C3 → learner 等待期可接收 append/snapshot（与 TASK-008 联调）。
- V5：C1～C4 → 真实收发/shutdown 用例；`cargo test -p server`。
- V6：C1 → 生产 `RaftServer` max encoding/decoding = 16 MiB；配置检查。
- 架构检查：无 raft→node/scheduler 依赖；Router/注册表顺序正确。

## Required Evidence

- 修改：server.rs根出口/监听监督；server/raft.rs 的 RaftService/PeerServer/PeerIo/PeerConnections/CloseConnections/encode/decode；node.rs 的 raft_instances/raft_group/create_peer登记；bootstrap.rs::start、bootstrap/node.rs监听/失败收束；授权unit/node/bootstrap/server/raft及service/kv生命周期fixture。
- V1～V6：proto构建成功（artifact://172）；第四次 `cargo test -p server`退出0，153库+12真实socket集成（165项）通过（artifact://178）。真实入站三RPC/RemoteError、注册与Router门禁、生产三节点、16MiB双侧限额、正常/取消/启动失败的半握手socket关闭全部通过。
- R2Reviewer最终合并correct（0.97），无未关闭发现；主agent已读全部私有连接取消/关闭实现与根出口。TASK-006快照配置实际传输子项仍待010，不计为本任务已安装有效快照。
- Contract deviation：补纳入service/kv.rs、node/bootstrap fixtures的最小消费者迁移；为已发现真实半握手挂起增加私有IO取消/登记，接口与原启动source不变；已同步差异。错误上游假设：none。

## Stop Conditions

- `create_peer` 无法在 Peer::start 前暴露 RaftGroup 而不破坏现有所有权。
- tonic 服务无法在 bootstrap 阶段启动/监督。
- 需要修改 Peer::start 或数据 Router 才能完成。
