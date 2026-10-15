# Task Contract：动态身份装配与 HeartbeatSnapshot

## Status

COMPLETED

## Task

- ID：TASK-003
- Source：`../tasks/todo.md` 的 TASK-003（动态身份装配与 HeartbeatSnapshot）。
- Result：peer_id 真实贯穿 OpenRaft NodeId 与唯一 voter，三方一致性门禁落地，node 根导出只读 HeartbeatSnapshot。

## Authority Sources

- Repository policy：`AGENTS.md`（代码不新增注释）；`.agents/docs/architecture/invariants.md`（TASK-001 迁移后）的 peer_id 三方一致性门禁、装配顺序（先描述、再 create_peer、start、add_peer）。
- ADR：`../docs/adr/ADR-052-cold-start-scheduler-integration.md` D3（peer_id 作 OpenRaft NodeId，store_id 仅承载节点）。
- Spec：`../spec/integration.md` 修订3「Server 合同」RegionMeta/快照条目；`../tasks/plan.md` 共享冻结语义 S2、S3。
- Depends on：TASK-001。
- Input Revisions：Spec 修订3；Plan S2/S3（本任务产出方）；scout 符号清单 2026-10-16（global_ctx.rs:27-68、node.rs:35-48、peer.rs:83-110、raft.rs:75-101）。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-003/AC-01 | C1, C3, C4 / P1 | V1 |
| TASK-003/AC-02 | C2 / P2 | V2 |
| TASK-003/AC-03 | C2 / P3 | V3 |
| TASK-003/AC-04 | C3, C4 / P1 | V4 |

## Change Targets

### C1：RegionMeta 增 peer_id

- File：`server/src/node/global_ctx.rs`（修改）
- Type / Structure：`RegionMeta`（增 `peer_id: u64` 字段）
- Function / Method：`RegionMeta::interval`（签名变化）
- Current Behavior：`RegionMeta { key_range, epoch }`；`interval(start: Bytes, end: Bytes) -> Self`。
- Target Behavior：`RegionMeta { key_range, epoch, peer_id }`；`RegionMeta::interval(start: Bytes, end: Bytes, peer_id: u64) -> Self`（S2）；`add_region` 现有 fail-fast 规则不变。
- Interface：见 Interfaces C1。

### C2：一致性断言与快照出口

- File：`server/src/node.rs`（修改）；`server/src/node/router.rs`（修改）
- Type / Structure：`HeartbeatSnapshot`（拟新增，`pub(crate)`）
- Function / Method：`NodeStorage::create_peer`（改读取来源）；`NodeStorage::add_peer`（增断言）；`NodeStorage::heartbeat_snapshot`（拟新增）；`Router::peer` 或等价内部只读出口（拟新增，`pub(super)`）
- Current Behavior：`create_peer` 断言 Region 已描述后创建 Raft（经 create_raft(store_id, ...)）；`add_peer` 直接 Router 注册；无快照出口；`Router` 的 peers 与 `resolve` 私有，node.rs 无法读取已登记 Peer。
- Target Behavior：
  - `create_peer` 从 `RegionMeta.peer_id` 取值传给 `create_raft` 并构造 `Peer`（带 peer_id）。
  - `Router` 增内部只读出口（拟新增 `pub(super) fn peer(&self, region_id: u64) -> Option<Peer>` 或等价），仅返回已登记 Peer 克隆，不改变注册语义；`heartbeat_snapshot` 经该出口取 Peer。
  - 三阶段一致性断言（fail-fast panic，不返回普通错误）：`Peer::new` 构造时核对 RegionMeta.peer_id == 入参 peer_id == 新建 raft metrics id；`Peer::start` 成功返回前核对同一三方等式；`NodeStorage::add_peer` 登记前再次核对同一等式。
  - `HeartbeatSnapshot { region_id: u64, peer_id: u64, epoch: RegionEpoch, leader_id: Option<u64>, leader_term: u64, watermark: i64, leader_last_log_index: Option<u64> }`（S3）。
  - `pub(crate) fn heartbeat_snapshot(&self, region_id: u64) -> HeartbeatSnapshot`：原子汇集 raft metrics（leader/term/last log）与 applied watermark；未选主时 `leader_id` 为 `None`；未注册 Region 为内部装配违反，fail-fast。
- Interface：见 Interfaces C2。

### C3：Peer 持有 peer_id

- File：`server/src/peer.rs`（修改）
- Type / Structure：`Peer`（增 `peer_id: u64` 字段）
- Function / Method：`Peer::new`（增参并增构造断言）；`Peer::start`（改 voter 来源并增成功后断言）
- Current Behavior：`Peer { region_id, ctx, raft_group, permits }`；`start` 以 `ctx.store_meta.store_id` 调 `start_single_voter`。
- Target Behavior：`Peer` 携带 `peer_id`；`Peer::new` 构造时核对入参 peer_id、`ctx.store_meta` 中该 Region 的 RegionMeta.peer_id 与新建 raft metrics id 三方一致（fail-fast）；`Peer::start` 以 `self.peer_id` 初始化唯一 voter，成功返回前核对同一三方等式（fail-fast）；其余行为（permits、命令入口、范围门禁）不变。
- Interface：见 Interfaces C3。

### C4：create_raft 参数语义

- File：`server/src/raft.rs`（修改）
- Function / Method：`create_raft`、`start_single_voter` 调用处
- Current Behavior：`create_raft(store_id: u64, region_id: u64, storage)`，`Raft::new(store_id, ...)`。
- Target Behavior：`create_raft(peer_id: u64, region_id: u64, storage)`，`Raft::new(peer_id, ...)`（S2）；形参重命名，无行为分支变化。
- Interface：见 Interfaces C4。

### C5：单元测试与 S1/S2 消费迁移

- File：`server/tests/unit/` 下 node/peer/raft/router 镜像文件（修改）；`server/src/node.rs::test_support`（修改，与 C2 同文件）
- Target Behavior：覆盖三阶段断言各自的通过路径与故意错配 fail-fast（构造、start、登记三落点各一）、snapshot 字段与真实 raft 状态一致（含未选主 None）、voter 初始化使用 peer_id 而非 store_id；`test_support::configs` 及上述镜像中对 `Config::new` 旧签名与 `config.node.cluster_id/member_id` 的消费迁移到 S1 新签名（显式固定元数据装配，值域合法即可）。
- Interface：不适用。

## Preconditions

- TASK-001 完成（invariants 已含 peer_id 门禁表述）；S2/S3 已在 Plan 冻结。

## Postconditions

- P1：OpenRaft NodeId 与唯一 voter 均为 peer_id；store_id 在 raft/peer 路径不再作为 NodeId 或 voter 成员出现。
- P2：构造、start 成功、登记前三阶段三方一致性断言（RegionMeta.peer_id == Peer.peer_id == raft metrics id）均存在，错配 fail-fast 且三落点各有测试。
- P3：server 可经 `NodeStorage::heartbeat_snapshot` 取得 S3 全部字段的真实值。

## Owns

- RegionMeta/Peer/raft 的身份装配、三阶段一致性断言、Router 内部只读出口、快照出口、node.rs::test_support 与 node/peer/raft/router 单元测试（含 S1/S2 消费迁移）。

## Does Not Own

- scheduler 模块与心跳 RPC（TASK-004）；Snapshot→DTO 转换（TASK-004）；配置结构（TASK-002）；tests/unit/service 镜像的 S1/S2 消费（归 TASK-005）；`server/tests/server.rs`；bootstrap 启动顺序（TASK-004，但本任务须保持 create_peer/start/add_peer 调用约定不变）。

## Invariants

- invariants（迁移后）：装配顺序（先描述、create_peer、start、add_peer）不变；描述发布后不可变；peer_id 与 region_id 不得交叉使用。
- `AGENTS.md`：代码不新增注释。

## Interfaces

- Consumes：`StoreMeta::add_region`、`Router::register`（现有，语义不变）。
- Produces：S2、S3。
- C1 Changes：`RegionMeta::interval` 增第三参 `peer_id: u64`；`RegionMeta` 增字段。
- C1 Callers：`server/src/bootstrap.rs`（固定 Region 装配，TASK-004 重写该调用，本任务不合入前可暂不编译）；tests/unit 相关构造点（node/peer/raft/router 镜像归本任务 C5；tests/unit/service 镜像归 TASK-005）。
- C2 Changes：`NodeStorage` 增 `heartbeat_snapshot`；`Router` 增 `pub(super)` 只读 Peer 出口（仅供 node.rs 汇集快照，不扩大可见性）；`create_peer`/`add_peer` 签名不变。
- C2 Callers：`server/src/bootstrap/region.rs`（签名不变，无需修改）；`server/src/server.rs`（TASK-004 消费快照）。
- C3 Changes：`Peer::new` 增 `peer_id: u64` 参数。
- C3 Callers：`server/src/node.rs::create_peer`（本任务 C2 同步）。
- C4 Changes：`create_raft` 第一形参语义 store_id → peer_id（重命名）。
- C4 Callers：`server/src/node.rs::create_peer`（本任务 C2 同步）。

## Allowed

- 修改 C1～C5 列出文件；断言与快照汇集的内部实现由执行者决定。

## Ask First

- 需要改 Router 注册语义或 StoreMeta 公开行为（只读出口不在此列）；需要把快照字段扩展到 S3 之外；需要修改 bootstrap/server 才能闭合。

## Forbidden

- 把 store_id 继续用作 NodeId/voter；为兼容保留双身份路径或别名；新增注释；穿透修改 scheduler crate 或 client/go；将快照改为可变或加锁共享可写状态。

## Verification

- V1：AC-01 → C5 测试：voter 初始化成员等于 peer_id、Raft metrics id 等于 peer_id（集成波次执行）。
- V2：AC-02 → C5 错配测试：构造、start 成功、登记前三落点各一个故意错配场景 → panic（should_panic 或等价）。
- V3：AC-03 → C5 快照测试：起真实单 voter Raft 后比对 leader/term/watermark/last_log；未选主时 leader_id 为 None。
- V4：AC-04 → grep：`server/src/raft.rs`、`server/src/peer.rs` 中 `store_id` 不再进入 `Raft::new`/`start_single_voter` 实参。
- V5：范围 → `jj diff --summary` 仅限 C1～C5 文件。

## Required Evidence

- 修改文件与符号列表
- 测试符号与覆盖点对照
- Contract deviation，或 `none`
- 与真实代码冲突的上游假设，或 `none`
（2026-10-16 验收：S2/S3 落地，voter 与 Raft metrics id 均为 peer_id、store_id 零残留（V4 grep 由执行者执行）；三阶段断言经 `Peer::assert_identity` 三方等式 fail-fast，构造/start/登记三落点各有 should_panic 错配测试；快照字段与真实 raft 状态比对测试就位。执行者申报一处注释改写：`test_support::configs` 注释中被 S1 直接作废的「非零身份」表述，按 Spec 注释例外「等被动态 ID 作废的 Rust 注释」条款接受，已登记 Stage 差异表。cargo test 归集成波次；deviation `none`。）
（2026-10-16 审查修复扩展：合并对抗审查 I3 裁定后，在 global_ctx.rs 的 RegionMeta 上新增只读出口 `interval_bounds`（消除 server→command 白名单外依赖边），属本契约封口后的审查修复性扩展，语义只读、无注释；主模型批准并登记 Stage 差异表。）

## Stop Conditions

- raft metrics/applied watermark 无法在不改 openraft 适配层的情况下原子取得（报告具体缺失 API）。
- 断言落点与装配顺序不变量冲突。
- scout 符号清单与真实代码不符。
