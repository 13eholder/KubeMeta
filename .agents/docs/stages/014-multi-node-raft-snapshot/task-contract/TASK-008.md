# Task Contract：单 voter → learner → voter 成形与 readiness

## Status

READY

已通过 READY 门禁。

## Task

- ID：TASK-008
- Source：[任务列表 TASK-008](../tasks/todo.md#task-008)，修订 1。
- Result：bootstrap 节点安全提升为 N voter，join 节点等待最终成员，超时有界且错误具名。

## Authority Sources

- Repository policy：`/home/zmy/work/k8s/KubeMeta/AGENTS.md`。
- ADR：[ADR-054](../docs/adr/ADR-054-multi-node-raft-network-snapshot.md) D01、D03。
- Spec：[Spec](../spec/multi-node-raft-snapshot.md) R03/R04、AC04、AC05。
- Interfaces：[interfaces](../spec/interfaces.md) S4.2。
- Depends on：TASK-005（PeerNode/RegionMeta）、TASK-006（TypeConfig/NetworkFactory）、TASK-007（入站/注册表/listener）。
- Input Revisions：ADR-054 2026-10-18；Spec 修订 1；interfaces 修订 1；Plan 修订 1；Task 修订 1。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-008/AC-01 | C1 / P1 | V1 |
| TASK-008/AC-02 | C2 / P2 | V2 |
| TASK-008/AC-03 | C3 / P3 | V3 |
| TASK-008/AC-04 | C1～C3 / P4 | V4 |
| TASK-008/AC-05 | C1、C2、C4 / P5 | V5 |

## Change Targets

### C1：bootstrap 成形

- File：`server/src/raft.rs`（修改）。
- Type / Structure：新增 `start_bootstrap(group, self_id, peers: &BTreeMap<u64, PeerNode>, deadline) -> Result<(), RaftStartError>`。
- Function / Method：`start_bootstrap`。
- Current Behavior：`start_single_voter(group, member)` 用 `BTreeSet` 初始化并只等待自身 leader。
- Target Behavior：用只含自身真实 `PeerNode` 的 `BTreeMap` 调用 `initialize`（禁止 `BTreeSet`，避免 `PeerNode::default()` 丢失 store/url）；等待自身 leader；对每个其他 target peer `add_learner(blocking=false)`；等待全部 learner matched ≥ leader last_log_index（有界）；一次 `ReplaceAllVoters(全部 peer)`；等待最终 membership；校验最终完整 peer_id→PeerNode 映射。leader 成形后 `ensure_linearizable`。
- Interface：I1。

### C2：join 等待

- File：`server/src/raft.rs`（修改）。
- Type / Structure：新增 `start_join(group, self_id, expected_peers: &BTreeMap<u64, PeerNode>, deadline) -> Result<(), RaftStartError>`。
- Function / Method：`start_join`。
- Current Behavior：无 join 路径。
- Target Behavior：不调用 `initialize`；等待 leader、applied、最终 membership 的完整 peer 映射等于 `expected_peers`（voter 集合为 keys）；期间收到 append 不报错；超时返回具名错误。
- Interface：I1。

### C3：RaftStartError

- File：`server/src/raft.rs`（修改）。
- Type / Structure：`Initialize`/`Linearizable` 的 `BasicNode` 改为 `PeerNode`；新增 `AddLearner { peer_id, #[source] source }`、`ChangeMembership { #[source] source }`、`CatchUp { peer_id }`、`MembershipWait { peer_id, #[source] source }`。
- Function / Method：不适用。
- Current Behavior：现有 `Config`/`New`/`Initialize`/`LeaderWait`/`Linearizable`。
- Target Behavior：不使用重复 `#[from]`（add_learner/change_membership 错误类型相同；MembershipWait 与 LeaderWait 同源）；调用点显式 `map_err` 保留操作上下文；错误保留 OpenRaft 来源。
- Interface：I2。

### C4：Peer::start 角色与 deadline

- File：`server/src/peer.rs`（修改）、`server/src/bootstrap/region.rs`（修改）、`server/src/bootstrap/node.rs`（修改期限来源）、`server/src/node.rs`（必要时）。
- Type / Structure：`Peer::start(&self, deadline: Instant) -> Result<(), RaftStartError>`。
- Function / Method：`Peer::start`、`bootstrap_region`、`bootstrap_regions`（期限构造）。
- Current Behavior：`Peer::start()` 固定 `start_single_voter`；`bootstrap_region` 只在 create/start 外层有 deadline；`bootstrap/node.rs` 使用常量 `REGION_START_TIMEOUT`。
- Target Behavior：角色由 `ctx.config.cluster.bootstrap` 决定；bootstrap 调 C1，join 调 C2；deadline 来源为 TASK-004 的 `RaftConfig.region_start_timeout_ms`（`bootstrap/node.rs` 的期限构造迁移，替换 `REGION_START_TIMEOUT`）并传入内部等待；`bootstrap_region` 在 create/start/add 各阶段保留期限判定；单 peer 走单 voter 兼容路径；start 后 `assert_identity` 保持。
- Interface：I3。

## Preconditions

- TASK-007 已保证入站注册表先于 `Peer::start`、peer listener 已 listen。
- `RegionMeta.peers` 是完整目标映射；`PeerNode` 与 Scheduler 记录一致。
- OpenRaft `initialize` 接受 `BTreeMap`；`add_learner`/`change_membership` 签名与 interfaces 一致。

## Postconditions

- P1：bootstrap 真实 PeerNode 初始化；learners 追上后一次提升；最终完整映射正确。
- P2：join 不 initialize；等待 leader/applied/最终映射；等待期 append 正常。
- P3：超时/成员错配/peer 不可达返回具名错误；不无限等待。
- P4：N=1 与现有单 voter 兼容；角色/期限正确。
- P5：leader 成形后线性读就绪；join 不调用；身份校验保持。

## Owns

- C1～C4；`server/src/bootstrap/node.rs` 的期限来源行；`server/tests/unit/raft.rs`、`server/tests/unit/peer.rs`、`server/tests/unit/bootstrap/region.rs` 的受影响用例。

## Does Not Own

- 入站/注册表/listener（TASK-007）；TypeConfig/NetworkFactory（TASK-006）；心跳/NotLeader（TASK-012/013）；Scheduler 拓扑（TASK-002/003/005）。

## Invariants

- 禁止 `initialize(BTreeSet<NodeId>)`；必须携带真实自身 PeerNode。
- 最终成员校验完整 peer_id→PeerNode，不只比较 voter ID。
- 角色只由 `config.cluster.bootstrap` 决定；join 不 initialize。
- 所有等待有界；错误具名且保留来源；不吞掉 peer 不可达。
- 单节点 `replicas=1` 行为保持。

## Interfaces

- Consumes：TASK-005 RegionMeta.peers；TASK-006 TypeConfig/NetworkFactory；TASK-007 入站/注册表。
- Produces：`start_bootstrap`、`start_join`、`Peer::start(deadline)`、扩展 `RaftStartError`。
- I1 Changes：两个启动函数签名见 interfaces S4.2。
- I2 Changes：错误变体使用 `#[source]`，不重复 `From`。
- I3 Changes：`Peer::start` 增加 deadline，按配置选择角色。
- Callers：`bootstrap/region.rs` 迁移调用；测试 fixture 使用单 voter 包装或真实 map。

## Allowed

- 修改 C1～C4；私有等待/匹配 helper、错误消息和测试组织由执行者决定。
- 为保持单节点测试提供 `start_single_voter` 包装（内部仍须使用真实 PeerNode 或明确仅测试语义）。

## Ask First

- 需要改变 OpenRaft 成员语义、引入 blocking add_learner、或修改 `RegionMeta.peers` 形状。
- 需要修改入站/TypeConfig/NetworkFactory 才能完成。

## Forbidden

- 用 `BTreeSet` 初始化；只校验 voter ID；无限等待；忽略成员错配。
- 让 join 节点调用 initialize；在非 leader 上调用 `ensure_linearizable`。
- 修改 Scheduler、MVCC、Server 心跳/NotLeader 或生成物。
- 新增生产注入钩子或测试专用分支改变语义。

## Verification

- V1：C1 → 三组真实 Raft `initialize(BTreeMap)`、add_learner、matched 等待、ReplaceAllVoters；断言最终完整 PeerNode 映射。
- V2：C2 → join 不 initialize、等待 leader/applied/最终映射；等待期 append 成功。
- V3：C3 → 超时、peer 不可达、成员错配返回具名错误；无重复 `From`；不无限等待。
- V4：C1～C3 → N=1 回归；角色/期限；最终映射与 RegionMeta 一致。
- V5：C1/C2/C4 → leader ensure_linearizable、join 不调用、身份校验。
- 集成后 `cargo test -p server`。

## Required Evidence

- 修改文件与符号列表。
- V1～V5 的命令、退出状态与关键断言结果。
- Contract deviation 或 `none`；与真实代码冲突的上游假设或 `none`。
- 与 TASK-006/007 的真实 socket 联调证据引用。

## Stop Conditions

- OpenRaft 的 `initialize(BTreeMap)`/`add_learner`/`change_membership` 行为与 interfaces 不一致。
- 入站注册表/listener 未按 TASK-007 交付，无法在等待期接收。
- 需要改变成员语义/RegionMeta 形状或无限等待才能通过。
