# Task Contract：leader-only 心跳与 client listener 门禁

## Status

READY

已通过 READY 门禁。

## Task

- ID：TASK-012
- Source：[任务列表 TASK-012](../tasks/todo.md#task-012)，修订 1。
- Result：只有当前 leader 上报完整 Region 心跳，client listener 按 leader/follower 分层就绪。

## Authority Sources

- Repository policy：`/home/zmy/work/k8s/KubeMeta/AGENTS.md`。
- ADR：[ADR-054](../docs/adr/ADR-054-multi-node-raft-network-snapshot.md) D06、D07。
- Spec：[Spec](../spec/multi-node-raft-snapshot.md) R09、AC15、AC16、AC18。
- Interfaces：[interfaces](../spec/interfaces.md) S2.3、S7.1。
- Depends on：TASK-003（Scheduler 心跳校验）、TASK-008（成形/成员收敛）、TASK-010（`create_raft` 调用点迁移的 `node.rs` 写集顺序）。
- Input Revisions：ADR-054 2026-10-18；Spec 修订 1；interfaces 修订 1；Plan 修订 1；Task 修订 1。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-012/AC-01 | C1 / P1 | V1 |
| TASK-012/AC-02 | C2 / P2 | V2 |
| TASK-012/AC-03 | C3 / P3 | V3 |
| TASK-012/AC-04 | C4 / P4 | V4 |
| TASK-012/AC-05 | C1～C4 / P5 | V5 |

## Change Targets

### C1：协议无关心跳快照

- File：`server/src/node.rs`（修改）、`server/src/peer.rs`（修改 `heartbeat_snapshot`）。
- Type / Structure：新增 `HeartbeatPeer { peer_id, store_id }`、`HeartbeatProgress { peer_id, matched_index }`；扩展 `HeartbeatSnapshot { region_id, peer_id, store_id, epoch, peers, leader_id, leader_store_id, leader_term, watermark, leader_last_log_index, progress }`。
- Function / Method：`Peer::heartbeat_snapshot`（`server/src/peer.rs` 读取 metrics）、`NodeStorage::heartbeat_snapshot`。
- Current Behavior：快照只有单 peer、自身 progress；watermark 用 `last_applied().index`。
- Target Behavior：完整 peers（来自 membership_config）、leader store（membership 映射）、progress（来自 replication，不含自身）、watermark 用 `AppliedView::watermark()`；类型在 node 侧，不引用 Scheduler DTO。
- Interface：I1。

### C2：leader-only 心跳循环

- File：`server/src/server.rs`（修改）。
- Type / Structure：`region_heartbeat_loop`。
- Function / Method：`region_heartbeat_loop`。
- Current Behavior：每节点建立流并发送，progress 只放自己；`ready` 在任意节点首 ACK 后触发。
- Target Behavior：发送前校验 `metrics.current_leader == Some(self_peer_id)`；follower 不建立/不发送；leader/term 变化立即上报；间隔内 1 秒 tick 检查变化；leader 切换后新 leader 建立/重建流。
- Interface：I2。

### C3：心跳 DTO 转换

- File：`server/src/scheduler.rs`（修改）。
- Type / Structure：`RegionHeartbeatInput` 增加 `peers`、`leader_store_id`、`progress`；`encode_region_heartbeat`。
- Function / Method：`region_heartbeat_input`（`server/src/server.rs`）、`encode_region_heartbeat`。
- Current Behavior：只上报自身 peer，leader_last_log_index 用本节点 metrics。
- Target Behavior：peers 按 peer_id 升序；progress 只来自 leader replication 目标（不含自身）；leader store 正确；Scheduler 静态 peers 校验通过；follower 不发送。
- Interface：I3。

### C4：client listener 门禁

- File：`server/src/server.rs`（修改）。
- Type / Structure：`Server::serve` 的 ready 逻辑。
- Function / Method：`Server::serve`。
- Current Behavior：所有节点等待本地 region heartbeat 首 ACK 后 listen client。
- Target Behavior：leader 等首次 RegionHeartbeat ACK；follower 在成员收敛后直接 listen；leader 在 ACK 前失去 leadership 时按 follower 路径 listen；不得死等。
- Interface：I4。

## Preconditions

- TASK-008 已完成成员收敛；`Peer::start` 返回后 Router 已登记。
- Scheduler `region_heartbeat` 接受完整 peers/progress 并做静态记录校验。
- `AppliedView::watermark()` 可用；`RaftMetrics.membership_config/replication/current_leader` 可读。

## Postconditions

- P1：心跳快照协议无关、完整、watermark=F。
- P2：仅 leader 发送；follower 不覆盖；切换首报。
- P3：心跳 DTO 完整、progress 正确、Scheduler 校验通过。
- P4：client listener 门禁分层；失势不死等。
- P5：leader/follower/切换/水位测试通过。

## Owns

- C1～C4；`server/src/node.rs` 心跳类型、`server/src/peer.rs::heartbeat_snapshot`、`server/src/server.rs` 心跳/门禁、`server/src/scheduler.rs` 心跳 DTO、`server/tests/unit/server.rs`、`server/tests/unit/scheduler.rs`。

## Does Not Own

- Scheduler 静态记录/校验（TASK-003）；Raft 成形（TASK-008）；NotLeader/Go client（TASK-013）；快照（TASK-010/011）；StoreHeartbeat。

## Invariants

- 只有 leader 发送 RegionHeartbeat；follower 不发送。
- `HeartbeatSnapshot` 不引用 Scheduler DTO；node 不依赖 scheduler。
- watermark 等于 AppliedView F，不用 last_applied index 代替。
- peers 按 peer_id 规范化；progress 不伪造、不含自身。
- client listener 不得因 follower 不发送心跳而死等。

## Interfaces

- Consumes：`RaftMetrics`、`AppliedView`、Scheduler `region_heartbeat`。
- Produces：`HeartbeatPeer`/`HeartbeatProgress`/`HeartbeatSnapshot`、leader-only loop、`RegionHeartbeatInput`、client gate。
- I1 Changes：node 侧心跳类型与快照字段。
- I2 Changes：leader-only 循环与 1 秒变化检查。
- I3 Changes：Scheduler 心跳输入/编码。
- I4 Changes：`Server::serve` 门禁。
- Callers：`Peer::heartbeat_snapshot`、`NodeStorage::heartbeat_snapshot`、`Server::serve`。

## Allowed

- 修改 C1～C4；变化检测 tick、流重建、错误消息与测试组织由执行者决定。
- 为保持编译迁移 `region_heartbeat_input`/`encode_region_heartbeat` 调用点。

## Ask First

- 需要修改 Scheduler 心跳 schema/静态校验、Raft 成员语义或 client listener 生命周期。
- 需要改变 watermark 来源或 progress 语义。

## Forbidden

- follower 发送 RegionHeartbeat；用本地 last_log_index/空 progress 覆盖 Scheduler。
- node 直接引用 `scheduler::PeerInput`/`PeerProgressInput`。
- watermark 用 last_applied index；伪造 progress；修改 NotLeader/快照。
- 让 follower 等待本地心跳 ACK；无限等待。

## Verification

- V1：C1 → `HeartbeatSnapshot` 完整 peers/leader store/progress、watermark=F；node 无 scheduler DTO 依赖。
- V2：C2 → leader 发送，follower 静默；leader/term 变化立即上报；切换后新 leader 上报。
- V3：C3 → peers 顺序/progress 子集/leader store；Scheduler 校验通过。
- V4：C4 → leader 首 ACK 后 listen；follower 成员收敛后 listen；ACK 前失势按 follower 路径。
- V5：C1～C4 → leader/follower/切换/水位测试；`cargo test -p server`/`scheduler`。
- 架构检查：node 不 import scheduler；follower 不发心跳；watermark 来源正确。

## Required Evidence

- 修改文件与符号列表。
- V1～V5 的命令、退出状态与关键断言结果。
- Contract deviation 或 `none`；与真实代码冲突的上游假设或 `none`。
- 真实 leader/follower 心跳日志或 Scheduler 记录证据。

## Stop Conditions

- Scheduler 心跳 schema/校验无法表达完整 peers/progress。
- `RaftMetrics` 无法提供 leader store/progress 所需信息。
- 需要修改成员语义或 client listener 生命周期才能完成。
