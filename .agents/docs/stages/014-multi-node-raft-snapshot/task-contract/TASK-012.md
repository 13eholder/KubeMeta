# Task Contract：leader-only 心跳与 client listener 门禁

## Status

COMPLETED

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
- Input Revisions：ADR-054 2026-10-18 D06/D07；Spec修订1；interfaces修订2 S7.1（形状未变）；Plan/Task修订1。TASK-010构造迁移已交接并通过181项server测试；分派前按冻结共享输入重新核验READY。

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

- C1～C4；node.rs心跳类型、peer.rs::heartbeat_snapshot、server.rs心跳/门禁、scheduler.rs心跳DTO、tests/unit/server.rs与scheduler.rs；现有tests/unit/node.rs和peer.rs的心跳行为用例最小迁移。HeartbeatSnapshot与采集调用方已由rust-analyzer核对；只改心跳目标，不改PeerError/执行路径（随后TASK-013拥有）。
- `server/tests/unit/scheduler/test_support.rs` 仅记录真实RegionHeartbeat请求，以及既有Proxy的Tso/GetRegion转发，支持真实角色/写入场景；不新增drop/delay/fake响应模式，不修改StoreHeartbeat既有语义。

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

- 修改node/peer心跳类型与采集、server.rs的heartbeat_identity/is_heartbeat_leader/listener_gate_open/guarded_by_leadership/region_heartbeat_loop/wait_for_region_change/DTO转换、scheduler.rs输入/编码；授权node/peer/server/scheduler测试与Proxy观测转发；新增server/cluster.rs共享真实三Store fixture。
- V1～V5：`cargo test -p server -p scheduler`退出0（artifact://383），174项Scheduler+191项Server，共365通过；真实记录证明仅leader上报、完整成员与leader Store、进度排除self、F与实际写revision相等；正常elect后的实际新leader首报、验证/旧错误回归通过。
- V4为真实角色变化驱动同生产guard释放pending operation，加follower gate及真实TCP listener联合证据；建流和ACK两处接线均已核对，未制造或声称观测wire延迟ACK。R3Reviewer明确认可方案并按本次运行验收correct（0.97）。
- Contract deviation：补Proxy与共享真实fixture最小权限；旧非法TSO/未登记/串行启动fixture、纯编码与默认方向绑定已修/删，不弱化生产不变量。错误上游假设none；只读快照无Scheduler DTO，StoreHeartbeat语义不变。

## Stop Conditions

- Scheduler 心跳 schema/校验无法表达完整 peers/progress。
- `RaftMetrics` 无法提供 leader store/progress 所需信息。
- 需要修改成员语义或 client listener 生命周期才能完成。
