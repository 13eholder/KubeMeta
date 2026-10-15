# Task Contract：快照分块传输与 learner 追赶

## Status

READY

已通过 READY 门禁。

## Task

- ID：TASK-011
- Source：[任务列表 TASK-011](../tasks/todo.md#task-011)，修订 1。
- Result：日志 purge 后，learner 可通过真实 gRPC install_snapshot 追平并继续接收日志。

## Authority Sources

- Repository policy：`/home/zmy/work/k8s/KubeMeta/AGENTS.md`。
- ADR：[ADR-054](../docs/adr/ADR-054-multi-node-raft-network-snapshot.md) D04、D05、D08。
- Spec：[Spec](../spec/multi-node-raft-snapshot.md) R08、AC14。
- Interfaces：[interfaces](../spec/interfaces.md) S5.2、S5.3、S6.1、S6.3。
- Depends on：TASK-007（入站/注册表）、TASK-010（SnapshotFile/状态机/策略）。
- Input Revisions：ADR-054 2026-10-18；Spec 修订 1；interfaces 修订 1；Plan 修订 1；Task 修订 1。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-011/AC-01 | C1、C2 / P1 | V1 |
| TASK-011/AC-02 | C3 / P2 | V2 |
| TASK-011/AC-03 | C1、C2、C4 / P3 | V3 |
| TASK-011/AC-04 | C3、C4 / P4 | V4 |
| TASK-011/AC-05 | C1～C4 / P5 | V5 |

## Change Targets

### C1：出站 install_snapshot

- File：`server/src/raft/net.rs`（修改）。
- Type / Structure：`RaftNetwork::install_snapshot`。
- Function / Method：`install_snapshot`。
- Current Behavior：TASK-006 已实现基础出站 RPC；尚无 purge 后 learner 快照追赶的联调与 mismatch/reset 边界。
- Target Behavior：在 TASK-006 基础上联调按 `RPCOption.snapshot_chunk_size` 发送 chunk、envelope、bincode 请求、`RaftError<u64, InstallSnapshotError>` 响应与 TASK-006 限额/TTL；不重写基础 RPC。
- Interface：I1。

### C2：入站快照分发

- File：`server/src/server/raft.rs`（修改）。
- Type / Structure：`RaftService::install_snapshot`。
- Function / Method：`install_snapshot` handler。
- Current Behavior：TASK-007 的基础分发（按 TASK-007 交付状态）。
- Target Behavior：校验 envelope/region/to_peer；从注册表取 group；调用 `raft.install_snapshot`；编码结果；未知 region 可重试；服务端 16 MiB 限额保持。
- Interface：I2。

### C3：真实 socket 追赶测试

- File：`server/tests/` 新集成用例（新增）。
- Type / Structure：测试 harness。
- Function / Method：不适用。
- Current Behavior：无快照传输用例。
- Target Behavior：真实 localhost tonic listener；leader 预写日志、构建快照并 purge；启动/加入空 learner；learner 安装快照后 data/watermark/applied 一致；后续 append 正常。
- Interface：I3。

### C4：mismatch/reset 与失败边界

- File：`server/src/raft/net.rs`、`server/src/server/raft.rs`、`server/tests/` 新快照集成用例（修改/新增）。
- Type / Structure：快照分块 offset/done/snapshot_id 的传输/接收边界。
- Function / Method：install_snapshot 传输/handler；不修改状态机 install 实现。
- Current Behavior：TASK-010 已提供状态机接收/安装/临时文件清理；尚无真实传输联调。
- Target Behavior：offset/done/snapshot_id 不匹配时由 OpenRaft core/snapshot_transport 重试/重置；集成用例断言安装失败不发布部分状态、临时文件清理、不静默成功。若断言暴露状态机缺陷，停止并回到 TASK-010，不在本任务修改 `state_machine.rs`。
- Interface：I4。

## Preconditions

- TASK-010 已实现 SnapshotFile/Builder/Installer/policy/purge。
- TASK-007 已实现入站服务/注册表/listener。
- OpenRaft 未启用 `generic-snapshot-data`；`install_snapshot` 方法可用。
- 测试允许真实 localhost socket；不做故障注入。

## Postconditions

- P1：出站/入站 install_snapshot 联通，分块与 envelope 正确。
- P2：真实 socket 下 purge 后 learner 通过快照追平；数据/水位一致。
- P3：mismatch/reset/失败不留下部分状态。
- P4：安装后 applied/membership 使后续 append 正常。
- P5：无 mock 网络/故障注入；真实 listener 证据。

## Owns

- C1～C4；`server/src/raft/net.rs` 的快照分支；`server/src/server/raft.rs` 的快照 handler；`server/tests/` 新快照集成用例。

## Does Not Own

- SnapshotFile/Builder/Installer/策略（TASK-010）；入站基础服务/注册表（TASK-007）；Peer 成形（TASK-008）；心跳/NotLeader；MVCC records（TASK-009）。

## Invariants

- 快照安装失败不得部分发布；临时文件清理。
- 分块 offset/done/snapshot_id 语义遵循 OpenRaft；不得静默丢弃。
- 测试使用真实 localhost listener，不用 mock 回声/故障注入。
- 日志 purge 后必须以快照追赶，不能假设 append 可完成。

## Interfaces

- Consumes：TASK-010 `SnapshotFile`/`get_current_snapshot`/`install_snapshot`；TASK-007 入站服务/注册表；TASK-006 错误映射/限额。
- Produces：真实 install_snapshot 传输与 learner 追赶证据。
- I1 Changes：出站 install_snapshot 实现。
- I2 Changes：入站 handler 实现。
- I3 Changes：新集成测试；不改生产语义。
- I4 Changes：mismatch/reset/失败边界；不新增协议字段。
- Callers：TASK-014 e2e 可复用真实快照场景。

## Allowed

- 修改 C1～C4；测试 harness、listener 端口、临时目录组织由执行者决定。
- 在 `server/src/server/raft.rs` 补充快照 handler 的最小接线。

## Ask First

- 需要修改 SnapshotFile/Builder/Installer、OpenRaft feature、proto 或错误 envelope。
- 需要改变分块大小/消息上限/超时。

## Forbidden

- 用 mock 网络/内存 channel 替代真实传输；故障注入。
- 安装失败后发布部分状态；静默忽略 mismatch；删除 current 快照。
- 修改 MVCC/Pear/Scheduler/心跳/NotLeader。
- 新增生产测试开关或快照恢复分支。

## Verification

- V1：C1/C2 → 真实 tonic 三 RPC 中的 install_snapshot 分块往返；envelope/错误正确。
- V2：C3 → leader 预写 + build + purge；learner 安装快照后 data/watermark/applied 一致。
- V3：C4 → offset/done/snapshot_id 不匹配、安装失败、重试/重置；无部分状态。
- V4：C3/C4 → 安装后后续 append 成功；membership 正确。
- V5：C1～C4 → 无 mock/故障注入；`cargo test -p server` 集成用例通过。
- 架构检查：测试使用真实 localhost listener；生产路径无测试开关。

## Required Evidence

- 修改文件与符号列表。
- V1～V5 的命令、退出状态与关键断言结果。
- Contract deviation 或 `none`；与真实代码冲突的上游假设或 `none`。
- 测试日志/端口/临时目录路径与清理证据。

## Stop Conditions

- OpenRaft 分块传输/错误语义与 interfaces 不一致。
- SnapshotFile/Installer 无法提供稳定文件句柄。
- 需要 mock/故障注入或修改生产语义才能验证。
