# Task Contract：请求错误分类与活文档

## Status

COMPLETED（2026-09-23）。Main 集成验证通过：cargo fmt --check 干净、cargo check 干净、--lib 全量 49 过（含新增 test_read_barrier_rejects_stale_leader_view：term-0 伪造视图 + 高 index 在完整 LogId 比较下触发 fail-fast，仅比 index 的旧逻辑会误放行）、--test server 6 过。C1–C3 改动经 git diff 核对未越界；deviation none。

## Task

ID：TASK-004；来源：[Task](../tasks/todo.md) TASK-004。目标：请求错误可观测语义、代码注释与活文档一致。

## Authority Sources

[ADR-036 r4](../docs/adr/ADR-036-error-boundaries-and-invariants.md)、[Spec r4](../spec/error-handling.md)、[系统不变量](../../../architecture/invariants.md)、[OpenRaft 0.9.25](../../../domain/openraft.md)；以获批版本和执行时源码为准。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-004/AC-01 | C1、C2 / P1 | V1 |
| TASK-004/AC-02 | C3 / P2 | V2 |

## Change Targets

- C1：`server/src/peer.rs::Peer::txn/range` 的错误分类、完整 `LogId` 水位比较及误导性“均可安全重试”注释/命名；不改正确的 permit handoff 与读屏障时序。
- C2：`server/src/service.rs::peer_status`、`server/src/command.rs` 中 Region 0/错误面相关现行注释；只在实际行为不符合获批 Spec 时改函数。
- C3：`.agents/docs/architecture/{overview,request-flow}.md` 与对应已有可观测行为测试；只同步被本阶段修改后已成立的事实，不追改封版历史。

## Preconditions / Postconditions

前置：ADR/Spec/Task 批准，TASK-001/003 行为形态明确；确认相关导出符号全部引用，阅读已有测试与文档。P1：未注册/错 Region、admission 前/后、读屏障与同组发布水位各用正确出口；成功屏障后以完整 `last_applied` 对比 `read_log_id`，不能只比 index；结果未知不被承诺安全重试，内层拒绝结论仅当前单 voter 普通 Txn。P2：现行活文档不把 service 当作 Region 0 校验器、不把重复登记当可恢复错误；旧测试断言行为而非文案。

## Owns / Does Not Own

仅 C1–C3；不拥有 StoreMeta/Router/节点创建/日志适配或未批准的多节点错误政策。只读可见 `server/src/{node,router,server,config}.rs`、`server/src/raft/`、`server/tests/`、架构与域文档；只读不授权修改。仅实际确有冲突的 C1/C2 源码才写，不为覆盖度凑测试。

## Invariants / Interfaces

`PeerError` 的现有请求可捕获类别与 `tonic::Status` 映射不经字符串判断；admission 成功后 permit 不提前释放；读屏障成功同组视图不得落后。若需要修改客户端协议或新错误变体先申请批准。

## Allowed / Ask First / Forbidden

仅 C1–C3；额外源码、公开错误类型、OpenRaft 网络路径或增设故障注入先报告。执行者不运行格式、lint、构建、测试或链接验证；Main 统一执行。不得提交或封版。

## Verification / Required Evidence

V1：Main 验证通过：`test_read_barrier_rejects_stale_leader_view`（先真实 txn 提交保证屏障 Some，再伪造旧 leader 高 index 视图断言 panic）、现有 PeerError/tonic 映射测试（`test_peer_errors_map_to_grpc_status`）与集成 6 测全过。V2：Main 核对 overview.md/request-flow.md 已同步实然（描述/登记 fail-fast、create_peer/bind 未切换不预写）、command.rs 不再称 Region 0 为 service 校验；文档相对链接检查执行者完成（本轮改动文档 0 失效）。执行者上报两项越界发现由 Main 处置：conventions/error-handling.md:42 实然段已由 Main 更新；历史 Stage 12 条失效链接登记 tech-debt-tracker（2026-09-23 行）。Deviation：none。

## Stop Conditions

当前实现与已裁定行为冲突且修正超出 C1/C2、需要假定多节点拒绝语义，或文档与现有描述先行模式冲突时停止并报告，不自行批准变更。
