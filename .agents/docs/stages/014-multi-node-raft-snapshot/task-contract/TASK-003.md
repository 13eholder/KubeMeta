# Task Contract：Scheduler N peer 服务路径与心跳校验

## Status

COMPLETED

已通过 READY 门禁；与 TASK-002 组成同一 Scheduler 集成批次，检查点在 TASK-003 完成后。

## Task

- ID：TASK-003
- Source：[任务列表 TASK-003](../tasks/todo.md#task-003)，修订 1。
- Result：Scheduler 服务路径可解码 N peer Bootstrap、返回完整 Region peers，并校验完整 RegionHeartbeat。

## Authority Sources

- Repository policy：`/home/zmy/work/k8s/KubeMeta/AGENTS.md`。
- ADR：[ADR-054](../docs/adr/ADR-054-multi-node-raft-network-snapshot.md) D02、D06、D07。
- Spec：[Spec](../spec/multi-node-raft-snapshot.md) R01/R02/R09、AC01～AC03、AC18。
- Interfaces：[interfaces](../spec/interfaces.md) S3.2、S3.3、S2.3。
- Depends on：TASK-002（V2 类型/恢复/plan/publish）。
- Input Revisions：ADR-054 2026-10-18；Spec 修订 1；interfaces 修订 1；Plan 修订 1；Task 修订 1。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-003/AC-01 | C1 / P1 | V1 |
| TASK-003/AC-02 | C1、C2 / P2 | V2 |
| TASK-003/AC-03 | C2、C3 / P3 | V3 |
| TASK-003/AC-04 | C2 / P4 | V4 |
| TASK-003/AC-05 | C1～C4 / P5 | V5 |

## Change Targets

### C1：Bootstrap 解码

- File：`scheduler/src/service.rs`（修改）。
- Type / Structure：`decode_bootstrap`。
- Function / Method：`decode_bootstrap`。
- Current Behavior：只接受恰好 1 个 peer，要求 `peer.store_id == store_id`，只取一个 `peer_id` proof。
- Target Behavior：接受 `1..=N` peers；调用方 store 属于 peers；每个 peer_id 调 `Allocator::require_issued`（有效 ID `< issued_end`）；按 peer_id 升序规范化后构造 `RegionRecord.peers` 与 `BootstrapInput.peer_ids`；重复 peer/store 在本层拒绝。store 是否已注册由 TASK-002 的 `plan_bootstrap` 校验，decode 不重复查 Metadata。
- Interface：I1。

### C2：查询与心跳服务路径

- File：`scheduler/src/service.rs`；`scheduler/src/metadata.rs::Metadata::region_heartbeat` 与私有 peers 集合比较 helper（仅静态成员比较适配）。
- Type / Structure：`get_region`、`get_region_by_id`、`decode_region_heartbeat`、`encode_*_error` 的转换。
- Function / Method：对应 handler。
- Current Behavior：GetRegion 已返回 RegionRoute，但只支持单 peer 数据；RegionHeartbeat 已存在完整字段，但转换保持单 peer 假设。
- Target Behavior：GetRegion/GetRegionById 返回完整 peers 与 leader；`AlreadyBootstrapped` 响应保持现有字段，客户端可经 GetRegion 恢复；RegionHeartbeat 解码完整 peers、leader、progress，按 peer_id 规范化；progress 必须属于记录 peers；leader 必须在 peers；term/watermark 校验保持。
- Interface：I2。

### C3：批次验收与恢复调用点

- File：`scheduler/src/service.rs`、`scheduler/tests/unit/service.rs`、`scheduler/tests/scheduler.rs`（修改）。
- Type / Structure：不适用。
- Function / Method：`Metadata::open` 的测试调用点、服务 fixture。
- Current Behavior：测试 fixture 使用单 peer Bootstrap。
- Target Behavior：N=1/N=3 的服务路径可用；`Metadata::open` 在真实临时 RocksDB 上恢复 N peers；批次内 TASK-002/003 共同编译并通过 `cargo test -p scheduler`。
- Interface：I3。

### C4：错误响应

- File：`scheduler/src/service.rs`（修改）。
- Type / Structure：`AlreadyBootstrapped`/`InvalidArgument`/`StoreNotFound` 的映射。
- Function / Method：错误编码函数。
- Current Behavior：单 peer 错误消息与字段。
- Target Behavior：N peer 的重复、未注册、越界、peer 不匹配返回正确错误；不改变现有错误优先级；不新增 proto 字段；移除/更新 `encode_bootstrap_error` 中 “exactly one peer” 的单 peer 文案与 `expect`。
- Interface：I4。

## Preconditions

- TASK-002 已提供 `BootstrapInput.peer_ids`、`BootstrapPlan::Commit.peer_ids`、V2 恢复。
- Allocator 的 `require_issued` 拒绝 `id >= issued_end`。
- 现有 13 个 RPC（11 unary + 2 streaming）的 proto/schema 不变。

## Postconditions

- P1：N peer Bootstrap 解码、规范化和 proof 获取正确；无部分状态。
- P2：GetRegion/GetRegionById 返回完整 peers；AlreadyBootstrapped 可恢复。
- P3：`Metadata::open` 恢复 N peers 的端到端证据在批次完成后取得。
- P4：RegionHeartbeat 只接受与静态记录一致的完整 peers/progress；leader/term/watermark 校验保持。
- P5：其他 RPC、ID allocator、Store 注册和错误优先级不变。

## Owns

- `scheduler/src/service.rs`；`scheduler/tests/unit/service.rs`；`scheduler/tests/scheduler.rs` 中受影响的服务 fixture。
- `scheduler/src/metadata.rs::Metadata::region_heartbeat` 的最小 peers 集合比较，以及必要的服务调用点测试适配；不修改 V2 持久化/恢复合同。

## Does Not Own

- V2 持久化/恢复实现（TASK-002）；Allocator；proto schema；Server 数据面；心跳发送方（TASK-012）。

## Invariants

- 有效 ID `< issued_end`；运行期 proof 由 service 获取，`plan_bootstrap` 不读 Allocator。
- 静态 Region peers 与心跳 peers 必须一致；peer 顺序按 peer_id 规范化。
- 错误优先级与现有 envelope 语义保持；不新增字段/版本协商。

## Interfaces

- Consumes：TASK-002 的 `BootstrapInput.peer_ids`、`BootstrapPlan`、V2 恢复。
- Produces：完整 peers 的 GetRegion/RegionHeartbeat 服务路径。
- I1 Changes：`decode_bootstrap` 支持 1..=N，构造 `peer_ids` proof 列表。
- I2 Changes：无 proto 变化；服务层返回完整 `RegionRoute`/`RegionHeartbeat`。
- I3 Changes：测试 fixture 迁移；`Metadata::open` 端到端验收。
- I4 Changes：错误映射支持 N peer 场景；不新增错误 kind。
- Callers：Server `scheduler::Client` 由 TASK-005 消费；客户端/Go 不直接消费 Scheduler 内部类型。

## Allowed

- 修改 C1～C4 及对应测试；服务层私有 helper 与错误消息由执行者决定。
- 在 TASK-002 已提供的类型上做必要调用点适配；若需改 `metadata.rs` 的 plan/publish，先报告。

## Ask First

- 需要修改 proto、Allocator、TASK-002 的持久化/claim 语义或新增 RPC。
- 发现 GetRegion/RegionHeartbeat 的现有 schema 无法表达完整 peers。

## Forbidden

- 重复实现 `plan_bootstrap`/`publish_bootstrap` 或回滚已提交记录。
- 修改 `scheduler/src/meta_store.rs`/`model.rs` 的 V2 形状。
- 用单 peer 特例绕过 N peer 校验；静默丢弃 progress/peers。
- 修改 Server、raft、mvcc、生成物或客户端。

## Verification

- V1：C1 → `scheduler/tests/unit/service.rs` 的 1..N、重复 peer/store、未注册、`id == issued_end`、顺序规范化 → `cargo test -p scheduler`。
- V2：C1/C2 → N peer Bootstrap 成功；GetRegion/GetRegionById 返回完整 peers；AlreadyBootstrapped 不覆盖。
- V3：C2/C3 → 真实临时 RocksDB `Metadata::open` 恢复 N peers；批次完成后运行。
- V4：C2 → RegionHeartbeat 的 peers/progress/leader/term/watermark 校验；错误路径无状态变化。
- V5：C1～C4 → 其他 13 RPC/ID allocator/Store 注册回归；`cargo test -p scheduler` 全绿。
- 架构检查：proto 未变；`plan_bootstrap` 未读 Allocator；服务层未引入 Server/raft 依赖。

## Required Evidence

- 修改：service.rs 的 decode_bootstrap/decode_region_heartbeat/encode_bootstrap_error；metadata.rs 的 region_heartbeat 与私有 same_peers；授权 service/metadata 及 scheduler 集成测试，新增 n3_bootstrap_request/bootstrapped_n3 fixture。
- V1～V5：2026-10-18 `cargo test -p scheduler` 退出0，157个库测试+17个真实 socket 集成测试通过，输出 artifact://37；N peer完整查询、AlreadyBootstrapped不覆盖、排序与ID边界、心跳成员/progress/term/水位及其他RPC回归通过。
- TASK-002 同批的 test_bootstrap_n3_and_restart_recovery、Metadata N=3恢复/claim用例在同一结果通过；主 agent 核对 plan_bootstrap 不读 Allocator，生产 schema 未改。
- Contract deviation：metadata.rs 心跳集合比较原写集遗漏，主 agent 已补齐 C2/Owns 并同步差异表；原协议与持久化合同保持。错误上游假设：none。
- R1Reviewer 最终合并审查通过，全部本批发现已修复并定向关闭；最终全量结果后续归集。

## Stop Conditions

- 现有 proto 无法表达完整 peers/progress，需要 schema 变更但未获批准。
- TASK-002 的 proof 形状或 V2 恢复与 service 需求冲突。
- 需要修改 Allocator、持久化语义或新增 RPC 才能继续。
