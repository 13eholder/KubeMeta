# Task Contract：Scheduler Bootstrap V2 持久化与恢复

## Status

COMPLETED

已通过 READY 门禁；属于 Scheduler 集成批次（与 TASK-003 共用检查点）。

## Task

- ID：TASK-002
- Source：[任务列表 TASK-002](../tasks/todo.md#task-002)，修订 1。
- Result：Scheduler 可以持久化、恢复并校验含完整 peer 列表的 Bootstrap 记录。

## Authority Sources

- Repository policy：`/home/zmy/work/k8s/KubeMeta/AGENTS.md`。
- ADR：[ADR-054](../docs/adr/ADR-054-multi-node-raft-network-snapshot.md) D02、D07。
- Spec：[Spec](../spec/multi-node-raft-snapshot.md) R01/R02、AC01～AC03、AC18。
- Interfaces：[interfaces](../spec/interfaces.md) S3.1、S3.2。
- Depends on：TASK-001；Scheduler Allocator 的 `require_issued`（`id < issued_end`）。
- Input Revisions：ADR-054 2026-10-18；Spec 修订 1；interfaces 修订 1；Plan 修订 1；Task 修订 1。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-002/AC-01 | C1 / P1 | V1 |
| TASK-002/AC-02 | C1、C2 / P2 | V2 |
| TASK-002/AC-03 | C1～C4 / P3 | V3 |
| TASK-002/AC-04 | C2 / P4 | V4 |

## Change Targets

### C1：Bootstrap V2 记录与新 key

- File：`scheduler/src/meta_store.rs`（修改）。
- Type / Structure：新增 `BOOTSTRAP_V2_KEY: u8 = 0x06`、`PersistedPeerV1 { peer_id, store_id }`、`PersistedBootstrapV2 { store_id, region_id, start_key, end_key, version, conf_ver, peers }`；`EntryKey` 增加 `BootstrapV1`/`BootstrapV2`；`classify_key` 识别 `0x03` 与 `0x06`。
- Function / Method：`MetaStore::commit_bootstrap` 改写入 V2；`load_metadata`/`RawEntries` 读取 V2；读取到 V1 时返回明确不兼容/损坏错误。
- Current Behavior：`PersistedBootstrapV1` 单 peer，`BOOTSTRAP_KEY = 0x03`；V1 之外的 key 被归为 `Unrecognized`。
- Target Behavior：V2 含完整 peers；旧 V1 不被静默忽略、不被猜成 V2、不被当作空状态；新写入只写 V2。
- Interface：I1。

### C2：恢复与校验

- File：`scheduler/src/meta_store.rs`、`scheduler/src/metadata.rs`（修改）。
- Type / Structure：`LoadedMetadata.bootstrap: Option<PersistedBootstrapV2>`；`Metadata::open` 的恢复路径消费 V2。
- Function / Method：`load_metadata`、`Metadata::open`、`restore`。
- Current Behavior：恢复单 peer Bootstrap；校验 `peer_id == store_id` 等单 peer 约束。
- Target Behavior：恢复 N peers；校验 peer_id/store_id 唯一、每个 store 已注册、每个 ID 有效（`id < issued_end`，`id >= issued_end` 拒绝）、范围/epoch 固定值；校验先于发布，失败不改变已有状态。
- Interface：I2。

### C3：BootstrapPlan 与 claim

- File：`scheduler/src/metadata.rs`（修改）。
- Type / Structure：`BootstrapPlan::Commit { record, persisted: PersistedBootstrapV2, peer_ids: Vec<PeerId> }`。
- Function / Method：`plan_bootstrap`、`publish_bootstrap`、`commit_bootstrap` 调用点。
- Current Behavior：单 `peer_id`，只 claim region + 单 peer；`plan_bootstrap` 直接解构单个 `peer_id` proof。
- Target Behavior：`plan_bootstrap` 只消费 `BootstrapInput.peer_ids` proof 并检查 claim；每个 proof 对应 `region.peers` 中的一个 peer；`publish_bootstrap` 一次 claim region 与全部 peer；重复 Bootstrap 不覆盖。
- Interface：I2。

### C4：领域输入形状

- File：`scheduler/src/model.rs`（修改）。
- Type / Structure：`BootstrapInput` 目标为 `{ store_id, region, region_id: IssuedId, peer_ids: Vec<IssuedId> }`。
- Function / Method：不适用。
- Current Behavior：`BootstrapInput` 含单个 `peer_id: IssuedId`。
- Target Behavior：含全部 peer proof；不新增服务/协议字段。
- Interface：I2。

## Preconditions

- TASK-001 完成；ADR/Spec 已接受。
- `Allocator::require_issued` 继续拒绝 `id >= issued_end`、未分配或已归还的 ID；本任务不重复实现分配器。
- 运行期 `decode_bootstrap` 由 TASK-003 负责构造全部 proof；本任务不读 Allocator 内部状态。

## Postconditions

- P1：V2 记录可编码/解码；旧 V1 明确拒绝；不写旧 key。
- P2：N peer 恢复校验完整；等值 `issued_end` 被拒绝；非法记录不发布。
- P3：`plan_bootstrap`/`publish_bootstrap` 一次处理全部 peer；失败不部分 claim。
- P4：数据库 I/O/Join 错误保留来源并进入既有 fatal/poison 路径；不新增普通耗尽错误。

## Owns

- C1～C4；`scheduler/tests/unit/meta_store.rs`、`metadata.rs` 的受影响 fixture/行为。

## Does Not Own

- `scheduler/src/service.rs`（TASK-003）；`scheduler/src/allocator.rs`；`scheduler/src/config.rs`；proto；Server 数据面。
- `Metadata::open` 的端到端验收由 TASK-003 在批次完成后执行；本任务只提供其恢复实现。

## Invariants

- `issued_end` 是排他上界：有效 ID 满足 `id < issued_end`。
- `Metadata` 不持有 Allocator；运行期 proof 由 service 层获取，`plan_bootstrap` 只消费 proof。
- 硬状态提交失败必须 poison/fatal，不得回滚为普通业务拒绝。
- 单节点 `replicas=1` 语义保持。

## Interfaces

- Consumes：Scheduler `Allocator::require_issued` 的 proof 契约；现有 `MetaStore` 硬状态提交协调。
- Produces：`LoadedMetadata.bootstrap: Option<PersistedBootstrapV2>`；`BootstrapPlan` 全 peer claim。
- I1 Changes：新增 V2 类型/新 key；V1 只读识别并拒绝。
- I2 Changes：`BootstrapInput.peer_ids: Vec<IssuedId>`；`BootstrapPlan::Commit.peer_ids: Vec<PeerId>`；`publish_bootstrap` 接收全部 proof。
- I2 Callers：`scheduler/src/service.rs::decode_bootstrap` 由 TASK-003 迁移；`scheduler/src/metadata.rs` 内部调用点由本任务迁移。发现其他调用点先报告。

## Allowed

- 修改 C1～C4 及对应测试 fixture；函数内部实现、私有 helper 和错误消息由执行者决定。
- 为保持 crate 编译所需的最小调用点调整，若位于 `metadata.rs` 且在 C2/C3 范围内。

## Ask First

- 需要修改 `scheduler/src/service.rs`、`allocator.rs`、proto 或新增公共配置。
- 发现 proof 语义与当前 Allocator 不一致，无法在不越权的情况下完成。

## Forbidden

- 静默忽略 V1 key、把 V1 猜成 V2、把缺失记录当空状态。
- 在 `plan_bootstrap` 直接读取 Allocator 或重复校验 `issued_end`。
- 回滚/删除已发布 Bootstrap 记录；写入旧 key；新增普通 `IdExhausted` 分支。
- 修改 Server、raft、mvcc 或生成物。

## Verification

- V1：C1 → `scheduler/tests/unit/meta_store.rs` 的 V2 编码/解码、V1 拒绝、非法 key 场景 → `cargo test -p scheduler`，断言记录内容与错误类型。
- V2：C2 → `scheduler/tests/unit/meta_store.rs`/`metadata.rs` 的 N=1/N=3、重复/缺失 store、`id == issued_end`、损坏范围/epoch → 启动拒绝且无部分发布。
- V3：C3/C4 → `scheduler/tests/unit/metadata.rs` 的 `plan_bootstrap` proof/claim、重复 Bootstrap 不覆盖、全部 peer claim → 批次完成后运行。
- V4：C2 → 真实临时 RocksDB `MetaStore::open` 恢复 N peers；I/O/Join 错误保留来源；批次完成后运行。
- 架构检查：`Metadata` 未新增 Allocator 字段；`service.rs` 未被本任务修改（除非 TASK-003 同步接管）。

## Required Evidence

- 修改：meta_store.rs 的 V2 key/types、load_metadata/read_entries/verify_hard_state/commit_bootstrap；model.rs 的 BootstrapInput.peer_ids；metadata.rs 的 plan/publish/restore；授权 meta_store/metadata 测试。新增测试 helper 包含 bootstrap_v1_fixture/bootstrap_legacy_entry、region_record_peers/bootstrap_input_peers；原 peer/store_record fixture 已恢复。
- V1～V4：2026-10-18 第三次 `cargo test -p scheduler` 退出0，157个库测试+17个真实 socket 集成测试通过，输出 artifact://37；含 N=3 持久恢复、V1拒绝、issued_end 等值拒绝、proof/claim 与非相邻重复 Store 拒绝后重开无 Bootstrap。
- 架构：主 agent 已读 Metadata 字段与 plan_bootstrap，未持有/读取 Allocator；service 迁移由 TASK-003 同批消费；持久化 I/O/Join/fatal 路径不改。
- R1Reviewer 最终合并审查通过，重复Store缺陷已定向复核关闭。早期编译/布局测试失败见 verify/implementation.md；删除实现布局绑定测试，保留真实恢复行为覆盖。
- Contract deviation：none；错误上游假设：none。此为阶段验证证据，最终全量结果后续归集。

## Stop Conditions

- 发现 V1 记录无法在不猜测的情况下识别，或需要迁移旧数据。
- `BootstrapInput` 的 proof 形状无法由 TASK-003 在 service 层构造。
- 需要修改 Allocator、service 或 proto 才能继续，且超出 Ask First 范围。
