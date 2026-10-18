# Task Contract：SnapshotFile、状态机方法与快照策略

## Status

COMPLETED

已通过 READY 门禁。

## Task

- ID：TASK-010
- Source：[任务列表 TASK-010](../tasks/todo.md#task-010)，修订 1。
- Result：快照可构建、持久化、接收、安装与清理，生命周期和原子发布正确。

## Authority Sources

- Repository policy：`/home/zmy/work/k8s/KubeMeta/AGENTS.md`。
- ADR：[ADR-054](../docs/adr/ADR-054-multi-node-raft-network-snapshot.md) D05、D08。
- Spec：[Spec](../spec/multi-node-raft-snapshot.md) R07/R08、AC11～AC13。
- Interfaces：[interfaces](../spec/interfaces.md) S6.1、S6.3、S4.1（SnapshotData 最终态）。
- Depends on：TASK-004（snap_dir 配置）、TASK-008（Peer::start 已完成）、TASK-009（MVCC opaque 出口）。
- Input Revisions：ADR-054 2026-10-18（含用户批准 D09）；Spec 修订 1；interfaces 修订 2（S4.2 配置输入补全）；Plan/Task 修订 1。分派前已重新核验 READY；快照行为与 AC 不变。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-010/AC-01 | C1 / P1 | V1 |
| TASK-010/AC-02 | C2 / P2 | V2 |
| TASK-010/AC-03 | C3 / P3 | V3 |
| TASK-010/AC-04 | C4 / P4 | V4 |
| TASK-010/AC-05 | C5 / P5 | V5 |

## Change Targets

### C1：SnapshotFile

- File：`server/src/raft/snapshot.rs`（修改/新增类型）。
- Type / Structure：`pub(crate) struct SnapshotFile { file: Option<tokio::fs::File>, path: PathBuf, remove_on_drop: bool }`；内部codec移交fd期间可为空，对外返回/trait调用时始终有句柄；实现 `AsyncRead + AsyncWrite + AsyncSeek + Unpin`。
- Function / Method：`path()`、`into_std()`（可选）。
- Current Behavior：`SnapshotData = tokio::fs::File`；无生命周期控制。
- Target Behavior：临时句柄 `remove_on_drop = true`，Drop 删除；current 正式句柄 `false`，Drop 不删除；install 成功后 rename 并清零；不泄漏临时文件。
- 编解码期间保留同一个path/Drop guard覆盖blocking任务等待，错误与future取消均清理temp；禁止unsafe移出Drop字段、虚拟替代文件或为codec复制完整payload。
- Interface：I1。

### C2：SnapshotStore 与目录

- File：`server/src/raft/snapshot.rs`（修改）。
- Type / Structure：`SnapshotStore`（或等价私有结构），持有 region 目录、current meta/path、单调 counter。
- Function / Method：`SnapshotStore::new`、`begin_receiving_snapshot`、`get_current_snapshot`、`adopt`、`cleanup`。
- Current Behavior：无快照目录管理；`snap_dir` 未使用。
- Target Behavior：布局 `<snap_dir>/<region_id>/`；`snapshot_id = {term}-{last_log_index}-{counter}`；`SnapshotStore::new` 发现 region 目录非空时返回具名 `SnapshotStoreError`，由 `create_raft` 映射为 `RaftStartError`；临时/正式文件命名安全。
- Interface：I2。

### C3：StateMachine 构建与 current

- File：`server/src/raft/state_machine.rs`（修改）、`server/src/raft.rs`（修改）。
- Type / Structure：`SnapshotStore::new(region_id, snap_dir) -> Result<Self, SnapshotStoreError>`；`StateMachine::new(store: SnapshotStore) -> Self`；`create_raft` 增加 `snap_dir` 参数并构造 store；`TypeConfig::SnapshotData = SnapshotFile`；`SnapshotPayload { format_version, region_id, watermark, records }`。
- Function / Method：`create_raft`、`SnapshotStore::new`、`StateMachine::new`、`get_snapshot_builder`、`RaftSnapshotBuilder::build_snapshot`、`get_current_snapshot`。
- Current Behavior：`StateMachine::new()`；快照方法 unimplemented；`SnapshotPolicy::Never`。
- Target Behavior：`SnapshotStore::new` 负责非空目录检查并返回 `SnapshotStoreError`；`create_raft` 把该错误映射为 `RaftStartError` 具名变体（在 TASK-008 基础上新增，不退回 panic 或 `New(Fatal)`）；`StateMachine::new(store)` 无失败通道、不 panic；`get_snapshot_builder` 克隆 `MvccSnapshotView`、watermark、applied、membership；builder 独立任务编码临时文件、`sync_all`、rename；只有 last_log_id 更新才替换 current；`SnapshotMeta.last_log_id/last_membership` 正确；payload 只含 format/region/watermark/records。
- Interface：I3。

### C4：安装顺序与原子发布

- File：`server/src/raft/state_machine.rs`（修改）。
- Type / Structure：`begin_receiving_snapshot`、`install_snapshot`。
- Function / Method：RaftStateMachine 方法。
- Current Behavior：unimplemented。
- Target Behavior：decode/校验 → 内存重建 `MvccStateMachine::restore` → rename+sync → 原子替换 MVCC/watermark/applied/membership → 发布完整 AppliedView；失败不发布部分状态；`applied_state` 返回 snapshot meta；后续 append 正常。
- Interface：I3。

### C5：策略与配置

- File：`server/src/raft.rs`（修改；消费 TASK-004 的 `RaftConfig`，不修改 config.rs/config.toml）。
- Type / Structure：消费 TASK-004 的 `RaftConfig.snapshot_logs`（以及 `max_in_snapshot_log_to_keep` 的默认/常量策略）；不重复定义 transport 字段。
- Function / Method：`create_raft` 的 Config；消费 `Config::load` 产物。
- Current Behavior：`SnapshotPolicy::Never`；默认 openraft 值。
- Target Behavior：`SnapshotPolicy::LogsSinceLast(snapshot_logs)`；`max_in_snapshot_log_to_keep` 与 purge 策略生效；transport 的 chunk/entries/timeout 沿用 TASK-006 已固定值；OpenRaft 快照后调用现有 `RaftLogStore::purge`；旧快照文件清理。
- Interface：I4。

## Preconditions

- TASK-009 已提供 `MvccSnapshotView`/`MvccSnapshot`/`restore`。
- TASK-008 已完成 `Peer::start`/成形；TASK-004 已提供 `snap_dir`。
- `RaftLogStore::purge` 已实现；`AppliedView` 已提供 watermark/last_applied/membership。
- 本任务不实现网络快照传输；只提供文件/状态机/策略。

## Postconditions

- P1：SnapshotFile 生命周期正确；临时文件清理、current 不误删。
- P2：目录/snapshot_id/非空目录 fail-fast 正确。
- P3：构建快照 meta/applied/membership 正确；current 只更新更新版本。
- P4：安装顺序原子；失败无部分发布；applied/membership 正确。
- P5：LogsSinceLast + purge + 配置生效；旧快照清理。

## Owns

- C1～C5；`server/src/raft/snapshot.rs`、`server/src/raft/state_machine.rs`、`server/src/raft.rs` 的 SnapshotData/快照策略接线、`server/tests/unit/raft/state_machine.rs`。
- create_raft消费者迁移：node.rs::create_peer/test_support::raft_group、tests/unit/peer.rs、tests/unit/node/global_ctx.rs；StateMachine::new消费者迁移：tests/unit/raft.rs、tests/unit/raft/state_machine.rs。引用已由rust-analyzer核对。必要时lib.rs仅最小re-export出现在公开RaftStartError来源中的SnapshotStoreError，不扩大其他出口。

## Does Not Own

- MVCC records/restore（TASK-009）；网络 install_snapshot（TASK-011）；Peer 成形（TASK-008）；Scheduler/心跳/NotLeader；RaftLogStore::purge 实现（已存在，只消费）。

## Invariants

- `SnapshotMeta` 是 applied/membership 的唯一来源；payload 不重复保存。
- 安装顺序：decode/校验 → 内存重建 → rename+sync → 原子替换/发布；失败不得部分发布。
- 接收临时文件 Drop 删除；current 句柄 Drop 不删除。
- 启动不加载旧快照；非空 region snap_dir 具名失败。
- 快照 payload 校验 region_id/format_version；不跨版本兼容。

## Interfaces

- Consumes：TASK-009 `MvccSnapshotView`/`MvccSnapshot`；`AppliedView`；`RaftLogStore::purge`。
- Produces：`SnapshotFile`、`SnapshotStore`、`StateMachine::new`、build/receive/install/current、快照配置。
- I1 Changes：`SnapshotData = SnapshotFile`；trait 实现。
- I2 Changes：目录/snapshot_id/current 管理。
- I3 Changes：`SnapshotStore::new -> Result`、`StateMachine::new(store)`、builder/install 目标行为。
- I4 Changes：沿用 TASK-006 的 RaftConfig 只读参数；最终 `create_raft(peer_id, region_id, cluster_id, snap_dir: &Path, raft_config: &crate::config::RaftConfig, storage: &SharedStorage)`；消费真实 snapshot_logs，transport 参数保持沿用输入。
- Callers：TASK-011 网络 install_snapshot；TASK-014 e2e；现有测试 fixture 迁移 `StateMachine::new(store)`。

## Allowed

- 修改 C1～C5；私有 store 结构、互斥/原子策略、错误消息与测试组织由执行者决定。
- 为保持编译迁移 `create_raft`/`StateMachine::new` 调用方与测试 fixture。

## Ask First

- 需要修改 MVCC 出口、OpenRaft 快照 trait 签名、RaftLogStore::purge 或新增公共配置。
- 需要启动时加载快照或改变 fresh-start 前提。

## Forbidden

- 先发布状态后落盘；Drop 删除 current；启动加载旧快照；忽略非空 snap 目录。
- 把 applied/membership 放进 payload 形成双源；省略 region_id/format_version 校验。
- 使用 mock 网络/故障注入；修改 Peer/Scheduler/Server 心跳。
- 新增生产注入钩子或启动恢复分支。

## Verification

- V1：C1/C2 → 临时/正式文件生命周期、Drop 清理、rename、snapshot_id、非空目录拒绝。
- V2：C3 → build 快照 meta/applied/membership、current 只更新更新版本、payload 校验。
- V3：C4 → install 成功/失败、原子发布、applied_state、后续 append；无部分状态。
- V4：C5 → LogsSinceLast 触发、purge 调用、旧文件清理、配置数值。
- V5：C1～C5 → `cargo test -p server`；真实 Raft 组构建/安装（网络联调在 TASK-011）。
- V6：承接TASK-006/V7的snapshot_chunk_bytes与install_snapshot_timeout_ms真实传输行为证据；可在现有tests/unit/server/raft.rs增加真实传输边界场景，或与TASK-011同一场景复用，不以字段拷贝/codec自回声替代。目标保留，证据窗口按真实引擎依赖后移。
- 架构检查：启动路径不读旧快照；非空目录失败；payload 无 applied/membership 双源。

## Required Evidence

- 修改：snapshot.rs 的 SnapshotFile及handle/flush_pending/lend_std/reclaim_std等生命周期方法、SnapshotStore/目录错误、SnapshotBuilder、标准SnapshotPayload/codec与存储错误包装；state_machine.rs构建/接收/安装/current；raft.rs SnapshotData/错误/策略；lib最小错误出口、node/peer/global_ctx及StateMachine测试构造迁移。新增test_support::snapshot_store与unit machine/machine_in/region_dir。
- V1～V5：第四轮 `cargo test -p server`退出0，169库+12真实socket集成（181项）通过，artifact://270；含临时/正式句柄、非空目录、同点meta/records/current、旧builder不能覆盖、真实codec恢复/历史墓碑世代/错误不部分发布与后续append，以及真实策略/purge/旧文件清理。
- R3Reviewer对010当前范围correct（0.96），两个P1已关闭；主agent另修打开/清理竞态、流式所有权/取消guard与目录IO来源。Contract deviation：内部Option句柄安全转移（外部API/格式不变）、构造调用与最小公共错误出口已补授权，Extra帧层未接受并已删除。错误上游假设：none。
- V6/联调完成：本次`cargo test -p server -p scheduler`365项通过（artifact://383）；011真实默认fullSnapshot证明非默认chunk、purge后空learner、历史/墓碑/世代、后续append及错误原子性。timeout采用配置消费源码链+本次真实hardTTL，未声称观测到7321ms超时。R3Reviewer对010/V6与011本批验收通过。

## Stop Conditions

- OpenRaft 0.9.25 的 SnapshotData/RaftStateMachine 签名与 interfaces 不一致。
- MVCC restore 无法提供一致的 applied/watermark/membership 视图。
- 需要修改 purge/恢复语义或启动加载旧快照。
