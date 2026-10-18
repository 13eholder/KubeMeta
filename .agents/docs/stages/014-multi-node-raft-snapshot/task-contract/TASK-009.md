# Task Contract：MVCC 逻辑快照记录与恢复

## Status

COMPLETED

已通过 READY 门禁。

## Task

- ID：TASK-009
- Source：[任务列表 TASK-009](../tasks/todo.md#task-009)，修订 1。
- Result：MVCC 可通过 opaque view 导出全部 revision 记录并完整恢复，内部 State 不出模块。

## Authority Sources

- Repository policy：`/home/zmy/work/k8s/KubeMeta/AGENTS.md`。
- ADR：[ADR-054](../docs/adr/ADR-054-multi-node-raft-network-snapshot.md) D05。
- Spec：[Spec](../spec/multi-node-raft-snapshot.md) R06、AC10。
- Interfaces：[interfaces](../spec/interfaces.md) S6.2。
- Depends on：TASK-001（活文档正本）。
- Input Revisions：ADR-054 2026-10-18；Spec 修订 1；interfaces 修订 1；Plan 修订 1；Task 修订 1。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-009/AC-01 | C1 / P1 | V1 |
| TASK-009/AC-02 | C2 / P2 | V2 |
| TASK-009/AC-03 | C3 / P3 | V3 |
| TASK-009/AC-04 | C1～C4 / P4 | V4 |
| TASK-009/AC-05 | C1～C4 / P5 | V5 |

## Change Targets

### C1：opaque 快照出口

- File：`server/src/mvcc.rs`（修改）、`server/src/mvcc/state_machine.rs`（修改）。
- Type / Structure：新增 `pub(crate) struct MvccSnapshotView`（内部持有 `State` clone，字段私有）、`pub(crate) struct MvccSnapshot { pub(crate) records: Vec<KeyValue> }`。
- Function / Method：`MvccStateMachine::snapshot_view(&self) -> MvccSnapshotView`、`MvccSnapshotView::into_snapshot(self) -> MvccSnapshot`、`MvccStateMachine::restore(snapshot: MvccSnapshot) -> Self`。
- Current Behavior：`MvccStateMachine` 只有 `new`/`apply_txn`/`view`；无快照导出/恢复。
- Target Behavior：`snapshot_view` 为 O(1) State clone；`into_snapshot` 在调用方任务中生成逻辑记录；`restore` 替换内部 State；`State`/`KeyIndex`/`Backend::restore` 不在 mvcc 根之外可见。
- Interface：I1。

### C2：全局 revision 记录

- File：`server/src/mvcc/state.rs`（修改）、`server/src/mvcc/backend.rs`、`server/src/mvcc/backend/*.rs`（修改）。
- Type / Structure：内部 `State::records()` 或等价私有方法；`Backend` 记录导出契约。
- Function / Method：records 导出。
- Current Behavior：无跨 resource 记录导出；`RevisionValueStore` 按 resource 保存。
- Target Behavior：返回全部 revision 的 `KeyValue`（含墓碑），按全局 `mod_revision` 升序；跨 resource 必须合并排序，不能按 resource 遍历顺序直接输出。
- Interface：I1。

### C3：恢复与索引重建

- File：`server/src/mvcc/state.rs`、`server/src/mvcc/backend.rs`、`server/src/mvcc/key_index.rs`、`server/src/mvcc/state_machine.rs`（修改）。
- Type / Structure：内部 `State::restore`/`Backend::restore`/`KeyIndex` 恢复。
- Function / Method：restore 路径。
- Current Behavior：无恢复路径；`KeyIndex::put/tombstone` 只服务 apply。
- Target Behavior：按全局 revision 顺序重建 `RevisionValueStore` 与 `KeyIndex`；墓碑只在先前记录存在时恢复；最新读、历史读、count/range、版本/世代与恢复前一致；恢复先清空/替换旧 State。
- Interface：I1。

### C4：可见性与后端契约

- File：`server/src/mvcc.rs`、`server/src/mvcc/backend.rs`、`server/src/mvcc/backend/{prefix,etcd,triple_map}.rs`（修改）。
- Type / Structure：`Backend` 的记录/恢复方法；`State` 仍私有。
- Function / Method：各 Backend 实现。
- Current Behavior：三个后端 Range/put 契约；无 records/restore。
- Target Behavior：PrefixBackend 生产路径与 Etcd/TripleMap 测试后端使用同一 records/restore 契约；`State`/`KeyIndex` 不对外暴露；不启用 imbl serde。
- Interface：I2。

## Preconditions

- TASK-001 完成；ADR/Spec 已接受。
- `KeyValue` 已 serde；MVCC 当前 `RevisionValueStore` 按 revision 保存、`KeyIndex` 支持 put/tombstone。
- 本任务不实现快照文件/网络；只提供逻辑记录与恢复。

## Postconditions

- P1：opaque view/snapshot/restore 出口可用；State 不泄漏。
- P2：records 包含全部 revision（含墓碑）并按全局 revision 升序。
- P3：restore 后最新/历史/count/range/版本/世代一致；跨 resource 正确。
- P4：三个后端契约一致；内部类型可见性收紧。
- P5：不新增 imbl serde、网络/raft 依赖；MVCC 测试通过。

## Owns

- C1～C4；`server/tests/unit/mvcc/state.rs`、`server/tests/unit/mvcc/state_machine.rs`、`server/tests/unit/mvcc/backend*.rs` 的受影响用例。

## Does Not Own

- `server/src/raft/state_machine.rs`（TASK-010）；`server/src/raft/snapshot.rs`（TASK-010）；快照文件/网络；命令/Peer；Scheduler。

## Invariants

- `State`/`KeyIndex` 仍是 mvcc 内部实现；raft 只消费 `MvccSnapshotView`/`MvccSnapshot`。
- 墓碑记录只在原 key 记录之后恢复；全局 revision 唯一且升序。
- 不启用 imbl serde；不把内部布局写入公共接口。
- MVCC 不感知 Raft term/network/watermark。

## Interfaces

- Consumes：现有 `MvccStateMachine`、`State`、`Backend`、`KeyValue`、`KeyIndex`。
- Produces：`MvccSnapshotView`、`MvccSnapshot`、`snapshot_view`、`into_snapshot`、`restore`。
- I1 Changes：mvcc 根新增 opaque 出口与恢复入口。
- I2 Changes：Backend records/restore 契约；不改变 Range/put 既有签名。
- Callers：TASK-010 的 StateMachine 快照 builder/install 消费；TASK-011 不直接消费 MVCC。

## Allowed

- 修改 C1～C4 及对应测试；私有 helper、records 合并策略和错误处理由执行者决定。
- 为三个后端实现 records/restore 所需的内部 trait 方法。

## Ask First

- 需要启用 imbl serde、暴露 State/KeyIndex、改变 KeyValue 编码或增加公共 API。
- 需要修改 MVCC 的 apply/Range 语义或 Raft 依赖。

## Forbidden

- 直接 serde 内部 State/Backend；启用 imbl serde。
- 按 resource 遍历顺序直接输出 records；遗漏墓碑。
- 让 raft/网络依赖 MVCC 内部类型；修改 raft/Peer/Server/Scheduler。
- 改变现有 Range/put/txn 行为。

## Verification

- V1：C1 → `server/tests/unit/mvcc/state_machine.rs` 的 snapshot_view/into_snapshot/restore 出口与可见性检查。
- V2：C2 → `server/tests/unit/mvcc/state.rs` 的跨 resource、多 revision、墓碑、全局排序用例。
- V3：C3 → 恢复后最新读、历史读、count/range、版本/世代与恢复前一致；删除/重建 key。
- V4：C4 → PrefixBackend 与 Etcd/TripleMap 同一契约；`State`/`KeyIndex` 无 crate 外出口；imbl serde 未启用。
- V5：C1～C4 → `cargo test -p server` MVCC 套件全绿；无新增网络/raft 依赖。
- 架构检查：mvcc 根之外 grep 不到 `State`/`KeyIndex` 公共出口；`imbl` features 未变。

## Required Evidence

- 修改：mvcc.rs根导出；state_machine.rs 的 MvccSnapshotView/MvccSnapshot/snapshot_view/into_snapshot/restore；State::records/restore；Backend::records/restore、DualTree::records/replay、assert_strictly_ascending；Prefix/Etcd/TripleMap对应实现；RevisionValueStore::iter；授权 state/state_machine 行为测试。DualTree借用迭代器避免每resource中间Vec；未保留新增 KeyIndex helper。
- V1～V5：2026-10-18 `cargo test -p server` 退出0，120库+12真实socket集成通过，artifact://41；test_backends_snapshot_contract 与 test_snapshot_view_into_snapshot_restore_roundtrip 证明跨资源全历史/墓碑排序、点读/范围/count/版本世代、视图隔离与恢复后继续CAS。State/KeyIndex仍隐藏，imbl feature未改，无新网络/Raft依赖。
- R1Reviewer 最终合并审查通过，移动后访问缺陷已修复并定向复核。Contract deviation：默认泛型 MvccSnapshotView<B=PrefixBackend> 沿用既有 MvccView 的局部实现模式，生产默认类型和opaque合同不变，由主 agent接受；错误上游假设：none。删除未授权静默跳过与无效/文案绑定测试，不放宽有效行为覆盖。

## Stop Conditions

- 现有 MVCC 索引结构无法在不暴露内部类型的情况下完整恢复。
- 墓碑/世代恢复需要改变 KeyIndex 语义且超出本任务。
- 需要启用 imbl serde 或修改 apply/Range 才能完成。
