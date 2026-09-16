# Task Contract：mvcc-view-boundary

## Status

COMPLETED

## Task

- ID：mvcc-view-boundary
- Result：MVCC 以 opaque MvccView 提供读取，raft AppliedView 不再依赖 State、Backend 或 LATEST_REVISION。

## Authority Sources

- Repository policy：仓库 AGENTS 分工规范，Main 亲自执行，不委派。
- ADR：`../docs/adr/ADR-027-error-mvcc-boundary-convergence.md` §3。
- Spec：`../spec/error-mvcc-boundary-convergence.md`「MVCC 视图边界」。
- Depends on：无实现 Task；消费现有 Txn/Range 与批次发布语义。

## Preconditions

- MvccStateMachine 是唯一业务 writer，State 使用 imbl 持久结构。
- raft StateMachine 是唯一 ArcSwap 发布者，发布先于 apply 返回。
- revision 仅随键空间修改推进，last_applied 独立推进。

## Postconditions

- MvccStateMachine 提供 `view() -> MvccView`；MvccView 提供 revision/range。
- `State`、Backend、LATEST_REVISION 不再向 raft 导出或使用。
- AppliedView 只持 MvccView + last_applied + membership，旧视图继续隔离。

## Owns

- `server/src/mvcc.rs`
- `server/src/mvcc/state_machine.rs`
- 可选新文件 `server/src/mvcc/view.rs`
- `server/src/raft/state_machine.rs`
- 上述文件内与本边界直接相关的单元测试

## Does Not Own

- RocksDB/log store、Node/Peer/Router/Service、ServerError、配置、proto、snapshot 实现。

## Invariants

- ADR-023/027：四元组只有一个发布点，MVCC 不新增 ArcSwap。
- etcd 子集：latest/historical Range、FutureRevision 上层判定、revision 语义不变。
- MvccView clone 使用结构共享，不全量复制键空间。

## Interfaces

- Consumes：TxnCommand、RangeCommand、TxnOutcome、RangeOutcome。
- Produces：`MvccStateMachine::view`、`MvccView::{revision,range}`；raft AppliedView 的 opaque MVCC 字段。

## Allowed

- 在 Owns 内移动读取逻辑、调整测试、删除过时 re-export/import。
- 运行聚焦 MVCC/raft state-machine 测试；完整门禁由 integration Task 统一运行。

## Ask First

- 需要改变 Txn/Range/revision 行为；需要修改 command、backend trait、snapshot 或其他 Task 文件。

## Forbidden

- 在 MVCC 内添加 ArcSwap、锁或发布任务。
- 让 MvccView 暴露 State/Backend/getter。
- 修改 OpenRaft applied/membership 语义或实现 snapshot。
- 新增依赖、提交或改动文档。

## Verification

- 聚焦测试覆盖 latest/historical range、旧视图隔离、批内顺序和 per-entry revision。
- LSP/依赖检查确认 raft 不引用 `crate::mvcc::State`、Backend、LATEST_REVISION。
- 检查 ArcSwap 仍只在 raft StateMachine 发布路径。

- 修改文件列表：新增 `server/src/mvcc/view.rs`；修改 `server/src/mvcc.rs`、`server/src/mvcc/state_machine.rs`、`server/src/raft/state_machine.rs`。
- 产出符号：`MvccStateMachine::view()`、`MvccView::{new(psuper), revision, range}`；`AppliedView { mvcc: MvccView, last_applied, membership }`。
- 聚焦测试：`cargo test -p server --lib` 41 项通过（含 latest/历史 range、旧视图隔离、批内顺序与 per-entry revision 的既有回归；state_machine 单测改经 `view()` 读取，不再访问 State 字段）。
- 跨层引用检查：`grep` 证实 raft 层不再引用 `crate::mvcc::State`、Backend、`LATEST_REVISION`；`mvcc.rs` 仅导出 `MvccStateMachine`/`MvccView`；ArcSwap 仍只在 raft StateMachine。
- Contract deviation：spec 冻结片段展示非泛型 `MvccStateMachine`/`MvccView`，实现保留 `<B: Backend = PrefixBackend>` 默认参数以维持 ADR-002 三后端契约测试；raft 消费默认具体类型，方法签名与冻结一致。
- 上游假设冲突：none。

## Stop Conditions

- 需要第二发布点才能满足读取；State 无法以结构共享生成快照；现有历史读必须改变语义；需要修改 Owns 外文件才能编译。
