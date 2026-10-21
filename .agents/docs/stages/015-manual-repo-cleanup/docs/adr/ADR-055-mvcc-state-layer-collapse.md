# ADR-055：MVCC 执行层直持后端并收敛快照物化

## 状态

已接受（用户主刀实施后补记）

## 日期

2026-10-19

## 上下文

[ADR-002](../../../002-project-skeleton-data-model/docs/adr/ADR-002-mvcc-state-backend-candidates.md) 建立了三候选后端加 `State<B>` 泛型外观的 MVCC 存储结构：`MvccStateMachine` → `State<B>` → `Backend` 三层，`MvccView` 与 `MvccSnapshotView` 再各自包一层 `State<B>`。三候选（EtcdBackend / PrefixBackend / TripleMapBackend）的最终选型以真实负载 benchmark 为前提，悬置未决。

2026-10-19 的对抗性架构审查与代码简化审查得出一致结论：

- `State<B>` 的四个方法全部一行转发 `Backend`，是纯透传层；三个泛型结构体同形的原因即在此。
- `MvccSnapshotView` 是单方法类型，唯一作用是延迟物化快照记录。
- 959 行三后端契约测试的三分之二在为两个零生产引用的实现续命。
- Backend 与 KeyIndex 内部的多处 `assert!`/`debug_assert!` 属于重复校验或开发期脚手架；`KeyIndex.modified_revision` 为未读字段。

本轮清理由用户手工执行、主导方向；因实施者即决策者，采用先改后记录模式：代码先行落地，本 ADR 与 Stage 文档事后补记决策与理由。

## 决定

1. **删除 `State<B>` 透传层**（`mvcc/state.rs`）：`MvccStateMachine` 与 `MvccView` 通过 `be: B` 字段直持后端，泛型参数 `<B: Backend = PrefixBackend>` 与默认类型分发语义保持不变。
2. **删除 `MvccSnapshotView` 与 `mvcc/view.rs`**：`MvccView` 移入 `state_machine` 模块统一维护；快照物化改为消费式方法 `MvccView::snapshot(self) -> MvccSnapshot`。结构共享克隆的发布协议不变：apply 循环每次应用后经 `view()` 发布只读句柄，O(n) 记录物化从触发时刻推迟到快照构建时刻。
3. **删除三后端契约测试**（`tests/unit/mvcc/state.rs`）：其主角 `State` 已不存在；`PrefixBackend` 路径的语义覆盖由 `tests/unit/mvcc/state_machine.rs` 承担。
4. **断言与死字段清理**：移除 `write_revision > 0` 入口断言、`DualTree::is_empty` 的双树同空 `debug_assert`、`assert_strictly_ascending` 及其全部调用；`RevisionValueStore` 的双重插入断言收敛为 `unwrap`；删除 `KeyIndex.modified_revision` 未读字段。
5. **保留项**：`Backend` trait、三个候选实现与 `#![allow(unused_imports)]` 再导出豁免本轮不动——ADR-002 的选型前提（真实负载 benchmark）尚未满足，无数据不裁候选生死；候选收敛另立决策。

调用方（`raft/snapshot.rs`、`raft/state_machine.rs`）随结构变化改为持 `MvccView` 并调用 `view()`/`snapshot()`；同批摘除 `AppliedView.membership` 上的 `#[allow(dead_code)]`（字段去留另行裁定）。

## 考虑的替代方案

### 保留 State 层作为稳定外观

优点：调用方不感知后端类型变化。

拒绝原因：四个方法纯转发，调用栈与泛型噪音换不来任何逻辑；三结构体同形正是该层造成的假象。

### 保留 MvccSnapshotView 表达"待物化快照"概念

优点：类型即文档，延迟物化语义有具名载体。

拒绝原因：单方法类型；延迟物化用一个 `MvccView` 值加消费式 `snapshot()` 即可表达，少一个泛型结构体与一份默认参数。

### 本轮直接删除 EtcdBackend 与 TripleMapBackend

优点：立即减约 280 行死实现与 lint 豁免。

拒绝原因：ADR-002 明确最终选型必须依据 benchmark 与运行数据形成后续 ADR；当前无任何负载数据，按数据前提裁撤候选属于无据决策。

## 后果

- MVCC 模块减少 `state.rs`、`view.rs` 两个文件与一个泛型类型；`state_machine.rs` 成为执行层唯一定义点。
- 三后端契约与差分测试不再存在；若未来恢复多后端选型验证，契约测试需随 `Backend` trait 直接重建，不能再依赖已删除的 State 外观。
- 断言清理后，write_revision 正数性与记录有序性不再由存储层防御，完全依赖调用侧前置条件（串行 apply 层分配正全局 revision）。
- `AppliedView.membership` 摘除豁免后处于未读告警状态，等待字段去留裁定。
