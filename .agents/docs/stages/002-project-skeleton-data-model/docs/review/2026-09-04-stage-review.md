# Stage 002 整体实现审查报告

**日期**：2026-09-04
**评审对象**：`server/` 当前工作区代码（`1f919ee` 及之后的注释、命名修正）
**评审基准**：[STAGE.md](../../STAGE.md) 成功标准、[MODULE-LAYOUT-DESIGN.md](../../MODULE-LAYOUT-DESIGN.md)、[KV-STATE-MACHINE-DESIGN.md](../../KV-STATE-MACHINE-DESIGN.md)、[API-SUBSET.md](../../API-SUBSET.md)、[ADR-001](../adr/ADR-001-command-conversion-boundary.md)~[ADR-004](../adr/ADR-004-index-limited-range-materialization.md)
**评审方式**：主 Agent 直接通读全部 3564 行源码与 46 个测试，对关键语义逐步演算，并独立运行测试、Clippy、fmt 与依赖方向检查。

> 本报告是 Stage 整体审查，区别于 2026-09-01 针对 ADR-003 前快照的评审。`MvccStateMachine`/`MvccReader`/`MvccSnapshot` 当时尚未实现，不在本报告范围内。

## 裁决

**批准** —— 无 Critical、无 Required。实现与阶段目标和全部已接受 ADR 一致。审查发现的 5 个测试命名违规已在审查后当场修正；`NormalizedRange` 相关注释已补充。其余发现均为 Optional/Nit/FYI。

## 成功标准逐项核对

| 成功标准 | 结论 | 证据 |
|---|---|---|
| 模块骨架与依赖方向 | ✅ | `command/service/mvcc` 三分；`grep` 确认 `command/`、`mvcc/` 零 proto/tonic 引用；proto 转换全部位于 `service/` |
| State/KeyIndex 隐藏 | ✅ | `mvcc.rs` 仅声明私有 `mod`，无 re-export；所有类型 `pub(crate)` 且不出模块 |
| KeyIndex 与 etcd v3.6.5 语义对齐 | ✅ | generation/墓碑关闭/历史 lookup 语义经逐步演算等价（见下） |
| 可编译、测试通过 | ✅ | `cargo test -p server`：46 passed；`cargo clippy -p server --all-targets -- -D warnings` 与 `cargo fmt --all -- --check` 通过 |
| API 子集 Command + 受约束转换 | ✅ | KV Range/Txn/Compact、Watch Create/Cancel/Progress、LeaseGrant、Maintenance Status 全部有 `TryFrom`/`From`，约束与 API-SUBSET 逐条对应 |

## 关键正确性演算

1. **`KeyHistory::lookup` version 计算**：内部表示与 etcd 不同（`tombstone` 也递增 `generation.version`），但墓碑同时计入 `later_revisions`，两者抵消。验证：revs=[1,2,3,4(墓碑)]、version=4，lookup(3) → 4−1=3 ✓，lookup(1) → 1 ✓。可观测 `IndexRecord` 与 etcd 等价。
2. **历史空档**：gen1 关闭于 rev 4、gen2 创建于 rev 8 时 lookup(5)：gen2 因 `5 < created` 跳过，gen1 因 `5 ≥ tombstone` 返回 None ✓。
3. **三后端 compare 语义一致**：墓碑后 `current=None` → `IfModRevision(0)`/`IfVersion(0)` 均判定为不存在 → 允许重建 ✓（`test_backends_mutation_equivalence` 覆盖）。
4. **no-op 不建空资源**：Prefix 在临时 `DualTree` 上先试写、非空才插入；TripleMap 的 `or_default` 只在确定写入后执行；空删除/compare 失败均提前返回 ✓（`test_backends_noop_equivalence` 覆盖）。
5. **ADR-004 契约**：三后端均在物化前处理 `count_only`，索引阶段限量收集，`finish_range` 只算 `more`+`keys_only` ✓。
6. **ADR-003 拒绝面**：`[0]+[0]`（`key < range_end` 断言）、跨资源（`strip_prefix` expect）、逆序、`/registry/pods//` 假根（`is_resource_prefix` 拒绝）均核实 ✓。

## 已处理发现

### 1. 测试命名违规（5 项）

`test_<场景>_<行为>` 规则要求行为不得写成"动词+名词"冗长形式。以下测试行为部分为动词短语，已全部改为业务名词：

| 原名 | 现名 |
|---|---|
| `test_dual_tree_stores_and_splits_full_tombstone` | `test_dual_tree_split_tombstone` |
| `test_triple_map_stores_full_tombstone` | `test_triple_map_tombstone` |
| `test_revision_value_stores_full_key_value` | `test_revision_value_tombstone` |
| `test_range_limits_and_counts_visible_revisions_after_tombstones` | `test_index_range_limit` |
| `test_backends_limited_range_filters_tombstones` | `test_backends_range_limit_tombstone` |

`test_index_lifecycle`、`test_key_split` 为 ADR-002 约定保留的历史名称，未动。其余 41 个测试命名与 `tests::command::<service>`、`tests::mvcc::<module>` 位置均合规。

### 2. `NormalizedRange` 注释缺失

已补充 `KeyRange`、`NormalizedRange`、`NormalizedRange::new`、`normalize_resource_root` 文档注释；`new` 的四个分支逐一标注对应的 Kubernetes 调用形态（单点、无尾 `/` 资源根、带尾 `/` LIST 与续页、namespace 有界区间）。

## 未处理发现（Optional/Nit/FYI）

- **Optional**：`split_key` 对 `/registry`、`/registryX` 这类少于 3 段的输入以越界 panic 拒绝，消息无领域信息。属契约外输入，ADR-003 允许断言拒绝，但建议显式断言。
- **Optional**：MODULE-LAYOUT-DESIGN §8 仍把 `mvcc → command` 列为允许方向，与 ADR-002「State/Backend 不得依赖 Command」相悖；代码已按 ADR-002 实现。注：后续 `MvccStateMachine` 作为 apply 层按 KV-STATE-MACHINE-DESIGN §6.2 接收 Command，该方向对 apply 层有效，文档需澄清适用范围。
- **Nit**：`command/result.rs` 为空占位模块，待 apply 结果类型落地时填充或删除。
- **Nit**：`test_resource_split_supported` 实际断言空 State 上 canonical 前缀返回 `None`，名不副实。
- **Nit**：`test_watch_cancel` 只覆盖 `watch_id = 0`，可补正 ID 用例。
- **Optional（性能）**：`KeyIndex::range/count` 与 TripleMap 范围扫描为 range bound 各做一次 `Bytes::copy_from_slice`；`imbl::OrdMap::range` 支持借用键界（`Bytes: Borrow<[u8]>`）可零分配，留待 benchmark 阶段决定。
- **FYI**：RPC stub 为 `unimplemented!()`，接入前需替换为业务实现或 gRPC `UNIMPLEMENTED`；crate 级 `#![allow(dead_code, ...)]` 是原型阶段决定，退出原型时收紧；`server` 暂持有未使用的 `tokio`/`async-stream` 依赖。

## 验证记录

| 检查项 | 结果 |
|--------|------|
| `cargo test -p server` | 46 passed，0 failed |
| `cargo clippy -p server --all-targets -- -D warnings` | 通过 |
| `cargo fmt --all -- --check` | 通过（仅 nightly-only 配置提示） |
| 测试命名/位置规范 | 46 个测试均为 `test_<场景>_<行为>`，位于 `tests::command::<service>` 或 `tests::mvcc::<module>` |
| 依赖方向 | `command/`、`mvcc/` 无 proto/tonic/Command 反向依赖；`server` 无 `thiserror` 直接依赖（ADR-001 后果已落实） |
