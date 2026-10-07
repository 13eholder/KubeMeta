# 测试规范

**来源**：AGENTS.md 测试规范；示例与布局取自 `server/tests/unit/` 与 `server/tests/server.rs` 现有测试
**最后核实**：2026-10-07（单元测试迁移至 `server/tests/unit/` 并以 `#[path]` 引用，同步布局约定；此前 2026-09-22 收紧命名：场景能隐含的显然行为段省略）

## 命名

Rust 单元测试函数统一命名为 `test_<场景>_<行为>`：

- 场景和行为使用业务语义。
- 行为不得写成"动词 + 名词"的冗长形式，不重复场景已经隐含的前置条件与显然结果；场景本身已隐含断言时，行为段整个省略（`test_<场景>`）。
- 行为段只在断言无法从场景推断时保留（如并发形状这类同一场景有多种可能结果的）。

## 示例

本仓库实际使用的命名：

```rust
✅ test_kv_txn_upsert                // 场景即断言：kv txn 更新路径
✅ test_txn_compare_unsupported      // 场景 txn_compare + 行为 unsupported：不支持形状被拒绝
✅ test_apply_failed                 // 场景已隐含 applied 前进；不再写 advances_applied
✅ test_bind_conflict                // 集成；场景已隐含目录保持；不再写 preserves_fresh_directories
✅ test_concurrent_txn_pipelined       // 行为不显然（并发下提案流水线化），保留行为段
✅ test_region_bounds                 // 场景 region_bounds + 行为：边界接受与越界拒绝成组断言
```

反例：

```rust
❌ test_apply_failed_txn_advances_applied
   // 复述显然结果：apply_failed 场景下 applied 前进是唯一合理断言（已被用户改为 test_apply_failed）
❌ test_bind_conflict_preserves_fresh_directories
   // 同上：场景已隐含目录不被破坏（已被用户改为 test_bind_conflict）
❌ test_txn_compare_mod_revision_eq_zero_then_success_put
   // 行为冗长：场景 test_txn_create 已隐含 Compare(ModRevision == 0) + Success(Put) + NoFailure
❌ test_apply_txn_returns_ok
   // 行为无业务语义；"returns_ok" 不表达任何可观测契约
❌ test_getter / test_config_default
   // trivial 场景，不测（见下）
```

## 测什么、不测什么

- 测试的是模块的**可观测行为**（输入 → 输出 / 状态变化 / 错误映射），不是内部实现（私有字段、内部调用顺序、中间数据结构）。
- trivial 场景不做测试：getter/setter、unimplemented 分支、纯转发。
- 每个受支持的转换形状至少一个成功测试；每类不支持的字段或 operation 至少一个拒绝测试。

## 位置与布局

- 单元测试与生产代码分文件：测试文件位于 `server/tests/unit/`，相对路径与源文件在 `server/src/` 下一致（如 `src/mvcc/state_machine.rs` → `tests/unit/mvcc/state_machine.rs`）。
- 源文件尾以三行声明引用测试文件：`#[cfg(test)]` + `#[path = "<相对源文件所在目录的路径>"]` + `mod tests;`。模块树位置不变：测试仍是源模块的子模块，`use super::*`、`crate::…` 引用与 `pub(crate)` 可见性照常，仍由 `cargo test --lib` 作为 lib 单元测试运行。
- 新增单元测试沿用同一布局：先建 `tests/unit/` 镜像文件，源文件尾加 `#[path]` 声明。
- 跨模块共享的测试基础设施不是单元测试模块，保留在 src（如 `node.rs` 的 `pub(crate) mod test_support`）；item 级 `#[cfg(test)]`（测试专用访问器）同样保留原位。
- 禁止创建 `server/tests/unit.rs` 与 `server/tests/unit/main.rs`：Cargo 会将二者识别为集成测试目标（独立 crate，失去 crate 内可见性）。
- 跨模块端到端行为用集成测试（`server/tests/server.rs`，独立 crate，只经对外出口访问）。

## 运行

```bash
cargo test -p server --lib  # server 库单元测试
cargo test -p server        # server 包测试（含集成测试）
cargo test --workspace      # workspace 全量测试
```
