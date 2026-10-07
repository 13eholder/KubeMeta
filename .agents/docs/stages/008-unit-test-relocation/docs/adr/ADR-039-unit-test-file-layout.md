# ADR-039：单元测试文件布局与 `#[path]` 引用

**状态**：已接受（2026-10-07，用户指令给定迁移规则并授权执行）
**适用**：server crate 全部内联单元测试模块；Stage 008 TASK-001—004

## 背景

server crate 15 个源文件在文件尾内联 `#[cfg(test)] mod tests`（约 3100 行），生产逻辑与测试代码混于同一文件。用户裁定将单元测试迁出 src，迁移规则由用户给定：`server/src/<相对路径>.rs -> server/tests/unit/<相对路径>.rs`，源文件以 `#[path]` 引用测试文件。

## 决策

1. **布局镜像**：测试文件置于 `server/tests/unit/` 下，相对路径与源文件在 `server/src/` 下的相对路径一致（如 `src/mvcc/state_machine.rs -> tests/unit/mvcc/state_machine.rs`）。
2. **引用方式**：源文件尾部的内联块整体替换为 `#[cfg(test)]` + `#[path = "<相对路径>"]` + `mod tests;` 三行；`#[path]` 按源文件所在目录解析（深度 1 为 `../tests/unit/…`，深度 2 为 `../../tests/unit/…`，深度 3 为 `../../../tests/unit/…`）。模块树位置不变：测试仍是源模块的子模块 `tests`，`use super::*`、`crate::…`、`crate::node::test_support` 引用与 `pub(crate)` 可见性全部保持，仍由 `cargo test --lib` 作为 lib crate 单元测试执行。
3. **内容零改动**：迁出内容逐字保留（含字符串字面量内部的行首缩进），文件级缩进规范化交给 rustfmt——rustfmt 重排代码缩进但从不改写字符串字面量内容，因此 `config.rs` 等含多行 raw string 的测试不受破坏。禁止用文本工具对整文件做机械去缩进。
4. **排除项**：`src/node.rs` 的 `#[cfg(test)] pub(crate) mod test_support` 是跨模块共享测试基础设施（peer/raft/router/server/service::kv 消费），不是单元测试模块，保留原位；item 级 `#[cfg(test)]`（如 `raft/state_machine.rs` 的 `membership()`）同样保留。
5. **Cargo 自动发现约束**：禁止创建 `server/tests/unit.rs` 或 `server/tests/unit/main.rs`——Cargo 会将其识别为集成测试目标（独立 crate，失去 `pub(crate)` 访问且会因引用不到而编译失败）；`tests/unit/` 子目录内文件仅被 `#[path]` 引用时编译。`tests/unit/server.rs` 与既有集成测试 `tests/server.rs` 路径不同，无冲突。

## 后果

- 非测试构建不解析测试文件（`#[cfg(test)]` 在声明处短路），生产编译零影响。
- src 文件只剩生产逻辑（`test_support` 与 item 级 cfg 除外），测试位置与被测模块镜像对应，按路径即可定位。
- 工具链（rustfmt/clippy/rust-analyzer）经模块树正常发现并处理 `#[path]` 引用的文件。
- 后续新增单元测试遵循同一布局：先在 `tests/unit/` 建镜像文件，源文件尾加 `#[path]` 声明。

## 实际后果与证据

- 15 个文件按决策迁移完成：src −3032/+31 行，`tests/unit/` 新增 15 个镜像文件。
- 测试集合零变化：`cargo test --lib -- --list` 基线与迁移后均 50 项且逐名一致；全目标测试 50+7 全绿。
- `config.rs` raw string 内容逐字保留，缩进规范化经 rustfmt 无格式 diff（`cargo fmt --check` exit 0）。
- 证据：[Stage 008 验证记录](../../verify/VERIFY.md)。
