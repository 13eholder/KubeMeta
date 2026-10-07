# Stage 008：单元测试文件迁移

**类型**：refactor
**日期**：2026-10-07 — 2026-10-07
**状态**：done
**决策者**：项目用户

**执行批准**：2026-10-07 用户给定迁移规则并明确授权"创建新的阶段和 ADR/Spec，然后由主模型执行迁移，用户审阅"。ADR-039 依据该指令成立；不提交、不自动封版，完成后等待用户审阅。

## MISSION（本轮目标）

- 目标：server crate 全部内联 `#[cfg(test)] mod tests` 迁移至 `server/tests/unit/`（镜像 src 相对路径），源文件以 `#[cfg(test)] #[path] mod tests;` 引用，src 只保留生产逻辑与共享测试基础设施。
- 用户：KubeMeta 开发者。
- 成功标准：迁移前后 `cargo test --lib -- --list` 清单逐名一致（50 项）且全绿；全目标测试、`cargo fmt --check`、`cargo clippy --all-targets` 无回归；字符串字面量内容零改动。
- 约束：不创建 `tests/unit.rs` 或 `tests/unit/main.rs`（Cargo 集成测试自动发现边界）；`#[path]` 按源文件所在目录解析；不改变模块树与可见性。
- 不做：不迁移 `node.rs` 的 `test_support` 共享模块与方法级 `#[cfg(test)]`；不改任何测试逻辑与命名；不动 `tests/server.rs` 集成测试；不做注入/冒烟测试。

## 应然文档

| 文档 | 来源技能 | 说明 |
|------|----------|------|
| [Spec](spec/unit-test-relocation.md) | spec-driven-development | r1 已批准；迁移规则、映射表、排除项与验收标准 |

## ADR（实现前决策，必填）

| ADR | 状态 | 决策内容 | 适用任务 |
|-----|------|----------|----------|
| [ADR-039](docs/adr/ADR-039-unit-test-file-layout.md) | 已接受（2026-10-07 用户指令给定规则并授权执行），实际后果已回填 | 单元测试文件布局、`#[path]` 引用方式、字符串内容零改动、排除项与 Cargo 自动发现约束 | TASK-001—004 |

## 实现计划

| 文档 | 来源技能 | 说明 |
|------|----------|------|
| [Plan](tasks/plan.md) | planning-and-task-breakdown | 分阶段执行与门禁 |
| [Task](tasks/todo.md) | planning-and-task-breakdown | 稳定任务及验收编号（TASK-001—004 已全部完成） |

## Task Contracts（委派执行边界）

| Task | Contract | 状态 | Deviation / Evidence |
|------|----------|------|----------------------|

本轮由主模型自行执行（用户指令），无 sub agent 委派，不创建 Contract。

## 实然文档（我们实际做成了什么样）

- 15 个源文件内联 `mod tests` 全部迁出，源文件尾替换为 `#[cfg(test)]` + `#[path]` + `mod tests;` 三行声明；`server/tests/unit/` 新增 15 个镜像文件，目录结构与 `src/` 一致（mvcc/、raft/、service/、service/kv/）。
- 迁出内容逐字保留，缩进规范化由 rustfmt 完成；`config.rs` 的两处多行 raw string（TOML 字面量）内容零改动（ADR-039 D3）。
- 排除项原样：`node.rs` 的 `test_support`（266–299 行）与方法级 `#[cfg(test)]`（`raft/state_machine.rs:35`）未迁；`tests/server.rs` 集成测试未动。
- 稳定结论已回沉淀活文档（2026-10-07 用户指出腐化后修复）：`conventions/testing.md` 来源/核实行更新，新增"位置与布局"小节（镜像路径、`#[path]` 三行声明、`test_support` 与 item 级 cfg 例外、禁设 `tests/unit.rs`/`tests/unit/main.rs`、集成测试边界），正文自包含并链接 ADR-039；`architecture/` 各篇经扫描不涉及测试文件布局，无需改动（`invariants.md` "生产函数内无 cfg(test) 钩子"指函数体内无测试埋点，语义仍准确）。
- 验证证据见 [verify/VERIFY.md](verify/VERIFY.md)。

## 应然 vs 实然差异

| 差异类型 | 原始基线 | 实际结果 | 原因 | 批准依据／当前有效来源 | 后续事项 |
|----------|----------|----------|------|----------------------|----------|
| 无差异 | Spec r1 / ADR-039 | 按 15 文件映射表逐文件执行，规则与排除项无偏离 | 样板先行验证后批量迁移 | 不适用 | 无 |

## 验证结果

| 检查项 | 状态 | 证据 |
|--------|------|------|
| AC-01/02 结构核验 | 通过 | [VERIFY.md](verify/VERIFY.md)：src 零残留、15 处声明、15 个镜像文件 |
| AC-03 测试清单一致 | 通过 | 基线/迁移后各 50 项，逐名 diff 为空 |
| AC-04 全量无回归 | 通过 | `cargo test` 50+7 全绿；`cargo fmt --check` exit 0；`cargo clippy --all-targets` exit 0 零警告 |
| AC-05 排除项与边界 | 通过 | `test_support`/方法级 cfg 原样；`tests/unit.rs`、`tests/unit/main.rs` 不存在；集成测试零改动 |

## 学习摘要

- 下次这样做：批量机械迁移先跑单文件样板验证工具链行为（本轮 rustfmt 不改写字符串字面量是关键前提），结构不变量（邻接唯一性、EOF 闭合）写进脚本断言而非人工核对行号。
- 下次别这样做：不对整文件做机械去缩进（会破坏 raw string 内容）；编辑 Markdown 表格不用宽行范围替换（本轮两次覆盖相邻行，靠重读修复）。

## 关联

- 上一轮 Stage：[Stage 007](../007-error-and-invariants/STAGE.md)（in-progress，本轮不与其文件重叠）。
- 下一轮计划：未确定。
