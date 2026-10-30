# Stage 022：手写 Error 收敛到 thiserror

**类型**：refactor
**日期**：2026-10-24 — 2026-10-24
**状态**：done
**决策者**：项目用户

## MISSION（本轮目标）

- 目标：找出 KubeMeta Rust workspace 中所有手写 `std::error::Error` 实现，用 `thiserror` 替换，并保持 Display 文本与 source 链不变。
- 用户：Server/Scheduler 维护者。
- 成功标准：`rg` 不再命中手写 `impl std::error::Error`/`fn source(`；`BindError`、`RunError`、`RemoteRejection` 的行为、错误文本与 source 下转型不变；全量测试通过。
- 约束：纯重构；不新增错误变体、不改变公开错误类型形态、不改变日志/CLI 输出；主模型直接实施，无 Task Contract。
- 不做：不把非 Error 的 Display 类型（`OutcomeUnknownCause`、`ControlPlaneOperation`、`CanonicalAddress`）强行改成 Error；不修改 proto、client/go 或 Scheduler 语义。

## 应然文档（我们计划怎么做）

| 文档 | 来源技能 | 说明 |
|------|----------|------|
| [手写 Error 收敛规范](./spec/error-thiserror.md) | spec-driven-development | 清单、转换规则、行为保持与验证 |

## ADR（实现前决策，必填）

| ADR | 状态 | 决策内容 | 适用任务／修订 |
|-----|------|----------|---------------|
| [ADR-069](./docs/adr/ADR-069-manual-error-thiserror.md) | 已接受 | 透明 wrapper 保留 `BindError`/`RunError` 的 source 语义；cleanup 链格式移入 `RunFailure`；`RemoteRejection` 直接派生 | TASK-002～TASK-003 |

## 实现计划

| 文档 | 来源技能 | 说明 |
|------|----------|------|
| [Plan](./tasks/plan.md) | planning-and-task-breakdown | 三个错误类型的替换顺序 |
| [Task](./tasks/todo.md) | planning-and-task-breakdown | TASK-001～TASK-004 与验收条件 |

## Task Contracts（委派执行边界）

| Task | Contract | 状态 | Deviation / Evidence |
|------|----------|------|----------------------|

主模型直接实施，无委派契约。

## 实然文档（我们实际做成了什么样）

| 文档 | 来源技能 | 说明 |
|------|----------|------|
| [实施与验证记录](./verify/implementation.md) | 实现与验证 | 替换结果、source/Display 回归与命令输出 |

## 应然 vs 实然差异

无差异。三处手写 Error 按 ADR-069 替换；Display/source 行为与公开类型形态保持，cleanup 链逐字一致。

## 验证结果

| 检查项 | 状态 | 证据 |
|--------|------|------|
| 手写 Error 清零 | 通过 | `rg 'impl .*error::Error|impl Error for|fn source\('` 无命中 |
| 定向回归 | 通过 | cleanup source、bind failure、bind conflict 测试 |
| 格式与 Clippy | 通过 | `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets -- -D warnings` |
| Server/Scheduler 测试 | 通过 | `cargo test -p server -p scheduler` 394 项 |
| Go 客户端 | 通过 | `go test ./...` |
| 链接与 INDEX | 通过 | 2026-10-24 封版检查，22 个 Stage 与 INDEX 一致 |

## 学习摘要

- 下次这样做：先保留 wrapper 的 source 语义，再用 `#[error(transparent)]` 委托；自定义聚合展示下沉到内层错误。
- 下次别这样做：为了让 Display 类型统一而给非 Error 类型强行加 Error 实现。

## 关联

- 上一轮 Stage：[021](../021-startup-module-cleanup/STAGE.md)
- 下一轮计划：无。
