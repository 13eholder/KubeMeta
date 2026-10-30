# Stage 021：启动模块清理

**类型**：refactor
**日期**：2026-10-24 — 2026-10-24
**状态**：done
**决策者**：项目用户

## MISSION（本轮目标）

- 目标：把启动装配路径的重复 meta 领域类型收敛到 `command/meta.rs` 单一正本，并按职责拆分 `bootstrap`，使启动模块可读、可验证，外部行为保持不变。
- 用户：Server 维护者与后续启动路径修改者。
- 成功标准：`PeerIdentity`、`StoreRecord`、`CommandMeta`、扁平 `RegionRoute` 与旧 `kv::KeyRange` 从生产代码删除；启动与 KV 路径只使用 `command::meta`；`bootstrap.rs` 只保留入口、编排、错误与常量，拓扑发现/校验移入子模块；现有启动、恢复与 RPC 测试全部通过。
- 约束：本轮为纯重构；不新增注释；不新增兼容 alias；不改变协议、持久化文件格式或 Raft 日志编码；主模型直接实施，无 Task Contract。
- 不做：不修改 Scheduler、proto、client/go；不新增启动校验或重试。

## 应然文档（我们计划怎么做）

| 文档 | 来源技能 | 说明 |
|------|----------|------|
| [启动模块清理规范](./spec/startup-cleanup.md) | spec-driven-development | 类型收敛、bootstrap 分层、行为冻结与验证 |

## ADR（实现前决策，必填）

| ADR | 状态 | 决策内容 | 适用任务／修订 |
|-----|------|----------|---------------|
| [ADR-067](./docs/adr/ADR-067-startup-meta-model-and-bootstrap-split.md) | 已接受（D5 被 ADR-068 取代） | `command/meta.rs` 为唯一 meta 正本；删除四类重复表示；bootstrap 按身份、拓扑、资源拆分；启动行为冻结 | TASK-002～TASK-005 |
| [ADR-068](./docs/adr/ADR-068-key-range-single-source.md) | 已接受 | `meta::KeyRange`/`KeyInterval` 成为唯一生产类型；bincode 日志字节由回归测试固定 | TASK-006 |

## 实现计划

| 文档 | 来源技能 | 说明 |
|------|----------|------|
| [Plan](./tasks/plan.md) | planning-and-task-breakdown | 分批迁移与检查点 |
| [Task](./tasks/todo.md) | planning-and-task-breakdown | TASK-001～TASK-005 与验收条件 |

## Task Contracts（委派执行边界）

| Task | Contract | 状态 | Deviation / Evidence |
|------|----------|------|----------------------|

主模型直接实施，无委派契约。

## 实然文档（我们实际做成了什么样）

| 文档 | 来源技能 | 说明 |
|------|----------|------|
| [实施与验证记录](./verify/implementation.md) | 实现与验证 | 类型迁移、bootstrap 拆分、真实命令输出 |

## 应然 vs 实然差异

无差异。类型迁移、bootstrap 分层与 `KeyRange` 接线均按 ADR-067/ADR-068 完成；编码兼容回归通过，无范围偏离。

## 验证结果

| 检查项 | 状态 | 证据 |
|--------|------|------|
| 重复类型清零 | 通过 | `rg` 无 `PeerIdentity`/`StoreRecord`/`CommandMeta`/旧 `KeyRange` 命中 |
| Server 测试 | 通过 | `cargo test -p server` 225 项（含 bincode 兼容回归） |
| Scheduler 测试 | 通过 | `cargo test -p scheduler` 169 项 |
| 格式与 Clippy | 通过 | `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets -- -D warnings` |
| Go 客户端 | 通过 | `go test ./...` |
| 链接与 INDEX | 通过 | 2026-10-24 封版检查，21 个 Stage 与 INDEX 一致 |

## 学习摘要

- 下次这样做：先冻结行为不变量，再按类型→codec→装配层顺序迁移，编译器可暴露全部调用点。
- 下次别这样做：对影响 Raft 日志编码的数据面类型，先写兼容回归再迁移，不要靠“beta 不兼容”放行。

## 修订 1（2026-10-24）

- 原封版基线：`docs: 封版 Stage 019/020 并同步索引` 之后的 Stage 021 工作副本。
- 原因与范围：用户要求执行元数据迁移；将 ADR-067 D5 暂缓的 `KeyRange`/`KeyInterval` 纳入，删除 `kv::KeyRange` 与 `#[allow(dead_code)]`，以回归测试证明 Raft 日志字节不变。
- ADR：[ADR-068](./docs/adr/ADR-068-key-range-single-source.md) 已接受并取代 ADR-067 D5。
- 新增任务：TASK-006。
- 验证与封版结果：`cargo test -p server` 225 项、`cargo test -p scheduler` 169 项、格式/Clippy/Go 全通过；编码兼容回归通过；已恢复 `done`。

## 关联

- 上一轮 Stage：[020](../020-server-consistency-review/STAGE.md)
- 下一轮计划：[022](../022-error-thiserror-cleanup/STAGE.md) 手写 Error 收敛；`KeyRange` 迁移已完成，见 ADR-068 与兼容回归测试。
