# Stage 020：Server 一致性审查与重构

**类型**：refactor
**日期**：2026-10-24 — 2026-10-24
**状态**：done
**决策者**：项目用户

## MISSION（本轮目标）

- 目标：落实 Server 全量审查的 19 项修改，消除写结果、快照、恢复与关闭正确性风险，并统一阻塞 I/O、发布视图、错误、任务和模块边界。
- 用户：项目维护者与后续 Server 开发者。
- 成功标准：19 项均有代码落点；受影响调用方与活文档同步；格式化、编译、Clippy 和允许的现有测试通过；reviewer 对抗审查无开放阻断。
- 约束：主模型直接实施，代码不新增注释；迁移代码保留已有注释；不新增注入、模拟或冒烟测试，不修改用户已有 `task.md`。
- 不做：扩大 etcd API 子集、引入兼容 shim、保留并行第二套领域/后端实现、修改独立 Scheduler 服务功能。

## 应然文档（我们计划怎么做）

| 文档 | 来源技能 | 说明 |
|------|----------|------|
| [Server 全量审查](./spec/server-review.md) | ponytail-review | 19 项问题、修复方向与实施顺序 |

## ADR（实现前决策，必填）

| ADR | 状态 | 决策内容 | 适用任务／修订 |
|-----|------|----------|---------------|
| [ADR-066](./docs/adr/ADR-066-server-consistency.md) | 已接受 | 写结果、current 快照、阻塞 I/O、停止顺序、完整视图与单一领域正本 | TASK-002～013 |

## 实现计划

| 文档 | 来源技能 | 说明 |
|------|----------|------|
| [Plan](./tasks/plan.md) | planning-and-task-breakdown | 分批实施与检查点 |
| [Task](./tasks/todo.md) | planning-and-task-breakdown | TASK-001～013 与验收条件 |

## Task Contracts（委派执行边界）

| Task | Contract | 状态 | Deviation / Evidence |
|------|----------|------|----------------------|

主模型直接实施；reviewer 为只读审查，不需要实现 Task Contract。

## 实然文档（我们实际做成了什么样）

| 文档 | 来源技能 | 说明 |
|------|----------|------|
| [实施与验证记录](./verify/implementation.md) | 实现与验证 | 19 项实现、真实验证和审查处置 |

## 应然 vs 实然差异

| 差异类型 | 原始基线 | 实际结果 | 原因 | 批准依据／当前有效来源 | 后续事项 |
|----------|----------|----------|------|----------------------|----------|
| 规范变更 | 原 OutcomeUnknown 只有 Timeout/ReplyLost | 新增 ForwardToLeader cause 与 optional leader hint，Go 仍禁止未知写重放 | 写回执确定性必须保守，不能让普通重路由误报 | 用户授权审查修复；ADR-066 D1 | 无 |
| 规范变更 | Config 使用 String 地址和 usize 容量 | 改为 SocketAddrV4、NonZeroUsize，with_heartbeat_intervals 返回类型化结果 | 在配置边界拒绝非法值并删除重复解析 | 用户授权 beta 干净切换；ADR-066 D6 | 无 |
| 规范变更 | 快照 bincode Vec 载荷 | 改为 meta + 记录数 + 逐记录流式载荷 | 消除状态机线程全量收集/排序和双份内存 | 用户授权 beta 格式重构；ADR-066 D2 | 无 |
| 计划偏离 | 本地非 leader 检查位置未固定 | 固定在 TSO 取号后、Raft admission 前 | 保留确定拒绝，同时让屏障测试不依赖 follower 追平时序 | 实施验证记录；ADR-066 D1 | 无 |

## 验证结果

| 检查项 | 状态 | 证据 |
|--------|------|------|
| 骨架、链接与 INDEX 检查 | 通过 | 2026-10-24 封版复检：12 份本轮/架构文档无缺失链接；21 个 Stage 与 INDEX ID 一致 |
| Server 单元与集成测试 | 通过 | 封版复跑 `cargo test -p server -p scheduler` 393 项（server 224、scheduler 169）；详见[实施与验证记录](./verify/implementation.md) |
| Go 测试与协议生成 | 通过 | `client/go/generate.sh`、`go test ./...`；封版复跑 Go 全包通过 |
| 格式与 Clippy | 通过 | 封版复跑 `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets -- -D warnings` 通过 |
| Reviewer 对抗审查 | 通过 | `Stage020FinalReview` 复审 AGREE；首轮 2 项阻断关闭，无开放 Must/Should fix |

## 学习摘要

- 下次这样做：写回执、快照 current 与停止顺序先落 ADR，再按失败来源拆分实现与回归。
- 下次别这样做：把 Scheduler 元数据就绪当成 Store listener/装配就绪，等待条件必须对准真实交接点。

## 关联

- 上一轮 Stage：[019](../019-manual-opt-refactor/STAGE.md)
- 下一轮计划：[021](../021-startup-module-cleanup/STAGE.md) 启动模块清理。
