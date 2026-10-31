# Stage 023：启动身份与运行地址分离

**类型**：refactor
**日期**：2026-10-31 — 2026-11-01
**状态**：done
**决策者**：项目用户

## MISSION（本轮目标）

- 目标：复用既有 Store/Region/Peer 与 SharedStorage，落实 R4 的身份、启动恢复、Raft 成员与运行地址发现，并完成真实行为验收及 reviewer 代码审查。
- 用户：Server/Scheduler 与自研 Go 客户端维护者。
- 成功标准：实现满足 Spec 的 11 项有效验收（V06 已撤销），完整迁移直接消费路径；代码完成后经 reviewer 讨论达成一致。
- 约束：缺必要身份 fail-fast；元数据先同步持久化再启动；网络地址不落持久元数据；启动/服务非原子，正常暂时拒绝由客户端按原确定性与预算重试。
- 不做：系统尚未运行，不设计历史数据/历史请求的兼容、识别、专用拒绝或迁移；不新增存储/连接管理层、single-flight、成员修复器、认证或 TTL。不清空用户目录、不追改已封版 Stage。

## 应然文档（我们计划怎么做）

| 文档 | 来源技能 | 说明 |
|---|---|---|
| [启动身份规格](spec/startup-identity.md) | spec-driven-development | 仅当前模型、首次成形/自然恢复、当前错误与 11 项有效验收 |

## ADR（实现前决策）

| ADR | 状态 | 决策内容 | 适用任务 |
|---|---|---|---|
| [ADR-070](docs/adr/ADR-070-persistent-identity-runtime-address.md) | 已接受 R4，两条 reviewer AGREE | 就地复用身份/存储/Factory，删除历史防护与预设管理层 | TASK-002～TASK-010、TASK-013 |
| [ADR-071](docs/adr/ADR-071-phased-startup-and-retry.md) | 已接受 R4，两条 reviewer AGREE | 复用首次成形/自然恢复，删除新增成员修复承诺 | TASK-006～TASK-010、TASK-013 |

本轮声明替代旧地址恢复决定，不修改已封版文档。最终状态以 ADR 正文及审查记录为准。

## 实现计划

| 文档 | 来源技能 | 说明 |
|---|---|---|
| [Plan](tasks/plan.md) | planning-and-task-breakdown | 依赖、批次、互斥 owner 与验证命令 |
| [Task](tasks/todo.md) | planning-and-task-breakdown | TASK-001～013 全部完成，实施证据及 reviewer 共识已归档 |

## Task Contracts（委派执行边界）

| Task | Contract | 状态 | Deviation / Evidence |
|---|---|---|---|

用户本轮要求主模型独立完成代码，仅在代码完成后委派 reviewer；未使用其他 sub agent。实现按已接受 ADR/Spec 顺序集成，无可编辑子代理，因此没有实现委派 Contract；本轮两条 reviewer 均只读，未授予代码写权限。

## 实然文档（本轮实际产出）

| 文档 | 说明 |
|---|---|
| [设计与实施审查记录](verify/design-review.md) | 分别保存设计共识、本轮命令/真实进程证据、有效验收映射及实施审查 |

当前实现、本轮行为验收与 reviewer 实施审查均已完成；两个 reviewer 对最新实际代码明确 AGREE 实施 R4，四项 P2 已修复并复验。2026-11-01 用户审核通过并授权封版，Stage 状态为 done。

## 应然 vs 实然差异

| 类别 | 原始基线 | 本轮结果 | 原因与依据 | 稳定结论回沉淀 | 正本 | 后续 |
|---|---|---|---|---|---|---|
| 用户裁定的规范变更 | 独立身份文件与原地址恢复 | SharedStorage稳定身份、地址运行态 | 用户裁定；ADR-070 / Spec S2～S9 | 是 | [持久元数据与启动](../../architecture/invariants.md#持久元数据与启动) | 实现、行为验收及代码审查完成 |
| 用户明确的启动语义 | 独立计划可能被理解为原子开门 | 分阶段可见，正常过渡错误由调用方重试 | 用户补充；ADR-071 / Spec S1、S4、S10 | 是 | [启动装配顺序](../../architecture/request-flow.md#启动装配顺序) | 保留原结果确定性与重试预算 |
| 用户收窄范围 | R2 Spec额外规定快照文件头与CRC覆盖 | R3撤回扩展，Node类型联动沿用既有快照恢复与发布机制 | 用户要求不做多余扩展；ADR-070 D3 / Spec S1、S3、S11 | 是 | [快照不变量](../../architecture/invariants.md#逻辑快照与原子安装)、[快照生命周期](../../architecture/request-flow.md#逻辑快照与运行中追赶) | TASK-012完成，现有恢复验收通过 |
| 用户修正前提并要求重审 | R3仍包含历史拒绝、预设管理层和新增成员修复 | R4只处理当前模型，复用既有模块与首次成形/自然恢复 | 系统尚未运行，无需兼容或拒绝过去请求；ADR-070/071与Spec R4 | 是 | [当前模型前提](../../architecture/invariants.md#持久元数据与启动)、[装配边界](../../architecture/module-boundaries.md#允许依赖与装配白名单)、[恢复流程](../../architecture/request-flow.md#启动装配顺序) | TASK-013完成，无待定扩展 |
| 实施审查修正 | 共享目录竞态、发现错误分支和连接生命周期缺口 | 幂等创建共享祖先，发现侧有界等待、旧连接退休和主动取消隔离 | 两条reviewer的四项P2；修复前复现、修复后真实回归及源码复审 | 是 | [Go请求路径](../../architecture/request-flow.md#go-client-发现与请求路径)、[运行错误边界](../../architecture/invariants.md#受信部署前提) | 全部关闭，两条切片AGREE实施R4 |

五项稳定结论均已回沉淀到上表正本；本轮没有未闭合任务、临时例外或新增技术债，[技术债台账](../tech-debt-tracker.md)的既有事项保持原状态。

## 验证结果

| 检查项 | 状态 | 证据 |
|---|---|---|
| reviewer 设计共识 | R4 复核通过，无剩余阻断 | verify/design-review.md，R-03/R-04 已关闭 |
| 文档链接与Stage/ADR索引、封版门禁 | 2026-11-01本次检查通过 | verify/design-review.md中的封版验收；原执行记录保留日期 |
| 实现行为、构建与测试 | 本轮通过，实施审查通过 | Rust395、Go及race、N=1/N=3真实恢复与实际devstart；verify/design-review.md |
| reviewer 实施共识 | 两条切片 AGREE 实施 R4，无剩余技术阻断 | verify/design-review.md，I-01～I-04 已关闭 |

## 学习摘要

- 下次这样做：先核实当前需求，复用现有owner、编码和首次成形算法，再用真实恢复行为验收。
- 下次别这样做：不要为假想历史或未来能力增加保护层，也不要把单个调用取消当作共享连接故障。

## 关联

- 上一轮：[Stage 022](../022-error-thiserror-cleanup/STAGE.md)。
- 系统约束：[不变量](../../architecture/invariants.md)；库事实：[OpenRaft](../../domain/openraft.md)。
- 当前阶段已由用户批准封版，任务与验收闭合；下一轮计划由用户另行决定。
