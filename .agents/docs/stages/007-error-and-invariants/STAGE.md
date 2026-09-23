# Stage 007：统一错误处理与系统不变量

**类型**：refactor
**日期**：2026-09-23 — 待完成
**状态**：in-progress
**决策者**：项目用户
**文档修订**：r4，2026-09-23 用户逐项裁定三项接口方向后整体接受 ADR/Spec/Task；同日进入实施，TASK-001/003 合同 READY。

## MISSION（本轮目标）

- 目标：让内部错误保留操作语义、运行失败保留原因，装配不变量破坏 fail-fast；错误出口符合已有请求/存储契约。
- 用户：KubeMeta 开发者及自研 Kubernetes 存储客户端。
- 成功标准：描述/登记及未描述 Peer 创建不变量不再作为可恢复错误；请求错误、写结果未知、启动 I/O 与 Raft 错误区分；`Config::load`/`Server::bind` 按实际可达底层类型最小透明包装，保留直接失败的原始 source 或 OpenRaft 已转换的诊断快照，真实启动失败立即停止；日志落盘回调与返回值共享失败分类；相关测试与活文档一致。
- 约束：[系统不变量](../../architecture/invariants.md) 优先；只支持当前单节点单 voter、fresh-start；代码写者串行；先经用户审阅并接受 ADR/Spec/Task，再实施。
- 不做：改变现有描述先行、只为已描述 Region 创建 Peer、随后登记的模式；多节点、恢复、故障注入、revision 上限、额外 MVCC 校验和协议范围扩张。

## 应然文档

| 文档 | 来源技能 | 说明 |
|---|---|---|
| [Spec r4](spec/error-handling.md) | spec-driven-development | 已批准并实施（2026-09-23） |

## ADR（实现前决策）

| ADR | 状态 | 决策内容 | 适用任务 |
|---|---|---|---|
| [ADR-036 r4](docs/adr/ADR-036-error-boundaries-and-invariants.md) | 已接受（2026-09-23），实现于本 Stage 四任务 | 不变量、请求失败、运行失败与最小透明错误边界 | TASK-001—004 |

## 实现计划

| 文档 | 来源技能 | 说明 |
|---|---|---|
| [Plan r4](tasks/plan.md) | planning-and-task-breakdown | 已批准；串行序列 001→003→004→002 全部执行完毕 |
| [Task r4](tasks/todo.md) | planning-and-task-breakdown | 已批准；四任务 AC 均有验收证据 |

## Task Contracts（委派执行边界）

| Task | Contract | 状态 | Deviation / Evidence |
|---|---|---|---|
| TASK-001 | [TASK-001](task-contract/TASK-001.md) | COMPLETED | 2026-09-23 fmt/check 干净；单测 7 过、集成 6 过；deviation 3 项均属 Spec 直接落实 |
| TASK-002 | [TASK-002](task-contract/TASK-002.md) | COMPLETED | 2026-09-23 fmt/check --all-targets 干净、lib 49 过、集成 6 过（BindError::Io AddrInUse）、CLI 双路径 smoke exit=1 带 source 链；deviation none |
| TASK-003 | [TASK-003](task-contract/TASK-003.md) | COMPLETED | 2026-09-23 raft 单测 6 过（含新 append 完成路径测试）；失败分支结构性证据+记录的证据限制；deviation 1 项（新测试）Main 接受 |
| TASK-004 | [TASK-004](task-contract/TASK-004.md) | COMPLETED | 2026-09-23 fmt/check 干净、lib 49 过（含新读屏障 LogId 边界测试）、集成 6 过；deviation none；两项越界发现由 Main 处置 |

## 实然文档

四任务全部完成并验收（2026-09-23）：描述/登记/未描述 Peer 创建 fail-fast；`RegisterError` 删除；append 双出口统一 `StorageError`；读屏障完整 `LogId` 水位比较（新增边界回归测试）；`ConfigLoadError`/`BindError` 薄包装落地，`SharedStorage::open` 直返 RocksDB 错误，CLI 输出 source 链并立即退出。invariants.md 差异段清零（无已知差异）、overview/request-flow/command/error-handling 约定同步终态。待办：advisor 统一对抗评审、Main 终验。

## 应然 vs 实然差异

实现与应然一致，无标"否"行：四任务按合同落地，deviation 均经 Main 审视并接受（TASK-001 三项、TASK-003 一项，均属 Spec 要求的直接落实）。记录在案的证据限制：append 失败分支与 `BindError` 的 RocksDb/RaftNew 路径在无故障注入前提下不可稳定触发，以冻结类型+编译+结构性断言为证（见各合同 Verification）；CLI 诊断由步骤标签+source 链替代原 `with_context` 路径文本，系「同源 io 不带阶段信息」裁定的直接结果。

## 验证结果

| 检查项 | 状态 | 证据 |
|---|---|---|
| 设计与任务审阅 | 已通过 | 2026-09-23 用户整体接受 ADR-036 r4/Spec r4/Task r4 |
| 代码行为与回归 | 通过 | 四任务逐项验收（fmt/check/单测/集成/CLI smoke 真实输出分见各合同）；终验 clippy --all-targets 0 警告、全量复跑 lib 49 过 + 集成 6 过 |
| 对抗评审 | 通过 | 2026-09-23 Stage007Advisor（统一一次，覆盖合并变更集）：blockers 0、不变量回退 0；shouldFix 3 项均为文档中间态残留，已由 Main 逐处修正并复核 |
| 文档链接 | 通过 | 全仓 Markdown 相对链接检查：除已登记技术债的历史 Stage 12 条（tech-debt-tracker 2026-09-18/09-23 行）外 0 失效；Stage 007 与活文档终态一致 |

## 学习摘要

- 流程：逐项裁定 → 整体接受 → Main 按合同核验转 READY → 串行单写者执行 → Main 逐任务集成验证 → 全部完成后统一对抗评审。scout 只读并行冻结第三方实际返回类型，使薄包装合同可精确到变体级，是本轮精度的主要来源。
- 证据边界前置：无法免故障注入稳定触发的失败路径（append 写失败、RocksDb/RaftNew 启动失败）在合同中即声明以冻结类型+编译+结构性断言为证并记录限制，避免 mock echo 型永久测试。
- 工具教训：Main 集成验证的 `fmt --check | head` 管道曾以 head 退出码误报干净（TASK-001 三处违例漏检，TASK-003 轮发现修正）；验证命令必须直接捕获目标命令退出码。
- 文档滞后模式：任务完成度不同的活文档会经历"中间态描述"，收官时须以关键词（待切换/待审/尚未）全仓扫描收口，advisor 统一评审对此有效。

## 关联

- 上一轮：[Stage 006](../006-multiple-raft-skeleton/STAGE.md)（封版历史不回写）。
- 有效约束：[系统不变量](../../architecture/invariants.md)、[请求路径](../../architecture/request-flow.md)、[OpenRaft 0.9.25](../../domain/openraft.md)。
- 活约定：[错误处理原则与模式](../../conventions/error-handling.md)；签名与分类已实施，本文档约束其不被回退。
- 下一轮计划：待本阶段审阅与实施后确定。
