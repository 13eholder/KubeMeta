# Stage 014：多节点 Raft 网络、快照与启动成形

**类型**：feat
**日期**：2026-10-18 — 待完成
**状态**：draft
**决策者**：项目用户

**本次授权**：用户于 2026-10-18 要求立项，先建立 Stage/ADR/Spec 并交给新的 reviewer sub agent 讨论；只有 ADR/Spec 通过后才编写全部 Task Contract，再交给新的 reviewer sub agent；全部完成后等待用户审阅。本轮只交付文档，不实现代码、不提交、不修改活文档正本。

**追加授权**：用户要求合并多个任务的审阅；所有文档更改由主 agent 执行。实施审阅按 R1～R5 合并批次，子 agent 不写 `.agents/docs/**`，TASK-001 与 TASK-014 的文档部分由主 agent 亲自完成。

## MISSION（本轮目标）

- 目标：在 fresh-start 前提下，让 N 个 Store（默认与验收 3）承载同一个全范围 Region，形成 N voter 的 Raft 组；打通 vote/append_entries/install_snapshot；实现快照构建、持久化、分块传输、安装与日志 purge；多节点进程可启动、选举、读写；非 leader 请求可被类型化拒绝并重新路由。
- 用户：后续实施 agent、原型部署操作者、Kubernetes 存储适配开发者与 Go 客户端维护者。
- 成功标准：Spec AC01～AC20 全部有本次真实验收证据；真实 Scheduler + 3 Store 进程可冷启动并完成 Range/CAS；快照追赶与 NotLeader 路由可观察；Rust/Go 构建、测试、格式与静态检查通过。
- 约束：fresh-start；Scheduler、各 Store 的 data/snap 目录为空；不承诺重启恢复、节点重入、旧数据迁移或滚动升级；代码不新增注释；不做故障注入、模拟集群或 mock 网络回声。
- 不做：Scheduler 副本检查与动态 AddLearner/ChangeVoters、CreateReplica、过期副本自毁、Split、多 Region、Watch/Lease/Compact、TLS/鉴权、跨版本兼容、旧 Scheduler V1 迁移。

## 应然文档（我们计划怎么做）

| 文档 | 来源技能 | 说明 |
|---|---|---|
| [Spec](./spec/multi-node-raft-snapshot.md) | spec-driven-development | 目标、R01～R10、AC01～AC20、代码落点、验证与权限边界 |
| [共享接口输入](./spec/interfaces.md) | api-and-interface-design / task-contract | S1～S8 的候选 Rust/proto 签名、生产者/消费者与源码核对 |
| [自包含设计](../../design/raft-network-snapshot-multinode-plan.md) | api-and-interface-design / consistency-and-durability-verification | 完整协议、启动顺序、快照与错误语义；AC 的完整定义 |
| [ADR-054](./docs/adr/ADR-054-multi-node-raft-network-snapshot.md) | documentation-and-adrs | 已裁决的架构决定与拒绝的替代方案 |

## ADR（实现前决策，必填）

| ADR | 状态 | 决策内容 | 适用任务／修订 |
|---|---|---|---|
| [ADR-054](./docs/adr/ADR-054-multi-node-raft-network-snapshot.md) | 已接受（StageSpecReviewer 多轮审查一致，第三轮确认；用户审阅中） | 范围/fresh-start、Scheduler Bootstrap V2、单 voter→learner→voter、gRPC+bincode、逻辑 MVCC 快照、leader-only 心跳、NotLeader、模块边界与验证边界 | TASK-001～014 |

ADR 语义已由 reviewer 审查接受；代码实现仍待用户审阅与后续实施授权。

## 实现计划

| 文档 | 来源技能 | 说明 |
|---|---|---|
| [Plan](./tasks/plan.md) | planning-and-task-breakdown | 波次、依赖、共享文件 ownership、检查点、R1～R5 合并审阅批次与文档所有权 |
| [Task](./tasks/todo.md) | planning-and-task-breakdown | TASK-001～014 及稳定任务验收编号 |

Task Contract 已创建并前向索引（TASK-001～014，正文 READY）；ContractReviewer 复审通过。实施审阅按 R1～R5 合并批次，用户批准前不开始实现。

## Task Contracts（委派执行边界）

| Task | Contract | 批次 | 状态 | Deviation / Evidence |
|---|---|---|---|---|
| TASK-001 | [TASK-001](./task-contract/TASK-001.md) | R1 | READY | 待执行；文档由主 agent 亲自迁移 |
| TASK-002 | [TASK-002](./task-contract/TASK-002.md) | R1 | READY | 待执行；与 TASK-003 同一 Scheduler 批次 |
| TASK-003 | [TASK-003](./task-contract/TASK-003.md) | R1 | READY | 待执行；Scheduler 批次检查点在 TASK-003 后 |
| TASK-004 | [TASK-004](./task-contract/TASK-004.md) | R2 | READY | 待执行 |
| TASK-005 | [TASK-005](./task-contract/TASK-005.md) | R2 | READY | 待执行 |
| TASK-006 | [TASK-006](./task-contract/TASK-006.md) | R3 | READY | 待执行 |
| TASK-007 | [TASK-007](./task-contract/TASK-007.md) | R3 | READY | 待执行 |
| TASK-008 | [TASK-008](./task-contract/TASK-008.md) | R3 | READY | 待执行 |
| TASK-009 | [TASK-009](./task-contract/TASK-009.md) | R4 | READY | 待执行 |
| TASK-010 | [TASK-010](./task-contract/TASK-010.md) | R4 | READY | 待执行 |
| TASK-011 | [TASK-011](./task-contract/TASK-011.md) | R4 | READY | 待执行 |
| TASK-012 | [TASK-012](./task-contract/TASK-012.md) | R5 | READY | 待执行 |
| TASK-013 | [TASK-013](./task-contract/TASK-013.md) | R5 | READY | 待执行 |
| TASK-014 | [TASK-014](./task-contract/TASK-014.md) | R5 | READY | 待执行；文档部分由主 agent 亲自收口 |

## 实然文档（我们实际做成了什么样）

| 文档 | 来源技能 | 说明 |
|---|---|---|
| [实现验证记录](./verify/implementation.md) | 验证 | TODO：实现后记录命令、AC 证据、偏离与未运行项 |

## 应然 vs 实然差异

| 差异类型 | 原始基线 | 实际结果 | 原因 | 批准依据／当前有效来源 | 后续事项 |
|---|---|---|---|---|---|
| TODO | — | — | — | — | — |

## 验证结果

| 检查项 | 状态 | 证据 |
|---|---|---|
| ADR/Spec 对抗审查 | 通过（StageSpecReviewer 多轮一致，第三轮确认；用户审阅中） | [document-review.md](./verify/document-review.md) |
| Task Contract 创建与审查 | 通过（ContractReviewer 复审判定全部 Contract 可以 READY；用户审阅中） | [contract-review.md](./verify/contract-review.md) |
| 合并实施审阅 R1～R5 | 待执行（用户批准实施后） | [plan.md](./tasks/plan.md) |
| AC01～AC20 功能验收 | TODO | TODO |
| 构建、测试、格式、静态检查与 Go 回归 | TODO | TODO |

## 学习摘要

- 下次这样做：TODO（封版时填写）
- 下次别这样做：TODO（封版时填写）

## 关联

- 上一轮 Stage：[013：Scheduler TSO 与 Server 水位读写接入](../013-tso-integration/STAGE.md)。
- 下一轮计划：本轮完成多节点 Raft 网络、快照与启动成形；Scheduler 驱动补副本、节点重入与恢复能力另行开 Stage。
