# Stage 006：Multiple-Raft 元数据与装配骨架

**类型**：feat
**日期**：2026-09-22 — 2026-09-22
**状态**：done
**决策者**：项目用户
**文档修订**：r8 封版；r7 恢复目录并删除 ADR-035、追加处置节；r6 撤销全量故障注入；ADR-031/033/034 r1、ADR-032 r4、Config Spec r2 不变；TASK-001—006 全部完成，15 项 AC 验收通过。

**执行批准**：2026-09-22 用户明确“审阅通过”，批准当前 ADR-032 r4、主 Spec/Plan/Task/Contracts r4 与 Config Spec r1；要求 task agent 实现、reviewer agent 审阅、主模型编排验收。全部任务完成后等待用户审阅，不提交、不自动封版。

## MISSION（本轮目标）

- 目标：唯一 Config/StoreMeta 经 GlobalCtx 共享，配置按需读取不缓存；按“空构造 → 资源创建 → 显式登记”建立 Multiple-Raft 骨架。
- 用户：KubeMeta 开发者及自制 Kubernetes 存储客户端。
- 成功标准：元数据、实际 Peer 与响应身份一致；组范围受约束；节点启动与关闭资源收束；测试装配两个组证明隔离。
- 约束：一个 Store 对同一 Region 至多一个副本；生产固定一个覆盖 Kubernetes 存储范围的组；单 voter；fresh-start。
- 不做：运行时建删组、Store 内 Peer 通信、成员变更、跨组事务、分裂合并、调度、快照和恢复。

## 应然文档

| 文档 | 来源技能 | 说明 |
|------|----------|------|
| [主 Spec](spec/multiple-raft-skeleton.md) | spec-driven-development | r6 已批准；撤销全量故障注入要求，关闭收束条款已由原型收缩废止（见文末处置节） |
| [Config Spec](spec/shared-config.md) | spec-driven-development | r2 已批准；配置规则不变，仅同步生命周期参数 |

## ADR

| ADR | 状态 | 决策内容 | 适用任务 |
|-----|------|----------|----------|
| [ADR-031](docs/adr/ADR-031-store-meta-and-region-ownership.md) | 已接受 | 本会话用户已明确的元数据、部署及副本约束 | TASK-001—005 |
| [ADR-032](docs/adr/ADR-032-bootstrap-routing-and-shutdown.md) | 已接受 | 2026-09-22 用户批准 r4，包含范围、错误及关闭设计 | TASK-001—005 |
| [ADR-033](docs/adr/ADR-033-construction-and-resource-registration.md) | 已接受 | 用户裁定构造与被管理资源添加分离；不代批 ADR-032 其余提议 | TASK-001—005 |
| [ADR-034](docs/adr/ADR-034-single-config-in-global-context.md) | 已接受 | 用户裁定单次解析 Config、GlobalCtx 注入及无配置缓存；不代批其他提议 | TASK-002、004、005 |

## 实现计划

| 文档 | 来源技能 | 说明 |
|------|----------|------|
| [Plan](tasks/plan.md) | planning-and-task-breakdown | 串行实施与门禁 |
| [Task](tasks/todo.md) | planning-and-task-breakdown | 稳定任务及验收编号 |

## Task Contracts（委派执行边界）

| Task | Contract | 状态 | Deviation / Evidence |
|------|----------|------|----------------------|
| TASK-001 | [TASK-001](task-contract/TASK-001.md) | COMPLETED | 两项 AC、聚焦测试与独立 reviewer 通过；同实例证据已补强，额外只读偏离已记录 |
| TASK-002 | [TASK-002](task-contract/TASK-002.md) | COMPLETED | 四项 AC、真实 smoke/聚焦测试与独立 reviewer 通过；临时用例已清理，P3 文档枚举归 TASK-005 |
| TASK-003 | [TASK-003](task-contract/TASK-003.md) | COMPLETED | 原生命周期验收保留为历史；其中专用注入机制及其当前验收要求已由 TASK-006 移除 |
| TASK-004 | [TASK-004](task-contract/TASK-004.md) | COMPLETED | 用户验收通过；69 项测试、Clippy/格式检查、真实 grpcurl smoke 与 exit=0；额外全包验证偏离已记录，追加复审依用户要求停止 |
| TASK-005 | [TASK-005](task-contract/TASK-005.md) | COMPLETED | 五篇文档回沉淀、P3 错误映射已关闭；链接/索引及 13 项 AC 验收完成；额外只读 lib.rs 偏离已记录 |
| TASK-006 | [TASK-006](task-contract/TASK-006.md) | COMPLETED | 注入机制及三个测试移除；66 项测试、格式/Clippy、链接检查通过；RemovalReviewer 聚焦终审 correct |

## 实然文档

- 四篇活文档：architecture/overview.md、module-boundaries.md、request-flow.md、api-subset.md 已描述唯一元数据/配置、分步装配、范围门禁与原型边界；实际证据见 [验证记录](verify/VERIFY.md)。
- TASK-001—006 完成；生产仅一个 Region、单 voter、fresh-start。代码随 `113e92f`/`16de5b1`/`d2f8f85` 提交，本轮封版后推送。

## 应然 vs 实然差异

实现与封版时点一致；下表保留从设计到执行的差异及批准依据。资源级收束行是历史记录，其 ADR-035 已删除、当前实现无关闭收束。

| 差异类型 | 原始基线 | 当前设计 | 原因/批准依据 | 后续 |
|---|---|---|---|---|
| 规范变更 | r2 的单组 new/批量 Region 构造与整份 map 注入 | r3 空构造、逐项 add_region、create_peer/add_peer、独立启动编排 | 用户新增原则，ADR-033 已接受 | 具体接口仍随 ADR-032/Spec 审阅；r2 审查不覆盖本版 |
| 规范变更 | r3 GlobalCtx 仅含 StoreMeta，透传 RouterConfig/容量 | r4 共享完整 Config、删除缓存与中转参数，私有方法取值 | 用户 Config 裁定，ADR-034 已接受 | 专项 Spec/契约本次交 reviewer；其余批准门禁保留 |
| 计划偏离 | TASK-001 明确内部只读范围 | 返工报告额外读取 mvcc/backend 实现核对测试 key | 无代码越权/依赖变更；Main 已记录，后续不允许自行扩读 | 代码与同实例行为验收通过 |
| 规范变更 | 原 r4 D4 全任务退出保证，见基线快照 | r5 资源级收束，SM释放通知而非worker join，new失败tick只取消 | 固定源码与独立reviewer确认限制；用户选择“采用资源级收束”，ADR-035 | TASK-003 按五文件/新通知接口实施；不改依赖 |
| 规范变更 | r6 保留的 S13—S15 关闭收束与失败收尾 | 原型收缩：删除全部关闭接口与显式收尾，失败直接返回错误、资源随句柄释放 | 用户裁定原型阶段不做系统关闭检测；ADR-035 同时删除 | 恢复关闭检测时重新设计，不以历史契约直接复活 |
| 计划偏离 | TASK-004 实现者应跳过全包验证 | 实现者额外执行全 server 包测试，通过 | 未改变代码范围；Main 最终统一验证亦通过 | 已停止重复执行；归档实际结果 |
| 计划偏离 | TASK-005 列明内部只读范围 | 写者额外读取 lib.rs 核对出口 | 无写入或依赖扩大；已在 Contract/VERIFY 记录 | 文档验收完成，无代码残留 |
| 规范变更 | r5 要求全分支人工故障覆盖 | r6 删除本轮专用注入、冗余包装及三个依赖测试；真实错误收尾不变 | 用户认定引入全量故障注入为决策失误，直接授权移除 | TASK-006 已完成；历史注入记录不再作为当前覆盖承诺 |

## 验证结果

| 检查项 | 状态 | 证据 |
|--------|------|------|
| 本轮文档链接、Stage 索引与 Contract 镜像 | 本次检查通过；历史 8 处断链保留 | [验证记录](verify/VERIFY.md)：六份契约与 15 项 AC 完整对应 |
| 实现验收 | TASK-001—006 完成 | 最终 53 项测试、Clippy/格式检查通过（66 为注入移除后中间值，69 为移除前）；真实 grpcurl smoke 为移除前历史记录 |
| reviewer 设计与契约复核 | 前序审阅已完成，用户要求结束追加复审 | 原审阅与验收证据保留在验证记录 |

## 学习摘要

- 下次这样做：删除/收缩类指令先落成逐文件清单并让用户确认范围，再执行；只读审查者保留工作树基线快照供回溯。
- 下次别这样做：不引入超出用户裁定的验证设施（本轮全量故障注入与资源级关闭设计均属擅自扩权，最终全部移除）。

## 关联

- 上一轮：[Stage 005](../005-single-node-raft-flow/STAGE.md)。保留其历史裁定，不回写封版文档。
- 下一轮计划：未确定。

## 原型收缩与文档处置（2026-09-22）

- 用户裁定：项目当前为原型开发，不做系统关闭检测、故障注入、分布式正确性检测等，待对外接口稳定后再实现。
- 据此移除 TestGate、全部关闭接口与失败路径显式收尾，随提交 `113e92f`（feat: 落地多 Region 装配骨架并收缩为原型验证范围）落库；随代码删除的关闭/在途收束/重开断言等测试不再保留，覆盖缺口用户已接受。
- 活文档已同步为原型现状：architecture 四篇撤除资源级收束与 closed 描述，conventions/testing.md 示例换为 `test_region_bounds`；S13—S15 描述的关闭收束在当前实现中已不存在。
- ADR-035（资源级收束）系未经用户裁定的设计，文件已删除；本文、主 Spec、Config Spec 与 ADR-032 均不再引用它。
- task-contract/、verify/ 与 tasks/plan.md、tasks/todo.md 保留当时执行记录，其中对 ADR-035 的引用与指向该文件的链接失效属预期，不做改写。
- 2026-09-22 用户确认封版：Stage 与索引同步 done；测试覆盖缺口（配置超时/容量隔离、关闭收束、DB 重开断言）登记技术债台账，待对外接口稳定后随验证设施恢复。
