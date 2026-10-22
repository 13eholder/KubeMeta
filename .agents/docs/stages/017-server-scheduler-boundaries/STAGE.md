# Stage 017：Server/Scheduler 边界、通信与恢复闭环

**类型**：refactor
**日期**：2026-10-22 — 2026-10-23
**状态**：done
**决策者**：项目用户

## MISSION（本轮目标）

- 目标：完成command统一领域与codec、Client完整通信封装、Node/Peer中立channel、统一启动停止和持久身份/原地址恢复，形成真实运行与独立审查闭环。
- 用户：维护command、Node/Peer、Scheduler通信、启动/恢复/停止的工程师与任务执行者。
- 成功标准：Spec A01～A10、原12任务36项AC及新增013修复的3项AC全部验收，三包各自新的reviewer通过，文档/索引一致；用户确认后封版。
- 约束：主模型文档、task代码与验证、每包新的reviewer；按修订号/AC/实际接口核验，不重复hash检查。代码不新增注释/依赖，无shim/alias；不做注入、模拟、mock、冒烟测试，不追改历史Stage。
- 不做：在线扩缩容、分裂/operator、地址/旧格式迁移、节点重入/滚动升级、Watch/Lease扩展、Scheduler HA、未经用户确认的封版。
- 性质：主体为内部refactor；同时修复最高不变量已要求的领域拒绝与同Store恢复缺陷，非新增任意功能，协议新增与身份文件变更由ADR-062/064明确承担。

## 应然文档（我们计划怎么做）

| 文档 | 来源技能 | 说明 |
|---|---|---|
| [Spec](spec/server-scheduler-boundaries.md) | spec-driven-development/api-and-interface-design | R2：S1～S7、I1～I8、A01～A10，含用户批准库边界 |
| [问题与依据](../../design/server-scheduler-boundary-review-plan.md) | 源码审查/第一性原理 | 调查基线，正式行为由本轮ADR/Spec维护 |
| [TinyKV证据](../../domain/tinykv-control-plane.md) | source-driven-development | 固定外部提交与适用边界 |

## ADR（实现前决策）

| ADR | 状态 | 决定 | 适用任务 |
|---|---|---|---|
| [ADR-062](docs/adr/ADR-062-command-codec-and-domain-ownership.md) | 已接受，R1 | command真实类型与codec、领域拒绝 | 001～004/012 |
| [ADR-063](docs/adr/ADR-063-client-channels-and-lifecycle.md) | 已接受，R1 | Client完整通信、watch/revision、监督停止 | 001/004～008/011～012 |
| [ADR-064](docs/adr/ADR-064-store-identity-and-address-recovery.md) | 已接受，R1 | 身份格式、原地址bind与恢复 | 001/009～012 |
| [ADR-065](docs/adr/ADR-065-openraft-constructor-failure-boundary.md) | 已接受，R1；用户明确裁定 | 保留固定OpenRaft，构造失败库内tick仅取消，项目自有资源仍须真实结束 | 006～008/010～012；Spec R2 |

## 实现计划

| 文档 | 来源技能 | 说明 |
|---|---|---|
| [Plan](tasks/plan.md) | planning-and-task-breakdown | R4：主模型文档、三组task代码，每包完成后新的reviewer，通过才进入下一包 |
| [Todo](tasks/todo.md) | planning-and-task-breakdown | 原36项AC与013修复3项共39项全部验收，13契约COMPLETED |

## Task Contracts（委派执行边界）

| Task | Contract | 状态 | Deviation / Evidence |
|---|---|---|---|
| TASK-001 | [Contract](task-contract/TASK-001.md) | COMPLETED | 六份正本目标同步，7文档/32链接检查PASS，见[实施门禁](verify/implementation-gates.md) |
| TASK-002 | [Contract](task-contract/TASK-002.md) | COMPLETED | 领域拒绝Rust/Go与真实gRPC通过，见Contract证据；补齐既有跨资源集成断言 |
| TASK-003 | [Contract](task-contract/TASK-003.md) | COMPLETED | command真实类型/codec与消费者迁移，10 codec测试、两项真实Kv/follower验证通过 |
| TASK-004 | [Contract](task-contract/TASK-004.md) | COMPLETED | 13 codec测试、真实Scheduler与Peer心跳路径通过，完整领域模型/期限迁移 |
| TASK-005 | [Contract](task-contract/TASK-005.md) | COMPLETED | 批次状态与真实并发写通过，G1新ReviewG1最终AGREE |
| TASK-006 | [Contract](task-contract/TASK-006.md) | COMPLETED | revision6项/真实stop结清1项通过，Node/Peer中立端口，WP-A已整链验收 |
| TASK-007 | [Contract](task-contract/TASK-007.md) | COMPLETED | 心跳最终11项、真实N=1/N=3与角色/source路径通过，退避竞争已修 |
| TASK-008 | [Contract](task-contract/TASK-008.md) | COMPLETED | 启动取消、begin_stop后stop、reply/TaskSet/peer关闭通过，按ADR065诚实限定库边界 |
| TASK-009 | [Contract](task-contract/TASK-009.md) | COMPLETED | I8格式及真实文件保存/重开4项通过，主模型核对sync/rename/目录来源；未验证掉电 |
| TASK-010 | [Contract](task-contract/TASK-010.md) | COMPLETED | N1公开固定/port0恢复2项、N3持旧连接及6冲突/状态路径通过；F用下层+调用链合证 |
| TASK-011 | [Contract](task-contract/TASK-011.md) | COMPLETED | 生产无scheduler服务crate、标准IPv4地址/反向工具清理，真实动态/恢复/冲突通过，Proxy已删 |
| TASK-012 | [Contract](task-contract/TASK-012.md) | COMPLETED | 综合验证/CLI恢复/活文档通过，第三名新ReviewG3整链AGREE，无阻断 |
| TASK-013 | [Contract](task-contract/TASK-013.md) | COMPLETED | 保持旧KvClient的N3恢复与真实错误/活监听占用通过，连接显式结束+原socket复用，交回G3 |

13份有效契约全部COMPLETED，39项AC已验收。G1/G2/G3分别由全新的ReviewG1、ReviewG2、ReviewG3明确AGREE，无开放阻断。用户已于2026-10-23明确授权封版，本轮封版完成。

## 实然文档（本轮实际产物）

领域错误与KV/控制面codec已归command，Node/Peer只消费中立channel，Client拥有全部控制面/心跳/TSO通信，Server统一监督实际资源结束；身份公开恢复与生产依赖切换已验证。真实二进制同目录重启、旧client读写和单调revision已通过，过程与各AC见[综合验收](verify/final-implementation.md)；逐任务/审查演进见[实施门禁](verify/implementation-gates.md)。

## 应然 vs 实然差异

| 差异类型 | 原始基线 | 当前决定/实际结果 | 原因 | 批准依据 | 后续事项 |
|---|---|---|---|---|---|
| 设计细化 | 问题报告D-04的Client就绪 | Spec S3/ADR-063明确Server在listen前核对带身份readiness与最新快照 | 防止异步输出旧门禁 | 任务1新reviewer R1 AGREE | 实施按Spec，不新增换届关监听 |
| 计划细化 | 报告TASK-001包含创建本轮文档 | 本次用户先要求文档，未来TASK-001仅做正本同步与实施门禁 | 避免递归创建Stage/Contract | 当前用户指令及任务1AGREE | 无设计阻断 |
| 计划修正 | Plan/Todo R1要求006先验收后才启动007/008 | R2引入WP-A原子包，004/005验收后共同授权，008整链后分别验收 | 冻结Client::run接口导致原门禁验收循环 | [任务2第二轮R2 AGREE](verify/review-task-contracts.md) | Spec/ADR/36AC不变，无开放阻断 |
| 执行分工 | R2分项安排，可选并行，012混合文档/代码职责 | R3三组task串行执行代码；主模型独占文档；实现完成后一名reviewer统一审查 | 用户要求合并task并明确执行者 | 当前用户指令；技术Spec/ADR与36AC保持 | 按原逐任务门禁续发，WP-A仍为唯一共同授权例外 |
| 审查安排 | R3全部代码完成后单一reviewer | R4每包完成验证后各新建一名reviewer，前包通过才开后包，G3兼整链最终审查 | 用户要求每个工作包新的reviewer | 当前用户指令 | 三包独立记录身份、发现、修复及复审；不预填通过 |
| 核验简化与实施授权 | R4规划阶段逐轮hash核验、未实施 | 按用户指令停止重复hash/额外写者核查，以修订号/AC/接口验收并开始执行 | 工作区仅主模型和委派agent，用户授权直到完成 | 当前用户指令 | 保留技术合同、写集及三包新reviewer门禁，实际行为证据不省略 |
| 写集补齐 | 002要求真实RPC验证但漏列既有集成用例 | 仅授权test_server_shape_rejections跨资源错误断言迁移 | 执行者编辑前发现消费者遗漏并停止报告 | 主模型依据既定A02/002-AC批准 | 不扩大生产或无关测试范围，纳入G1审查 |

新增修复：010真实N3恢复在正常关闭且旧KvClient存活时出现原端口AddrInUse（artifact://381），由原生命周期owner以013修复连接收束与socket复用，保留008终态证据；013及010/012现均已验收，最终ReviewG3整链审查通过。

用户裁定补充：OpenRaft构造失败未返回句柄时无tick join能力，选择保留固定依赖并明确边界；[ADR-065](docs/adr/ADR-065-openraft-constructor-failure-boundary.md)已接受，Spec S5升R2，活动契约同步引用，项目自有资源义务不变。

## 验证结果

| 检查项 | 状态 | 证据 |
|---|---|---|
| 任务1 Stage/ADR/Spec新reviewer一致 | 通过 | [StageDesignGateReview：R1 AGREE](verify/review-adr-spec.md)，无阻断 |
| 任务2全部Contract另一新reviewer一致 | 通过 | [StageContractGateReview：全部12份R2 AGREE](verify/review-task-contracts.md)，四项首轮异议闭环 |
| 实施前文档门禁历史 | 通过 | 原两轮审查记录保留其输入版本；当前实施不重复hash检查 |
| 生产实现/测试/恢复及最终整链审查 | 通过 | 最终允许行为回归、N1/N3及独立CLI完整恢复通过；ReviewG3最终AGREE，无阻断 |
| 本轮实施文档链接/索引/AC/状态 | 通过 | [文档检查](verify/document-check.md)，无hash；39项AC与13契约终态一致 |

## 封版记录与稳定结论

2026-10-23用户授权封版并分批提交代码与文档，同时明确要求不做任何校验。本次只更新封版状态、归档说明与提交边界，未运行构建、测试、格式、链接、索引、hash或其他校验。上述验证结果保留为实施阶段已取得的证据，不冒充本次新增检查。

| 结论 | 回沉淀 | 正本/处置 |
|---|---|---|
| 领域类型/codec、Client通信与Node/Peer中立端口的职责和依赖 | 是 | architecture/module-boundaries.md、overview.md |
| 请求、身份恢复、原地址与实际连接/任务收尾顺序 | 是 | architecture/request-flow.md |
| 表示性拒绝协议与错误确定性 | 是 | architecture/api-subset.md、conventions/error-handling.md |
| revision来源及中立端口机制 | 是 | architecture/invariants.md |
| 固定OpenRaft/Tokio/tonic的资源结束能力与限制 | 是 | domain/openraft.md、tokio-task-lifecycle.md、tonic-server-lifecycle.md |
| 将来多Region部署的心跳失败计数隔离策略 | 否 | 已登记技术债台账；当前单Region受信前提不变 |

分批提交使用JJ，依次为协议/Go、Rust实现/测试、文档/封版；本次不推送远端。五份实施与审查证据显式纳入文档提交，不受默认忽略规则遗漏。

## 学习摘要

- 下次这样做：先冻结职责、接口和所有权，依赖闭环合成同owner工作包；用保留旧客户端的真实原地址重启证明连接与存储生命周期。
- 下次别这样做：不能把drop/abort、发取消信号或端口重试当成资源已结束，也不能把设计一致或零匹配测试当成实现通过。

## 关联

- 上一轮：[016](../016-raft-node-lifecycle/STAGE.md)，只读参考，不修改历史。
- 后续：本轮已封版，新增实现须按修订/新Stage流程另行授权；当前无未完成实施任务。
