# AGENTS.md

## 项目定位

- 唯一上层应用：Kubernetes v1.35.5；协议与行为对标 etcd v3.6.5，实现范围以 Kubernetes 实际使用的 API 子集为准 → [api-subset](.agents/docs/architecture/api-subset.md)
- 当前目标：Multiple-Raft 骨架存储，允许大规模fail-fast,不做注入测试、模拟测试、冒烟测试。项目目前处于beta阶段，不追求兼容性，允许大规模重构
- K8s 经自研 etcd 兼容客户端接入，内部使用本项目的 Multiple-Raft 语义。

## 硬规则（违反即返工）

- **系统不变量具有最高优先级**：[系统不变量与错误边界](.agents/docs/architecture/invariants.md)裁定高于其他架构文档、历史记录及现有代码/测试的冲突表述。发现冲突先报告并修正，不以当前实现反向修改不变量。
- 文档、提交信息一律中文；提交信息带类型前缀（`feat:`/`fix:`/`refactor:`/`docs:`/`test:` 等）→ [commits](.agents/docs/conventions/commits.md)
- **版本管理以 Jujutsu（JJ）为主，采用 Git 后端兼容 Git**：版本管理操作使用 `jj`，远端同步使用 `jj git`；Git 仅用于必要的只读兼容工具，不混用 Git 写操作 → [JJ 使用范式](.agents/docs/domain/jujutsu.md)
- 开发文档统一存放 `.agents/docs/`；Stage 的结构、门禁与封版流程遵循 `stage` 技能。
- 调研第三方库源码或文章后，将影响系统设计、正确性或排障的可复用结论沉淀到 `.agents/docs/domain/`，记录版本、条件与可追溯证据。
- **代码中不得新增注释；迁移代码时必须原样保留已有注释。**
- **只处理当前Stage的文档和任务,修改不追溯过往**

## 知识库地图
当要做这些事情时，必须顺着链接阅读完整文本

| 我要…                                         | 去哪看                                                                                 |
| --------------------------------------------- | -------------------------------------------------------------------------------------- |
| 判断不变量与错误边界                          | [architecture/invariants.md](.agents/docs/architecture/invariants.md)                  |
| 选择错误处理模式与导出错误类型                | [conventions/error-handling.md](.agents/docs/conventions/error-handling.md)            |
| 了解分层与依赖方向                            | [architecture/overview.md](.agents/docs/architecture/overview.md)                      |
| 改模块边界、加模块                            | [architecture/module-boundaries.md](.agents/docs/architecture/module-boundaries.md)    |
| 确认某 RPC/字段是否支持                       | [architecture/api-subset.md](.agents/docs/architecture/api-subset.md)                  |
| 追踪一次请求的完整路径                        | [architecture/request-flow.md](.agents/docs/architecture/request-flow.md)              |
| 核对 K8s 存储层调用模式、负载特征或 etcd 客户端兼容契约 | [domain/etcd-go-client.md](.agents/docs/domain/etcd-go-client.md)                      |
| 修改 Raft 调用、取消、读屏障或存储适配        | [domain/openraft.md](.agents/docs/domain/openraft.md) 中对应主题；按需读取，不全量加载 |
| 写测试 / 确认测试边界                         | [conventions/testing.md](.agents/docs/conventions/testing.md)                          |
| 编写提交信息                                  | [conventions/commits.md](.agents/docs/conventions/commits.md)                          |
| 查看版本状态 / 拆分提交 / 整理历史 / 恢复改动 | [domain/jujutsu.md](.agents/docs/domain/jujutsu.md)                                    |
| 委派 sub agent                                | [conventions/delegation.md](.agents/docs/conventions/delegation.md)                    |
| 查某轮变更的决策与差异                        | [stages/INDEX.md](.agents/docs/stages/INDEX.md) → 对应 STAGE.md                        |
| 查技术债 / 待定决策                           | [stages/tech-debt-tracker.md](.agents/docs/stages/tech-debt-tracker.md)                |

## 分工

- 主模型负责编排调度、全局统筹、验收、审阅与概念一致性。
- 对抗性审查交给 reviewer sub agent。
- 工作区只有主 agent 及其委派的 sub agent；互不依赖的任务允许并行开工，可写文件集互斥即可，不做多写者审查；规划执行时按批次分派与验收 → [delegation](.agents/docs/conventions/delegation.md)
- 主模型在分派时决定 sub agent 的读取范围，按任务需要显式授予跨模块内部只读可见性；读取授权不等于修改权限或跨模块依赖许可。
- 所有委派必须指定阅读顺序、背景、相关裁定与权限；满足 `task-contract` 技能适用条件的委派另须完整 READY Contract，Spec 精确到文件/结构 → [delegation](.agents/docs/conventions/delegation.md)

## 领域知识与渐进式披露

- `.agents/docs/domain/` 保存经核实的外部知识：第三方库行为、协议或文章中对本系统有用的信息。
- 领域知识围绕问题组织，每条重要结论写明适用版本/feature/配置、成立条件与不保证事项、来源路径和符号、核实日期与方法。文章注明作者/标题/日期/链接，并区分源码事实、实验观察、文章观点和推断。
- 依赖版本、特性、配置、使用方式改变或出现来源冲突时重新矫正领域知识。
- 外部知识不能批准架构变更；发现它与项目契约冲突时报告事实、影响与待裁决项，不自行改写既定设计。只沉淀会影响工程决策的知识，不收集通用 API 清单或逐行源码笔记。

## 文档防腐

- Stage 封版时：差异表标"是"的稳定结论回沉淀到 `architecture/` 或 `conventions/`；标"否"的登记 `stages/tech-debt-tracker.md`。
- 知识库活文档（architecture/、conventions/、domain/）保持自包含：正文写全完成该文档目标所需的规则、前提与边界；允许来源、依据和扩展阅读等辅助链接，不得用跳转替代关键规则正文。
- 活文档不引用 stages/ 路径、Stage 编号、ADR 编号；值得保留的事实写进正文。例外：作为反例或产出物格式演示的 Stage/ADR 字样。
- 禁信息黑洞句：文档描述系统是什么、做什么，不写对文档自身的否定式划界（不承诺/不扩大/不代表/不等于/不预先/不另行）；系统行为的否定句不受限。
- 唯一正本：每类事实只在一个活文档维护——流程→request-flow、不变量与前提→invariants、协议合同→api-subset、错误模式→error-handling、依赖白名单→module-boundaries；他处链接不复述，变更只改正本。
- 头部元数据：不写"来源"行；"最后核实"只留纯日期，变更叙述进当轮 Stage 差异表。
- 代码自明不复述：签名、字段枚举、默认值不进文档；文档只写代码看不出的前提、不变量、跨模块合同。
- 提交前须执行等价的链接与索引检查并记录本次结果，不得引用历史通过记录冒充。链接/索引检查不能证明锚点、技能名称、代码符号或语义一致性。

## 沟通风格

- 用户是初级分布式存储工程师，理解 Multiple-Raft、Raft、StateMachine、LogStore 等概念和设计；讨论时讲怎么做、为什么这样做，少讲为什么不做。
- 语言严谨干练，不重复赘述。
