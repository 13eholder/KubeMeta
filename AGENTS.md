# AGENTS.md

## 项目定位

- 唯一上层应用：Kubernetes v1.35.5；协议与行为对标 etcd v3.6.5，实现范围 = K8s 实际使用的 API 子集 → [api-subset](.agents/docs/architecture/api-subset.md)
- 当前目标: 具有Multiple-Raft骨架的单点Raft存储
- K8S兼容性: K8S使用自制的Etcd兼容的客户端,内部使用本项目的Multiple-Raft语义

## 硬规则（违反即返工；细节与示例见链接）

- **系统不变量具有最高优先级**：先读[系统不变量与错误边界](.agents/docs/architecture/invariants.md)；其裁定高于其他架构文档、历史 Stage 记录及现有代码/测试的冲突表述。不变量破坏须 fail-fast；外部请求失败和真实运行失败按文档区分。发现冲突先报告并修正，不以当前实现反向修改不变量。
- **错误处理区分性质与边界**：内部不变量破坏在发生处 fail-fast；外部请求返回类型化错误；真实运行失败传播实际可得来源与诊断（直接 DB 打开保留原始 source，OpenRaft storage trait 只保留其转换后的诊断快照），启动失败时库层立即返回、进程入口立即终止，不在每层 panic。库导出错误优先按底层类型最小透明包装，不为同源 I/O 按阶段派生公开分支 → [error-handling](.agents/docs/conventions/error-handling.md)
- 文档、提交信息一律中文；提交信息带类型前缀（`feat:`/`fix:`/`refactor:`/`docs:`/`test:` 等）→ [commits](.agents/docs/conventions/commits.md)
- 开发文档统一存放 `.agents/docs/`；Stage 的结构、门禁与封版流程遵循 `stage` 技能
- 测试命名 `test_<场景>_<行为>`；场景已隐含断言时省略行为段；只测可观测行为，trivial 场景不测 → [testing](.agents/docs/conventions/testing.md)
- **当前阶段不做注入测试**：不安排、不执行注入测试。
- **当前阶段不做冒烟测试**：不安排、不执行冒烟测试。
- **禁止生产代码测试埋点**：不得在生产逻辑中加入 `#[cfg(test)]` 测试分支、埋点或注入钩子；常规 `#[cfg(test)] mod tests` 测试模块不属于生产逻辑埋点。
- 顶层业务模块明确对外出口；内部子模块由所属模块管理，跨顶层模块不得依赖内部实现；装配层使用显式依赖白名单 → [module-boundaries](.agents/docs/architecture/module-boundaries.md)
- 注释只解释是什么/怎么做/前提条件，不引用 ADR/spec → [comments](.agents/docs/conventions/comments.md)
- 调研第三方库源码或文章后，将影响系统设计、正确性或排障的可复用结论沉淀到 `.agents/docs/domain/`，记录版本、条件与可追溯证据；

## 知识库地图

| 我要…                                  | 去哪看                                                                                 |
| -------------------------------------- | -------------------------------------------------------------------------------------- |
| 判断不变量与错误边界                 | [architecture/invariants.md](.agents/docs/architecture/invariants.md)                  |
| 选择错误处理模式与导出错误类型         | [conventions/error-handling.md](.agents/docs/conventions/error-handling.md)            |
| 了解分层与依赖方向                     | [architecture/overview.md](.agents/docs/architecture/overview.md)                      |
| 改模块边界、加模块                     | [architecture/module-boundaries.md](.agents/docs/architecture/module-boundaries.md)    |
| 确认某 RPC/字段是否支持                | [architecture/api-subset.md](.agents/docs/architecture/api-subset.md)                  |
| 追踪一次请求的完整路径                 | [architecture/request-flow.md](.agents/docs/architecture/request-flow.md)              |
| 修改 Raft 调用、取消、读屏障或存储适配 | [domain/openraft.md](.agents/docs/domain/openraft.md) 中对应主题；按需读取，不全量加载 |
| 写测试 / 写注释 / 提交代码             | [conventions/](.agents/docs/conventions/) 下对应文档                                   |
| 委派 sub agent                         | [conventions/delegation.md](.agents/docs/conventions/delegation.md)                    |
| 查某轮变更的决策与差异                 | [stages/INDEX.md](.agents/docs/stages/INDEX.md) → 对应 STAGE.md                        |
| 查技术债 / 待定决策                    | [stages/tech-debt-tracker.md](.agents/docs/stages/tech-debt-tracker.md)                |

## 分工

- 主模型负责编排调度，全局统筹、验收、审阅、维护概念一致性
- 对抗性审查交给advisor/reviewer sub agent
- 所有 agent（含主模型）串行修改代码；同一时间只允许一个代码写者，文件互不重叠也不得并发修改
- 主模型在分派时决定 sub agent 的读取范围，按任务需要显式授予跨模块内部只读可见性；读取授权不等于修改权限或跨模块依赖许可
- 所有委派必须指定阅读顺序、背景、相关裁定与权限；满足 `task-contract` 技能适用条件的委派另须完整 READY Contract，Spec 精确到文件/结构 → [delegation](.agents/docs/conventions/delegation.md)

## 领域知识与渐进式披露

- `.agents/docs/domain/` 保存经核实的外部知识：第三方库行为、协议或文章中对本系统有用的信息。
- 领域知识围绕问题组织，每条重要结论写明适用版本/feature/配置、成立条件与不保证事项、来源路径和符号、核实日期与方法。文章注明作者/标题/日期/链接，并区分源码事实、实验观察、文章观点和推断。
- 依赖版本、特性、配置、使用方式改变或出现来源冲突时重新矫正领域知识
- 外部知识不能批准架构变更；发现它与项目契约冲突时报告事实、影响与待裁决项，不自行改写既定设计。只沉淀会影响工程决策的知识，不收集通用 API 清单或逐行源码笔记。

## 文档防腐

- Stage 封版时：差异表标"是"的稳定结论回沉淀到 `architecture/` 或 `conventions/`；标"否"的登记 `stages/tech-debt-tracker.md`
- 知识库活文档（architecture/、conventions/、domain/）保持自包含：正文写全完成该文档目标所需的规则、前提与边界；允许来源、依据和扩展阅读等辅助链接，不得用跳转替代关键规则正文
- 提交前校验 Markdown 相对链接目标与 Stage 目录/索引；当前仓库未包含原 `scripts/check-docs.sh`，须执行等价检查并记录结果，不得引用历史通过记录冒充本次验证；链接/索引检查不能证明锚点、技能名称、代码符号或语义一致性

## 沟通风格
- 用户是初级分布式存储工程师,理解 Multiple-Raft、Raft、StateMachine、LogStore等概念和设计，讨论时只讲怎么做，为什么？少讲为什么不
- 语言严谨干练，不要重复赘述