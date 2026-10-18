# Stage 014：多节点 Raft 网络、快照与启动成形

**类型**：feat
**日期**：2026-10-18 — 2026-10-19
**状态**：done
**决策者**：项目用户

**前序授权**：用户于 2026-10-18 要求先建立 Stage/ADR/Spec，经 reviewer 审查后创建并审查全部 Task Contract，再交用户审阅；该文档准备工作已完成。

**当前授权与执行安排**：实现、验收与R1/R2/R3合并审查已完成，代码已独立提交；用户于2026-10-19批准封版并提交文档。本次仅同步封版状态、归档现有文档，不重跑实现验收，不改代码或推送远端。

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
| [ADR-054](./docs/adr/ADR-054-multi-node-raft-network-snapshot.md) | 已接受（用户批准实施；D09/D10分别裁定配置输入与单条负载前提） | 拓扑成形、传输、快照、心跳/NotLeader、边界；显式配置借用与单条完整编码不超限 | TASK-001～014；D09影响006/010，D10影响006 |

既有运行语义保持；配置传递接口按用户批准的 D09 补全，相关输入和契约已同步。

## 实现计划

| 文档 | 来源技能 | 说明 |
|---|---|---|
| [Plan](./tasks/plan.md) | planning-and-task-breakdown | 波次、依赖、共享文件 ownership、检查点与文档所有权 |
| [Task](./tasks/todo.md) | planning-and-task-breakdown | TASK-001～014 及稳定任务验收编号 |

Task Contract 已创建并前向索引（TASK-001～014），全部为COMPLETED；AC01～AC20及R1/R2/R3合并审查已完成，用户已授权封版。

## Task Contracts（委派执行边界）

| Task | Contract | 状态 | Deviation / Evidence |
|---|---|---|---|
| TASK-001 | [TASK-001](./task-contract/TASK-001.md) | COMPLETED | 三份前置规范迁移；静态验收及 R1 合并审查通过 |
| TASK-002 | [TASK-002](./task-contract/TASK-002.md) | COMPLETED | Scheduler 174项测试与 R1 合并审查通过 |
| TASK-003 | [TASK-003](./task-contract/TASK-003.md) | COMPLETED | N peer查询/心跳/恢复测试与 R1 合并审查通过；写集偏离已记录 |
| TASK-004 | [TASK-004](./task-contract/TASK-004.md) | COMPLETED | Server 132项测试与 R1 合并审查通过；旧文字用例删除已记 |
| TASK-005 | [TASK-005](./task-contract/TASK-005.md) | COMPLETED | 更换执行者后拓扑/本地成员归属验收与 R1 合并审查通过 |
| TASK-006 | [TASK-006](./task-contract/TASK-006.md) | COMPLETED | 全部出站/配置证据闭合；365项测试与R3分批验收通过，timeout边界准确记录 |
| TASK-007 | [TASK-007](./task-contract/TASK-007.md) | COMPLETED | 165项测试与R2合并审查通过；含真实三节点/半握手正常、失败和取消收束 |
| TASK-008 | [TASK-008](./task-contract/TASK-008.md) | COMPLETED | 真实完整成员成形/应用发布/共享期限通过；R2无未关闭发现 |
| TASK-009 | [TASK-009](./task-contract/TASK-009.md) | COMPLETED | MVCC逻辑快照恢复行为测试与 R1 合并审查通过；默认泛型局部实现已记 |
| TASK-010 | [TASK-010](./task-contract/TASK-010.md) | COMPLETED | 核心181项及联调365项通过，R3当前范围无未关闭发现 |
| TASK-011 | [TASK-011](./task-contract/TASK-011.md) | COMPLETED | 真实默认分块/purge后learner/错误原子性/资源清理通过 |
| TASK-012 | [TASK-012](./task-contract/TASK-012.md) | COMPLETED | leader-only、F、真实角色/gate/TCP联合证据通过；365项实际回归 |
| TASK-013 | [TASK-013](./task-contract/TASK-013.md) | COMPLETED | Rust/普通Go/race与真实N3 SDK -race live通过，读写重路由/Version1闭合 |
| TASK-014 | [TASK-014](./task-contract/TASK-014.md) | COMPLETED | N1/N3、真实SDK、退出/冲突清理、全仓366项、Go/race/nightly fmt与文档检查通过；R3最终correct，无未关闭发现 |

## 实然文档（我们实际做成了什么样）

| 文档 | 来源技能 | 说明 |
|---|---|---|
| [实现验证记录](./verify/implementation.md) | 验证 | 实际命令、N1/N3与SDK运行、AC01～AC20映射、失败及修复、资源清理与验证边界 |

## 应然 vs 实然差异

| 差异类型 | 原始基线 | 实际结果 | 原因 | 批准依据／当前有效来源 | 后续事项 |
|---|---|---|---|---|---|
| 计划偏离 | TASK-004 C4 原测试写集 | 补纳入 `server/tests/server.rs::test_network_rejections` 的失效端口0用例删除 | 新端口推导规则使旧文案绑定测试失效；消费者迁移必须覆盖集成入口 | 主 agent 补齐最小写权限；AC、协议和架构不变 | R1 统一验证与审查；执行者后续越界须先报告 |
| 计划偏离 | TASK-003 C2 原仅列 service.rs | 补纳入 metadata.rs::region_heartbeat 的 peers 集合比较 | 实际校验职责位于 Metadata；AC-04 已要求集合比较 | 主 agent 补齐最小写集；协议、持久化合同不变 | R1 统一验证与审查 |
| 规范变更 | create_raft 无 RaftConfig 输入；raft 依赖白名单无 config | 显式增加只读 RaftConfig 参数与窄依赖边；全部调用方迁移 | 原签名无法让 TOML 配置实际生效 | 用户明确选择“直接传入 RaftConfig”；ADR D09、interfaces 修订2、TASK-006/010 已重新核验 | R2/R3 验收非默认参数真实生效 |
| 计划偏离 | TASK-005 fixture 与错误上下文清单 | 补纳入 scheduler/test_support.rs 的 GetAllStores 转发，以及 ControlPlaneOperation 的查询操作变体 | 新拓扑请求需要通过既有真实Scheduler代理并保留准确失败操作 | 主 agent 补齐最小写集/接口清单；错误分类、协议不变 | R1 验收与审查 |
| 计划偏离 | MVCC snapshot view 的生产默认类型 | 内部保留与既有 MvccView 一致的默认泛型以复用三个Backend测试 | 不改变生产默认类型、opaque或records合同 | 主 agent验收接受，R1 reviewer无异议 | 已随 R1 测试与审查完成 |
| 规范变更 | 不可拆分单条超限的处置未定义 | 用户保证单条完整编码请求含信封不超16MiB；不新增超前提分支/测试，多条拆分保留 | 用户明确提供受信负载前提 | ADR D10、invariants、Spec AC08、interfaces S5.2、TASK-006已同步并重新核验 | 本批验收多entry实际请求拆分 |
| 计划偏离 | TASK-006配置真实生效在R2一次验收 | snapshot chunk/timeout的真实路径需TASK-010实现begin_receiving_snapshot后验证 | R2仅File载体且接收快照未实现，不能假造行为通过 | 目标不变；由主agent协调006/010证据窗口 | TASK-010后补齐006相关证据，最终验收保留全部AC |
| 计划偏离 | RaftDataFormation执行R2 | 原执行者停写；中间接管者认证失败，RaftBehaviorClosure接管当前源码和全部未完成项 | 实际交接与执行中断 | 主agent保留全部任务/写集/验收，无功能缩减 | R2同一reviewer最终统一审查 |
| 计划偏离 | TASK-007原消费者清单 | 最小补service/kv、node/bootstrap生命周期迁移；新增私有可取消连接IO | 公共构造与启动语义变化须迁移所有调用；真实半握手可使graceful无界等待 | 主agent补齐授权；根接口、协议与错误source不变 | 已随165项测试和R2审查验收 |
| 计划偏离 | TASK-008本地预算错误未具名 | 增加Deadline{peer_id}，join完整成员LogId应用并发布后就绪 | 旧检查last_applied存在不足，预算不应伪造原生source | interfaces/Contract同步既有deadline/readiness目标 | 已随R2完成 |
| 计划偏离 | SnapshotFile私有file字段直接持有File | 为安全移交到blocking codec改为内部Option句柄，path/Drop guard跨await保留 | Drop类型不能直接移出字段；错误/取消必须清理temp | 仅私有表示/所有权调整，接口与payload格式不变，Spec/Contract已同步 | 核心181项、最终366项回归及R3合并终审通过 |
| 计划偏离 | 新策略测试钉snapshot>=1500和applied=1505 | 删除异步时序/index魔数，断言真实构建/purge与回执完整LogId对应的发布 | 库允许committed触发时applied稍落后，初始控制日志也占index | 生产策略不变，验收保留原真实行为 | 181项回归已通过 |
| 计划偏离 | TASK-013单分支Rust+Go实现 | 部分交付后明确停旧writer，拆成互斥Rust行为验证与Go实现 | Go及真实SDK目标尚未完成，不能接受半交 | 同一Contract按角色划清写集，tag/API不变 | Rust/Go/race/live证据均已闭合 |
| 计划偏离 | 014在013完整验收后启动 | 013实时证据与014实际集群联合执行，主agent inline完成单一CLI片及文档 | live SDK需要真实N3部署；当前普通接口/套件已提供 | 目标不变、013在实际live通过后才完成 | 证据全部闭合，R3最终统一审查通过 |
| 计划偏离 | CLI默认端口环境 | 2381已有监听，新增正常base-port选项使用独立区间，不终止占用者 | 实际端口预检 | 原默认端口/N3语义保留，C1端口实现自由 | N1/N3成功，默认冲突真实退出并清理 |
| 计划偏离 | TASK-012测试写集原未列scheduler/test_support.rs | 补真实RegionHeartbeat观察与Tso/GetRegion转发 | 生产路径多节点验证需复用真实Scheduler代理 | 主agent补齐最小fixture权限；禁止新增drop/delay模式，执行者后续越界须先报告 | R3统一验证与审查 |
| 计划偏离 | 测试专用new_cluster逐字段传8个参数 | 复用已有NetworkConfig归并为5个参数，迁移所有测试消费者，公开Config::new不变 | 严格clippy门禁要求；避免镜像参数或allow | 主agent最小内部测试构造调整，interfaces已同步，生产配置不变 | 全仓构建/clippy/366项通过 |
| 计划偏离 | Scheduler取消测试按固定yield次数观察提交 | 改为真实5秒期限内每1ms检查发布/任务完成，保留恢复与唯一性断言 | 全量运行真实暴露三个等待提前耗尽失败 | 主agent修复本轮验收等待协议，不改生产逻辑 | 最终Scheduler174项与全仓通过 |
| 计划偏离 | fmt原未预期六个纯格式文件 | 纳入六个仅排版/import变化，使用已有nightly读取项目配置 | 完整fmt门禁所需，避免忽略项目nightly选项 | 用户明确选择“保留必要的全量格式化” | nightly全量格式检查通过 |
| 计划偏离 | 快照测试send直接借用metrics构造异步请求 | 独立语句复制vote后再await，原真实socket场景与断言不变 | 全量运行挂起，发现watch读锁跨await的可证死锁路径 | main与同一R3Reviewer独立定位，定向关闭P1；实际栈受环境限制未取得 | 单场景0.41s通过，全仓366项通过 |

## 验证结果

| 检查项 | 状态 | 证据 |
|---|---|---|
| ADR/Spec 对抗审查 | 通过（StageSpecReviewer 多轮一致，第三轮确认；用户已批准计划） | [document-review.md](./verify/document-review.md) |
| Task Contract 创建与审查 | 通过（ContractReviewer 复审判定全部 Contract 可以 READY；用户已批准计划） | [contract-review.md](./verify/contract-review.md) |
| AC01～AC20 功能验收 | 通过；统一审查结论另见本轮记录 | 逐项映射、各Contract真实证据、N1/N3与SDK实际运行 |
| 构建、测试、格式、静态检查与 Go 回归 | 通过 | bg_107：build/clippy/workspace366项/nightly fmt；Go普通/race及真实live通过 |
| 链接、索引与注释检查 | 通过 | 实现提交前30文档/139相对链接、14契约全部COMPLETED且镜像一致，未勾选AC与路径/锚点/活文档违规/新增手写注释均0；封版时仅复核文档链接与索引 |
| R1/R2/R3 合并审查 | 通过，无未关闭发现 | R1 correct（0.96）、R2 correct（0.97）、R3最终correct（0.97）；用户于2026-10-19批准封版 |

## 学习摘要

- 下次这样做：按真实消费者合并验收配置、传输和进程生命周期，先保存完整证据，再同步契约终态。
- 下次别这样做：不要跨await持有watch借用，也不要用固定yield次数代替真实提交完成期限。

## 关联

- 上一轮 Stage：[013：Scheduler TSO 与 Server 水位读写接入](../013-tso-integration/STAGE.md)。
- 下一轮计划：本轮完成多节点 Raft 网络、快照与启动成形；Scheduler 驱动补副本、节点重入与恢复能力另行开 Stage。
