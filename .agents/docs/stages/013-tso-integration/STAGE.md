# Stage 013：Scheduler TSO 与 Server 水位读写接入

**类型**：feat
**日期**：2026-10-17 — 2026-10-17
**状态**：done
**决策者**：项目用户

**本次授权**：用户于 2026-10-17 批准执行计划与精确接口并授权实施：文档变更与 Contract 状态由编排者执行且不入提交，代码分批提交，执行完毕自动封版。对抗审查仅限代码与测试。

## MISSION（本轮目标）

- 目标：将全局 revision 发号、预分配写、水位日志和 Range 读屏障完整接入生产路径，消除本地 revision 与 TSO 并存的语义分叉。
- 用户：Kubernetes 存储适配开发者、原型部署操作者与后续实施 agent。
- 成功标准：Spec R01～R09 对应的 AC01～AC15 全部有本次真实验收证据；Scheduler→Server→Raft→MVCC→客户端的行为与批准设计一致。
- 约束：单 Store、单 voter、固定有限 Region、动态身份、Store fresh-start；TSO 上界同步持久化，计算时溢出 fail-fast；代码不新增注释。
- 不做：Watch、Lease、Compact、Split、补副本、快照、多节点 Raft、旧数据迁移、滚动升级或恢复能力扩展。

## 应然文档（我们计划怎么做）

| 文档 | 来源技能 | 说明 |
|---|---|---|
| [TSO 接入规格](./spec/tso-integration.md) | spec-driven-development | 目标、要求映射、代码落点、命令、验证安排与执行边界 |
| [自包含实施设计](../../design/tso-scheduler-server-implementation.md) | api-and-interface-design / consistency-and-durability-verification | 完整协议、状态转移、并发与错误语义；AC01～AC15 的完整定义 |
| [共享接口输入](./spec/interfaces.md) | api-and-interface-design / task-contract | S1～S4 的精确候选签名、生产者/消费者与源代码核验，随执行计划提交批准 |

Spec 组织阶段交付，自包含设计保留独立交接能力。发现两者的实质冲突时修正文档，不能由执行者选择宽松版本。当前不变量仍有旧 revision/读屏障表述；实现前先按已接受决定更新正本，不能靠新 Stage 绕过其优先级。

## ADR（实现前决策）

| ADR | 状态 | 决策内容 | 适用范围 |
|---|---|---|---|
| [ADR-053](./docs/adr/ADR-053-tso-watermark-read-write.md) | 已接受（语义） | C/H、稀疏 revision、F/Advance、peek 新鲜度、Range、fail-fast、有限重提与 clean cutover | Spec R01～R09；后续全部实现任务 |

接受依据为本次用户 Q1～Q13 的裁定；具体代码任务仍待规划与授权。reviewer 的同意表示文档审查结论，不代替用户对新增语义的批准。

## 实现计划

| 文档 | 说明 |
|---|---|
| [Plan](./tasks/plan.md) | 波次、依赖、共享文件 ownership 与集成检查点 |
| [Task](./tasks/todo.md) | TASK-001～009 及稳定任务验收编号 |

接口输入与契约按本轮源码核验编写。所有新契约初始 DRAFT，待执行计划/精确接口批准及各自前置门禁核对后转 READY；不因文档已存在就启动实现。

## Task Contracts（委派执行边界）

| Task | Contract | 状态 | Deviation / Evidence |
|---|---|---|---|
| TASK-001 | [TASK-001](./task-contract/TASK-001.md) | COMPLETED | 规范正本迁移；编排者执行；V1～V3 与链接检查证据见契约回填，deviation none |
| TASK-002 | [TASK-002](./task-contract/TASK-002.md) | COMPLETED | C/H 分离、B=max(C,min) 区间、peek 不加一、计算时 fail-fast、persist 先于发布、重开 C=H；`cargo test -p scheduler` 全绿 + e2e 真实发号 |
| TASK-003 | [TASK-003](./task-contract/TASK-003.md) | COMPLETED | Tso 流同序/模式校验/监督上报；审查点①阻断 1（fatal 背压收束）修复复验 |
| TASK-004 | [TASK-004](./task-contract/TASK-004.md) | COMPLETED | 显式 r/水位状态机/RevisionReject/Advance 幂等；raft/mvcc 套件全绿 |
| TASK-005 | [TASK-005](./task-contract/TASK-005.md) | COMPLETED | S2 窄句柄/单流串行/取消废弃流；取消关联与原 deadline 真实用例通过 |
| TASK-006 | [TASK-006](./task-contract/TASK-006.md) | COMPLETED | 写排序/重提≤3/同 permit/新鲜 peek/Advance 视图核验；含注释返工与交错测试边界登记 |
| TASK-007 | [TASK-007](./task-contract/TASK-007.md) | COMPLETED | 生产装配注入/TsoFixture/全部调用方迁移；278 测试全绿；审查点②阻断（心跳断言）修复 |
| TASK-008 | [TASK-008](./task-contract/TASK-008.md) | COMPLETED | Go 核对零生产修改；go test 与 -race 通过 |
| TASK-009 | [TASK-009](./task-contract/TASK-009.md) | COMPLETED | e2e 8 场景真实进程退出 0；AC01～AC15 证据归集；C3 文档收口；deviation 已登记 |

全部 Contract 已 COMPLETED；证据与偏离详见各契约回填与[实施验证记录](./verify/implementation.md)。

## 实然文档（我们实际做成了什么样）

代码已按批准设计完整切换：Scheduler 提供 Tso 双向流（C/H 分离、先落盘后应答、计算时溢出 fail-fast、重开从上界继续）；Server 持 TSO 窄句柄，写路径批次取号按槽位次序 admission、RevisionReject 有限重提；Raft 状态机唯一持有 Region 水位 F 并随完整 AppliedView 发布；MVCC 消费显式 revision，本地发号与旧读屏障路径删除；Go 客户端行为不变（核对确认零生产修改）。运行形态与使用语义见 [overview](../../architecture/overview.md)、[请求生命周期](../../architecture/request-flow.md)、[API 子集](../../architecture/api-subset.md)、[API 使用](../../../../docs/api.md)、[客户端使用](../../../../docs/client.md)。

## 应然 vs 实然差异

| 差异类型 | 原始基线 | 实际结果 | 原因 | 批准依据／当前有效来源 | 后续事项 |
|---|---|---|---|---|---|
| 实现状态差距 | 本轮已批准的 TSO 目标设计 | 已完整实现并验收 | 按 Plan 修订 3 执行（Wave A→D） | 用户 2026-10-17 授权、ADR-053、Spec | 无 |
| 计划偏离 | Plan 修订 2 的 A→F 六波次 | 修订 3 合并 D/E/F 为单一收尾波次；文档产出与 Contract 状态归编排者 | 用户 2026-10-17 指令 | Plan 修订 3 | 无 |
| 执行偏离 | 预期零返工 | 审查点①②共 6 项阻断修复；e2e 调试误启动写过 /tmp/kube-meta/scheduler（开发默认目录，未删改） | 实现与验收过程 | [implementation.md](./verify/implementation.md) Deviation 节 | 无（事实已核验登记） |
| 测试边界 | TASK-006 V1/V3 全场景单测 | Peer 级三项交错（连续重提上限/跨替换 permit/admission 后取消）不可无钩子确定性构造 | 项目不做注入测试 | 契约 Forbidden（生产注入钩子） | 由日志级测试+实现常量+审查复核承载 |

差异表不含规范放宽或临时例外；审查记录见[文档审查](./verify/document-review.md)、[契约核验](./verify/contract-review.md)、[代码审查①](./verify/code-review-1.md)、[实施验证](./verify/implementation.md)。

## 验证结果

| 检查项 | 状态 | 证据 |
|---|---|---|
| 上一轮 Stage、ADR、Spec 与自包含设计一致性 | 通过 | [审查记录](./verify/document-review.md)：两项阻断均已修复，reviewer 确认达成一致；本轮契约另行核验 |
| 上一轮链接与索引 | 通过 | [审查记录](./verify/document-review.md)：当时 6 份文件的检查；不代替本轮新增契约检查 |
| 新增 Plan、Task、接口与 Contract | 通过（文档审查） | [契约核验记录](./verify/contract-review.md)：reviewer 最终确认闭合；19 份文档/92 个相对链接、9 份 DRAFT/27 项 AC 映射、写集与依赖检查通过 |
| AC01～AC15 功能验收 | 通过 | [implementation.md](./verify/implementation.md)：AC 映射至单测/集成/e2e；e2e 8 场景真实进程退出 0 |
| 构建、测试、格式与静态检查 | 通过 | `cargo build/fmt/test(278)/clippy -D warnings`、`go test ./...` 与 `-race` 全绿；首跑失败与修复见 implementation.md |

## 学习摘要

- 下次这样做：先将 revision 当前值、持久化上界、Region 水位和数据版本分开，再冻结错误与取消边界；执行者交付后用机械检查（注释为零、写集、签名）先行拦截再进对抗审查。
- 下次别这样做：不要把 schema 已存在、reviewer 同意或旧阶段测试通过当作本轮能力已实现；委派执行者交付后必须机械复查“新增注释为零”（本轮两次违规均由该检查拦截）。

## 关联

- 上一轮 Stage：[012：Server 与 Client 接入 Scheduler](../012-scheduler-integration/STAGE.md)。
- 下一步：无（本轮封版完成；后续能力扩展另行开 Stage）。
