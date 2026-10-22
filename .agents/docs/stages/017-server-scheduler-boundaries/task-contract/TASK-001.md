# Task Contract：TASK-001 同步架构正本与实施门禁

## Status

COMPLETED

修订号：R4。2026-10-22主模型完成六份活文档的目标边界同步与实施门禁。用户已授权执行；输入按修订号、AC及实际接口核验，不重复hash检查。详见Required Evidence。

## Task

- ID：TASK-001
- Source：[父任务](../tasks/todo.md)，`TASK-001：同步架构正本与实施门禁`（以ID唯一定位，父任务标题正文为准）。
- Result：同步架构正本与实施门禁；仅履行父任务三项有效AC，不扩展功能。

## Authority Sources

- Repository policy：项目根`AGENTS.md`；[错误约定](../../../conventions/error-handling.md)、[测试规范](../../../conventions/testing.md)、[委派约定](../../../conventions/delegation.md)、[系统不变量](../../../architecture/invariants.md)。用户命令转换/Client/Node新归属覆盖旧白名单的具体归属，正确性不变量保持。
- ADR：[ADR-062](../docs/adr/ADR-062-command-codec-and-domain-ownership.md), [ADR-063](../docs/adr/ADR-063-client-channels-and-lifecycle.md), [ADR-064](../docs/adr/ADR-064-store-identity-and-address-recovery.md)；已接受R1。
- Spec：[本轮批准规范](../spec/server-scheduler-boundaries.md)，S1/S7、I1～I8；接口准确签名/字段以所引I节为唯一正本。
- Depends on：无实现前置；前置为已接受的ADR/已批准Spec与本轮两道文档门禁，不要求不存在的“前置任务”证据。
- Input Revisions（本次读取后内容指纹；相关语义变化时退回DRAFT并更新）：
- Spec R1：`spec/server-scheduler-boundaries.md`；SHA256 `0ef385acb394201e860a53a50ca94eefa2415219bba4bbec4b44a3141eac0407`。
- Plan R4：`tasks/plan.md`；SHA256 `5b6e8630fdc87c86732bc1aad8ae4b2ef3f17eb06eb6a0be50638014c5ef3e29`。
- Task R4：`tasks/todo.md`；SHA256 `35c06d4df826ad5c09c3e48406b5f832351c21de8df9498f8a4fd069d785a9de`。
- ADR-062 R1：`docs/adr/ADR-062-command-codec-and-domain-ownership.md`；SHA256 `53fc377ec77eda93eba48c3a176884be06a8d7e0e72b8ad54068d192af84a07c`。
- ADR-063 R1：`docs/adr/ADR-063-client-channels-and-lifecycle.md`；SHA256 `57f3e800a67f6b88e44de9fc06aafdc7e47151b964f291bc16faef1225025e8c`。
- ADR-064 R1：`docs/adr/ADR-064-store-identity-and-address-recovery.md`；SHA256 `ec4f019aab151e1ccd7ec32ad0df6bc20d52f342442a19b26d5e118f326d239f`。
- 源码核验基线：2026-10-22，主模型通过read/LSP核对下列现有文件/符号；拟新增接口已在Spec冻结。前置任务会修改源码，READY前须重读这些落点并记录实际差异，不能照搬旧行号。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-001/AC-01 | C1 / P1 | V1；V4 |
| TASK-001/AC-02 | C2 / P2 | V2；V4 |
| TASK-001/AC-03 | C2 / P3 | V3；V4 |

## Change Targets

### C1：边界与错误正本

- File：`.agents/docs/architecture/module-boundaries.md`（修改）；`.agents/docs/architecture/overview.md`（修改）；`.agents/docs/architecture/request-flow.md`（修改）；`.agents/docs/architecture/api-subset.md`（修改）；`.agents/docs/architecture/invariants.md`（修改机制措辞）；`.agents/docs/conventions/error-handling.md`（修改）。
- Type / Structure / Function / Method：各文档分层/心跳/注入TSO/启动错误章节；函数不适用。
- Current Behavior：旧command禁proto、Node可持TsoClient、Server拥有心跳转换与网络guard。
- Target Behavior：按Spec S1～S7同步唯一事实归属，invariants仅按用户裁定修订中立端口机制；其余语义不变；error-handling明确数据路径诊断与生命周期source区别。
- Interface：见Interfaces C1；I1～I8是冻结接口，不新增API。

### C2：治理检查

- File：`.agents/docs/stages/017-server-scheduler-boundaries/verify/implementation-gates.md`（拟新增）。
- Type / Structure / Function / Method：拟新增文档：前置门禁核验记录；函数不适用。
- Current Behavior：无本轮实施门禁证据。
- Target Behavior：记录实际接受ADR/Spec版本、运行前Contract状态/依赖/互斥写集，不凭本次文档AGREE预填代码验收。
- Interface：见Interfaces C2；无代码签名变化。

## Preconditions

- 任务1正式设计已由新的StageDesignGateReview对R1明确AGREE；三ADR已接受、Spec/Plan/Todo已批准。本次任务2审查不是代码验收。
- 无实现前置；开始本任务前必须完成两道文档门禁及输入版本核验；不能借同步正本执行生产代码。
- 受信部署与客户端业务形状矩阵按系统不变量；不能新增本任务未授权的重复validation。修改导出符号前LSP references必须覆盖全部实际调用方。

## Postconditions

- P1：C1使转换/心跳/取号/健康/停止的唯一owner与Spec一致，invariants只变注入机制表述，TSO和结果确定性语义未改。
- P2：C2可定位每个已接受ADR/批准Spec与执行契约的确切输入版本、依赖和互斥写集，未执行任务不被报告为已验收。
- P3：C1/C2的相对链接、索引和状态检查有本次结果，未产生历史Stage修改或生产接口实现。

## Owns

- 由主模型执行本轮正本机制同步与编码前治理核对；不委派文档写入。
- 只拥有Change Targets和下面列明测试的修改；私有helper/局部实现自由，新增helper必须在Evidence列出。

## Does Not Own

- 实现codec、网络、身份文件或执行其余任务；重开/修改历史Stage。
- 不改其他契约的权威输入/AC/状态，不改历史Stage；主模型负责上游变更批准和治理索引。

## Invariants

- Spec S1/S7、I1～I8及所引ADR：事实/codec/transport/消费owner分离；command无上层依赖，Node/Peer无具体Scheduler实现，Client不持Node。
- 系统不变量：revision只来自Scheduler，取消废号合法；无旧peek/本地号fallback；完整AppliedView/读屏障、真实membership身份与地址、admission/permit、未知写不重放保持。
- 错误约定：真实运行错误类型化并保留可得来源；数据路径端口诊断按Spec I4，不可借此将生命周期全转字符串；内部不变量仍fail-fast。
- Spec S5：stop先关闭接纳/结清revision，再停Raft等数据TaskSet；不得用abort冒充排空。

## Interfaces

- Consumes：上述Spec节和前置任务提供的确切类型/行为；不以Contract发明新模型。
- Produces：C1～C2与P1～P3；目标签名/字段取所引Spec I节，未变化者保持现有签名。
- C1 Changes：I1～I8是冻结接口，不新增API；未变对象明确保持现有签名和类型。
- C1 Callers：不改生产类型/函数；Spec I1～I8是消费的目标接口，现有代码尚未迁移必须如实描述“目标/实施前”，不得把活文档伪称代码已完成。
- C2 Changes：无代码签名变化；未变对象明确保持现有签名和类型。
- C2 Callers：不改生产类型/函数；Spec I1～I8是消费的目标接口，现有代码尚未迁移必须如实描述“目标/实施前”，不得把活文档伪称代码已完成。
- 本任务统一接口说明：不改生产类型/函数；Spec I1～I8是消费的目标接口，现有代码尚未迁移必须如实描述“目标/实施前”，不得把活文档伪称代码已完成。
- 测试消费者/写集：
- 本任务无代码测试编辑权限；仅执行文档/索引核验。

## Allowed

- 修改C1～C2明列文件/符号，以及上列测试；新增目标文件必须经现有模块根登记，测试镜像路径沿用规范。
- 运行本契约Verification命令；代码任务可gofmt/rustfmt本次变更文件并记录。遵循批次约定，不在其他实现者尚未完成时反复运行build/lint/test/formatter；本任务交付检查点统一执行。
- 允许函数体、私有helper和等价内部控制流选择；上游固定的顺序/算法只能依Spec，不在此追加伪码。

## Ask First

- 继续需要修改未列生产/测试文件或新增公共接口、proto字段、配置、依赖时：停止，报告具体路径/符号及最小扩权。
- 前置实现与冻结接口不一致、需要改变Spec/ADR/父AC或验证禁规时：停止交主模型；不得把“相关调用方”当成无限写权限。

## Forbidden

- 越权修改未列模块，重构无关MVCC/OpenRaft/TaskSet，修改历史文档/阶段；添加新依赖、旧类型alias/re-export/shim、fake fallback、stub或no-op。
- 新增代码注释（迁移原注释保留）；手改生成代码；注入/mock/模拟网络/集群/生产test hook/冒烟测试；文案/默认值/wiring/源码文本断言。
- 以测试失败为由删消费者可见断言、压平错误、放宽不变量；以设计AGREE或历史测试记录冒充本轮运行证据。

## Verification

- V1：C1/P1→六正本逐项对照Spec S1/S7及三ADR，依赖白名单、命令转换、心跳/取号机制/错误归属一致且不改变不变量。
- V2：C2/P2→本轮前置门禁记录核验ADR接受、Spec批准、全部有效AC和Contract映射；精确SHA256与日期可复核。
- V3：C1/C2/P3→对本轮变更文档执行相对链接/索引/状态检查，所有链接有效、未把待实现行为记通过。
- V4：C1～C2/P1～P3 → 实际文件/符号与Allowed逐项对照、LSP引用与依赖owner审查、父任务三AC逐项覆盖。若测试filter无匹配必须停止定位/补足，不把0 tests当通过；禁止为过门禁运行旧Proxy注入全量套件。所有新命令/场景输出回Evidence。

## Required Evidence

- 修改文件：architecture/{module-boundaries,overview,request-flow,api-subset,invariants}.md与conventions/error-handling.md；无生产代码修改，无新增代码符号。
- V1/V3：本轮Python检查7份文档（含实施门禁记录）、32个本地链接及代码块闭合，结果PASS；无hash计算。
- V2/V4：按Spec/ADR R1与Plan/Todo R4核对owner、依赖、任务写集和真实前置；command/Client/Node/Server职责与当前裁定一致，技术合同不扩缩。
- 三AC均验收；实施记录：`verify/implementation-gates.md`。原文档门禁为技术基线，002开始前只授权其READY写集。
- Contract deviation：按用户最新指令停止重复SHA核验；原SHA仅保留为历史审查输入标识，后续以修订号/AC/实际接口为准。不改业务不变量、范围或验收标准。

## Stop Conditions

- Spec/ADR/Task/项目不变量冲突、输入指纹语义失效、前置postconditions未建立或实际调用者超出Allowed。
- 保证取消、deadline、结果确定性、完整身份/地址或资源实际join必须引入未批准语义/权限。
- 不能用允许的真实路径/纯状态方法证明新增行为；测试必须注入/mock才能运行时，上报具体覆盖缺口，不暗自放宽验证。
- 任一Ask First触发；停止写入、保留已有变更并交主模型决定，不自行重做上游设计。
