# Task Contract：TASK-012 综合验收和文档回沉淀

## Status

COMPLETED

修订号：R4，消费Spec R2/ADR-065。2026-10-23综合验证、活文档及第三名全新ReviewG3整链审查均通过，无阻断；13契约/39项AC全部完成。用户现已授权封版与分批提交，本次不运行任何校验，原验收证据保留。

## Task

- ID：TASK-012
- Source：[父任务](../tasks/todo.md)，`TASK-012：综合验收和文档回沉淀`（以ID唯一定位，父任务标题正文为准）。
- Result：综合验收和文档回沉淀；仅履行父任务三项有效AC，不扩展功能。

## Authority Sources

- Repository policy：项目根`AGENTS.md`；[错误约定](../../../conventions/error-handling.md)、[测试规范](../../../conventions/testing.md)、[委派约定](../../../conventions/delegation.md)、[系统不变量](../../../architecture/invariants.md)。用户命令转换/Client/Node新归属覆盖旧白名单的具体归属，正确性不变量保持。
- ADR：[ADR-062](../docs/adr/ADR-062-command-codec-and-domain-ownership.md), [ADR-063](../docs/adr/ADR-063-client-channels-and-lifecycle.md), [ADR-064](../docs/adr/ADR-064-store-identity-and-address-recovery.md)；已接受R1。
- Spec：[本轮批准规范](../spec/server-scheduler-boundaries.md)，A1/V1、S1～S7；接口准确签名/字段以所引I节为唯一正本。
- Depends on：TASK-002～011全部验收及TASK-013关闭/重绑修复验收。读取各前置Required Evidence，缺任何一份则DRAFT，不替代实现前置任务。
- Input Revisions（本次读取后内容指纹；相关语义变化时退回DRAFT并更新）：
- Spec R2：`spec/server-scheduler-boundaries.md`；最终审查须核对用户批准的[ADR-065 R1](../docs/adr/ADR-065-openraft-constructor-failure-boundary.md)库边界，不把上游取消写成已join；技术接口与AC正文不变。
- Plan R4：`tasks/plan.md`；SHA256 `5b6e8630fdc87c86732bc1aad8ae4b2ef3f17eb06eb6a0be50638014c5ef3e29`。
- Task R4：`tasks/todo.md`；SHA256 `35c06d4df826ad5c09c3e48406b5f832351c21de8df9498f8a4fd069d785a9de`。
- ADR-062 R1：`docs/adr/ADR-062-command-codec-and-domain-ownership.md`；SHA256 `53fc377ec77eda93eba48c3a176884be06a8d7e0e72b8ad54068d192af84a07c`。
- ADR-063 R1：`docs/adr/ADR-063-client-channels-and-lifecycle.md`；SHA256 `57f3e800a67f6b88e44de9fc06aafdc7e47151b964f291bc16faef1225025e8c`。
- ADR-064 R1：`docs/adr/ADR-064-store-identity-and-address-recovery.md`；SHA256 `ec4f019aab151e1ccd7ec32ad0df6bc20d52f342442a19b26d5e118f326d239f`。
- 源码核验基线：2026-10-22，主模型通过read/LSP核对下列现有文件/符号；拟新增接口已在Spec冻结。前置任务会修改源码，READY前须重读这些落点并记录实际差异，不能照搬旧行号。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-012/AC-01 | C2 / P1 | V1；V4 |
| TASK-012/AC-02 | C2/C3 / P2 | V2；V4 |
| TASK-012/AC-03 | C1/C2 / P3 | V3；V4 |

## Change Targets

### C1：活文档与当前结果

- File：`.agents/docs/architecture/module-boundaries.md`（修改实然）；`.agents/docs/architecture/overview.md`（修改）；`.agents/docs/architecture/request-flow.md`（修改）；`.agents/docs/architecture/api-subset.md`（修改）；`.agents/docs/architecture/invariants.md`（修改，仅核准机制措辞/事实同步）；`.agents/docs/conventions/error-handling.md`（修改）。
- Type / Structure / Function / Method：各正本本轮影响章节；函数不适用。
- Current Behavior：001同步目标，当前实现结果尚未产生。
- Target Behavior：按实际实现回沉淀，唯一正本无Stage路径/编号，正确性语义不扩缩；链接/符号真实。
- Interface：见Interfaces C1；无新接口，消费I1～I8已验收结果。

### C2：综合证据

- File：`.agents/docs/stages/017-server-scheduler-boundaries/verify/final-implementation.md`（拟新增）。
- Type / Structure / Function / Method：拟新增文档：A01～A10与原36项AC及013新增修复AC的证据映射；函数不适用。
- Current Behavior：无本阶段实现证据。
- Target Behavior：主模型汇总实际命令/场景/架构审查/残余风险、三包独立reviewer证据及R-G3最终整链审查的发现/修正/复审结论，不拿报告或文档AGREE当代码通过。
- Interface：见Interfaces C2；不新增生产符号。

### C3：受影响测试最终迁移

- File：`server/tests/server.rs`（修改受影响测试）；`server/tests/unit/service.rs`（修改）；`server/tests/unit/service/kv.rs`（修改）；`server/tests/unit/scheduler.rs`（修改）；`server/tests/unit/bootstrap.rs`（修改）；`server/tests/unit/server.rs`（修改）；`server/src/node.rs`（仅修改test_support，生产只读）。
- Type / Structure / Function / Method：已核对的TsoFixture消费者与旧Proxy/默认值/文案测试在本轮变更范围内的整理。
- Current Behavior：迁移后可能有旧名字/旧注入合同。
- Target Behavior：仅修受影响测试/fixture，保留业务可观察断言转为允许真实/纯状态路径；发现生产缺陷回归原owner不扩大改码。
- Interface：见Interfaces C3；不改变生产签名；源码node.rs仅test_support，生产逻辑只读。

## Preconditions

- 任务1正式设计已由新的StageDesignGateReview对R1明确AGREE；三ADR已接受、Spec/Plan/Todo已批准。本次任务2审查不是代码验收。
- 前置002～011与新增013均须主模型实际验收；013来自真实N3恢复发现的既定S5/S6缺陷修复，原终态契约保留，不扩大产品能力。
- 受信部署与客户端业务形状矩阵按系统不变量；不能新增本任务未授权的重复validation。修改导出符号前LSP references必须覆盖全部实际调用方。

## Postconditions

- P1：C2将Spec A01～A10、原36项AC与013修复AC逐项关联本轮实际命令/场景/架构结果，未执行或未证明明确标出，不拿文档AGREE/历史通过冒充代码证据。
- P2：C2/C3核对全部实际消费者与fixtures，旧出口/alias/注入测试合同不残留，公开恢复/关闭链不绕过assemble，无无关生产重构。
- P3：C1/C2使活文档与实际实现/唯一正本/链接索引一致；三包各自新reviewer通过，综合验证、文档检查与R-G3最终整链审查无开放阻断后才完成本任务，用户决定封版，当前不会把Stage改done。

## Owns

- 主模型唯一拥有C1/C2文档写入与证据汇总；代码侧运行输出由G3的task sub agent提交，主模型核验后落盘。
- G3的task sub agent只拥有C3及下列受影响测试的修改，执行V1/V2及V4代码侧检查；不得写Markdown或治理状态。主模型执行V3及V4文档侧检查，不改代码。

## Does Not Own

- 修改生产行为、伪造结果、代用户封版或代其他契约改变验收结论。
- 不改其他契约的权威输入/AC/状态，不改历史Stage；主模型负责上游变更批准和治理索引。

## Invariants

- Spec A1/V1、S1～S7及所引ADR：事实/codec/transport/消费owner分离；command无上层依赖，Node/Peer无具体Scheduler实现，Client不持Node。
- 系统不变量：revision只来自Scheduler，取消废号合法；无旧peek/本地号fallback；完整AppliedView/读屏障、真实membership身份与地址、admission/permit、未知写不重放保持。
- 错误约定：真实运行错误类型化并保留可得来源；数据路径端口诊断按Spec I4，不可借此将生命周期全转字符串；内部不变量仍fail-fast。
- Spec S5：stop先关闭接纳/结清revision，再停Raft等数据TaskSet；不得用abort冒充排空。

## Interfaces

- Consumes：上述Spec节和前置任务提供的确切类型/行为；不以Contract发明新模型。
- Produces：C1～C3与P1～P3；目标签名/字段取所引Spec I节，未变化者保持现有签名。
- C1 Changes：无新接口，消费I1～I8已验收结果；未变对象明确保持现有签名和类型。
- C1 Callers：不产生新生产API，不将无法触发分支写成已测。Contract状态与Required Evidence、Task AC回写及Stage前向索引由主模型作为治理owner操作，执行者提交证据不自封版；本任务不获权修改其他Contract结果。
- C2 Changes：不新增生产符号；未变对象明确保持现有签名和类型。
- C2 Callers：不产生新生产API，不将无法触发分支写成已测。Contract状态与Required Evidence、Task AC回写及Stage前向索引由主模型作为治理owner操作，执行者提交证据不自封版；本任务不获权修改其他Contract结果。
- C3 Changes：不改变生产签名；源码node.rs仅test_support，生产逻辑只读；未变对象明确保持现有签名和类型。
- C3 Callers：不产生新生产API，不将无法触发分支写成已测。Contract状态与Required Evidence、Task AC回写及Stage前向索引由主模型作为治理owner操作，执行者提交证据不自封版；本任务不获权修改其他Contract结果。
- 本任务统一接口说明：不产生新生产API，不将无法触发分支写成已测。Contract状态与Required Evidence、Task AC回写及Stage前向索引由主模型作为治理owner操作，执行者提交证据不自封版；本任务不获权修改其他Contract结果。
- 测试消费者/写集：
- `server/tests/server.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/service.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/service/kv.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/scheduler.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/bootstrap.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/server.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。

## Allowed

- 主模型修改C1/C2；G3的task sub agent仅修改C3及上列测试。合并委派不扩大写集，发现生产缺陷交原task owner修复；新增目标文件须经既有模块根登记，测试沿用镜像路径。
- 运行本契约Verification命令；代码任务可gofmt/rustfmt本次变更文件并记录。遵循批次约定，不在其他实现者尚未完成时反复运行build/lint/test/formatter；本任务交付检查点统一执行。
- 允许为真实二进制/RPC验证创建并删除临时配置、目录和assert运行驱动；不加入永久产品入口/依赖，不注入或模拟，不以“冒烟”替代完整恢复/关闭场景；进程与临时数据完成后清理。
- 允许函数体、私有helper和等价内部控制流选择；上游固定的顺序/算法只能依Spec，不在此追加伪码。

## Ask First

- 继续需要修改未列生产/测试文件或新增公共接口、proto字段、配置、依赖时：停止，报告具体路径/符号及最小扩权。
- 前置实现与冻结接口不一致、需要改变Spec/ADR/父AC或验证禁规时：停止交主模型；不得把“相关调用方”当成无限写权限。

## Forbidden

- 越权修改未列模块，重构无关MVCC/OpenRaft/TaskSet，修改历史文档/阶段；添加新依赖、旧类型alias/re-export/shim、fake fallback、stub或no-op。
- 新增代码注释（迁移原注释保留）；手改生成代码；注入/mock/模拟网络/集群/生产test hook/冒烟测试；文案/默认值/wiring/源码文本断言。
- 以测试失败为由删消费者可见断言、压平错误、放宽不变量；以设计AGREE或历史测试记录冒充本轮运行证据。

## Verification

- V1：C2/P1→按Spec A01～A10/V1和002～011具体Verification运行当前真实场景/允许测试；逐AC有新输出，未执行明说，不复用历史通过。
- V2：C2/C3/P2→LSP及逐文件消费者清单核对旧出口/alias/生产scheduler边无残留；真实公开恢复/关闭不绕过assemble，非mock/注入。
- V3：C1/C2/P3→主模型执行本轮文档链接/锚点/索引/状态检查，核对V1/V2运行证据、三包独立reviewer身份及通过记录，R-G3最终整链审查无开放阻断；本任务验收后所有有效Contract均COMPLETED，再由用户决定封版。
- V4：C1～C3/P1～P3 → 实际文件/符号与Allowed逐项对照、LSP引用与依赖owner审查、父任务三AC逐项覆盖。若测试filter无匹配必须停止定位/补足，不把0 tests当通过；禁止为过门禁运行旧Proxy注入全量套件。所有新命令/场景输出回Evidence。

## Required Evidence

- C1：主模型同步六份活文档的实然，包含command/Client/Node依赖、身份恢复与实际连接收尾及已批准库边界；C2综合证据为verify/final-implementation.md。C3代码侧仅受影响测试/fixture清理，不改生产行为。
- V1：最终build成功457；command/revision/heartbeat/write-batch/identity分别15/6/11/3/4项通过（440/442/444/446/448），启动取消/预完成/typed错误各1过（452/453/454），N1恢复2项433、N3旧client恢复1项469，Go compat指定过滤器非缓存运行通过。
- 真实CLI：独立scheduler/server与生成Go client执行Create/Get、正常SIGINT停止、同配置同目录重启、旧client Get/Update/Get；身份/原地址/完整成员保持，revision2→3，全部进程exit0，临时驱动/配置/目录已清理。原始输出由RecoveryIntegration返回并由主模型核对。
- V2/V4：必要LSP由主模型代理，生产scheduler依赖、反向广告工具/旧类型/Proxy清零。V3本轮26阶段+7活文档检查通过，无hash；全新ReviewG3审核最终状态全部受影响代码/消费者/测试/文档，明确AGREE、无阻断，012三AC全部验收。
- Contract deviation：用户批准ADR-065细化库边界，013承接真实关闭缺陷并新增3修复AC；原36AC未收窄。未做注入/冒烟/掉电/kill，不虚称公开API直接读F或全量workspace通过。

## Stop Conditions

- Spec/ADR/Task/项目不变量冲突、输入指纹语义失效、前置postconditions未建立或实际调用者超出Allowed。
- 保证取消、deadline、结果确定性、完整身份/地址或资源实际join必须引入未批准语义/权限。
- 不能用允许的真实路径/纯状态方法证明新增行为；测试必须注入/mock才能运行时，上报具体覆盖缺口，不暗自放宽验证。
- 任一Ask First触发；停止写入、保留已有变更并交主模型决定，不自行重做上游设计。
