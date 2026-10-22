# Task Contract：TASK-005 限定写批次取消作用域

## Status

COMPLETED

修订号：R4。2026-10-22 CodeContracts完成实际写批次关联取消，主模型核验三项纯状态测试及真实并发写，三AC验收。G1实现完成，准备新R-G1审查，G2尚不放行。

## Task

- ID：TASK-005
- Source：[父任务](../tasks/todo.md)，`TASK-005：限定写批次取消作用域`（以ID唯一定位，父任务标题正文为准）。
- Result：限定写批次取消作用域；仅履行父任务三项有效AC，不扩展功能。

## Authority Sources

- Repository policy：项目根`AGENTS.md`；[错误约定](../../../conventions/error-handling.md)、[测试规范](../../../conventions/testing.md)、[委派约定](../../../conventions/delegation.md)、[系统不变量](../../../architecture/invariants.md)。用户命令转换/Client/Node新归属覆盖旧白名单的具体归属，正确性不变量保持。
- ADR：[ADR-063](../docs/adr/ADR-063-client-channels-and-lifecycle.md)；已接受R1。
- Spec：[本轮批准规范](../spec/server-scheduler-boundaries.md)，S4/I6；接口准确签名/字段以所引I节为唯一正本。
- Depends on：TASK-003。执行前读取前置Contract Required Evidence并核实实际postconditions；没有证据则DRAFT，不自行实现前置任务。
- Input Revisions（本次读取后内容指纹；相关语义变化时退回DRAFT并更新）：
- Spec R1：`spec/server-scheduler-boundaries.md`；SHA256 `0ef385acb394201e860a53a50ca94eefa2415219bba4bbec4b44a3141eac0407`。
- Plan R4：`tasks/plan.md`；SHA256 `5b6e8630fdc87c86732bc1aad8ae4b2ef3f17eb06eb6a0be50638014c5ef3e29`。
- Task R4：`tasks/todo.md`；SHA256 `35c06d4df826ad5c09c3e48406b5f832351c21de8df9498f8a4fd069d785a9de`。
- ADR-063 R1：`docs/adr/ADR-063-client-channels-and-lifecycle.md`；SHA256 `57f3e800a67f6b88e44de9fc06aafdc7e47151b964f291bc16faef1225025e8c`。
- 源码核验基线：2026-10-22，主模型通过read/LSP核对下列现有文件/符号；拟新增接口已在Spec冻结。前置任务会修改源码，READY前须重读这些落点并记录实际差异，不能照搬旧行号。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-005/AC-01 | C1 / P1 | V1；V4 |
| TASK-005/AC-02 | C2 / P2 | V2；V4 |
| TASK-005/AC-03 | C2 / P3 | V3；V4 |

## Change Targets

### C1：写调用寿命

- File：`server/src/peer/execution.rs`（修改写侧取消关联）。
- Type / Structure / Function / Method：CallerLifetime::drop、PeerExecution::txn、WriteJob、WriteCoordinator::new/enqueue。
- Current Behavior：正常完成也广播整个写协调器。
- Target Behavior：只对实际批次取消发通知，正常完成不通知；采用已有读侧批次语义。
- Interface：见Interfaces C1；私有字段可变；txn外部签名保持依赖003的ExecutionError。

### C2：取号批次

- File：`server/src/peer/execution.rs`（修改取号批次取消消费）。
- Type / Structure / Function / Method：run_write_queue/run_write_batch/allocate_write_batch/prune_write_jobs。
- Current Behavior：任意全局取消会丢当前取号future。
- Target Behavior：只有当前成员变化影响当前批；最后成员退出终止，其他请求不误伤。
- Interface：见Interfaces C2；私有取消参数可按S4局部调整；TsoClient端口迁移由006。

## Preconditions

- 任务1正式设计已由新的StageDesignGateReview对R1明确AGREE；三ADR已接受、Spec/Plan/Todo已批准。本次任务2审查不是代码验收。
- 前置任务TASK-003的实际接口/postconditions已经由主模型验收后才启动本任务；未满足不能添加兼容shim或偷偷越权补前置实现。
- 受信部署与客户端业务形状矩阵按系统不变量；不能新增本任务未授权的重复validation。修改导出符号前LSP references必须覆盖全部实际调用方。

## Postconditions

- P1：C1让已正常完成的写调用不发送取消，无关排队/旧批调用的取消不使当前取号future结束。
- P2：C1/C2只剔除当前批次取消/过期成员，最后成员离开结束等待；剩余成员仍按真实批次取号。
- P3：C2保持原deadline、permit持有周期、RevisionReject次数和close重入拒绝，并经真实并发写与纯批次状态分别证明。

## Owns

- 写取消关联的最小修正。
- 只拥有Change Targets和下面列明测试的修改；私有helper/局部实现自由，新增helper必须在Evidence列出。

## Does Not Own

- revision网络、读批框架或新的重试策略。
- 不改其他契约的权威输入/AC/状态，不改历史Stage；主模型负责上游变更批准和治理索引。

## Invariants

- Spec S4/I6及所引ADR：事实/codec/transport/消费owner分离；command无上层依赖，Node/Peer无具体Scheduler实现，Client不持Node。
- 系统不变量：revision只来自Scheduler，取消废号合法；无旧peek/本地号fallback；完整AppliedView/读屏障、真实membership身份与地址、admission/permit、未知写不重放保持。
- 错误约定：真实运行错误类型化并保留可得来源；数据路径端口诊断按Spec I4，不可借此将生命周期全转字符串；内部不变量仍fail-fast。
- Spec S5：stop先关闭接纳/结清revision，再停Raft等数据TaskSet；不得用abort冒充排空。

## Interfaces

- Consumes：上述Spec节和前置任务提供的确切类型/行为；不以Contract发明新模型。
- Produces：C1～C2与P1～P3；目标签名/字段取所引Spec I节，未变化者保持现有签名。
- C1 Changes：私有字段可变；txn外部签名保持依赖003的ExecutionError；未变对象明确保持现有签名和类型。
- C1 Callers：无新增跨模块接口，保持PeerExecution::txn/range、permit及AdmissionGate公开内部边界；读侧ReadCallerLifetime仅只读参照，不泛化成新框架。
- C2 Changes：私有取消参数可按S4局部调整；TsoClient端口迁移由006；未变对象明确保持现有签名和类型。
- C2 Callers：无新增跨模块接口，保持PeerExecution::txn/range、permit及AdmissionGate公开内部边界；读侧ReadCallerLifetime仅只读参照，不泛化成新框架。
- 本任务统一接口说明：无新增跨模块接口，保持PeerExecution::txn/range、permit及AdmissionGate公开内部边界；读侧ReadCallerLifetime仅只读参照，不泛化成新框架。
- 测试消费者/写集：
- `server/tests/unit/peer.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/peer/execution.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。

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

- V1：C1/P1→拟新增server/tests/unit/peer/execution.rs::test_write_batch_unrelated_completion；cargo test --locked -p server --lib test_write_batch_；正常完成不使另一实际批次取消。
- V2：C1/C2/P2→拟新增test_write_batch_member_cancel/test_write_batch_last_member；标准watch/oneshot状态转换证实本批剔除/终结、无关排队取消不影响。
- V3：C2/P3→真实并发写/close路径保留deadline/permit/重入；`cargo test --locked -p server --test server test_concurrent_txn_pipelined`（现有用例在server/tests/server.rs，不在lib target）；静态核对RevisionReject换号最多3次未改。该集成文件在本任务仅执行既有用例，无编辑权限。
- V4：C1～C2/P1～P3 → 实际文件/符号与Allowed逐项对照、LSP引用与依赖owner审查、父任务三AC逐项覆盖。若测试filter无匹配必须停止定位/补足，不把0 tests当通过；禁止为过门禁运行旧Proxy注入全量套件。所有新命令/场景输出回Evidence。

## Required Evidence

- 修改：peer/execution.rs及新增镜像peer/execution.rs测试；CallerLifetime::complete、bind/clear_write_batch_cancellations为私有实现，无新增跨模块API。
- V1/V2：cargo test --locked -p server --lib test_write_batch_，3 passed/184 filtered，artifact://136，覆盖正常/无关完成、成员剔除及最后成员终止。
- V3：真实test_concurrent_txn_pipelined，1 passed/10 filtered，artifact://133；MAX_REVISION_REPLACEMENTS=3、permit/close重入及原deadline保持；未修改只读集成文件。
- V4：LSP引用均在执行模块；主模型阅读寿命/批次关联与实际输出后验收。cargo fmt检查通过，无新依赖/注释/注入，按本任务旧TSO网络机制运行，端口切换归后续WP-A。
- Contract deviation：none。003前置已验收，004收尾也已完成，G1代码owner暂停等待新reviewer。

## Stop Conditions

- Spec/ADR/Task/项目不变量冲突、输入指纹语义失效、前置postconditions未建立或实际调用者超出Allowed。
- 保证取消、deadline、结果确定性、完整身份/地址或资源实际join必须引入未批准语义/权限。
- 不能用允许的真实路径/纯状态方法证明新增行为；测试必须注入/mock才能运行时，上报具体覆盖缺口，不暗自放宽验证。
- 任一Ask First触发；停止写入、保留已有变更并交主模型决定，不自行重做上游设计。
