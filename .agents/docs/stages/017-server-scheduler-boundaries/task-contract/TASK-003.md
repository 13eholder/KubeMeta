# Task Contract：TASK-003 迁移执行错误和KV转换

## Status

COMPLETED

修订号：R4。2026-10-22 CodeContracts完成ExecutionError与KV codec真实迁移；主模型验收三AC，旧错误出口/convert路径删除，纯codec与真实Kv/follower路径通过。R-G1包审查待G1整体完成。

## Task

- ID：TASK-003
- Source：[父任务](../tasks/todo.md)，`TASK-003：迁移执行错误和KV转换`（以ID唯一定位，父任务标题正文为准）。
- Result：迁移执行错误和KV转换；仅履行父任务三项有效AC，不扩展功能。

## Authority Sources

- Repository policy：项目根`AGENTS.md`；[错误约定](../../../conventions/error-handling.md)、[测试规范](../../../conventions/testing.md)、[委派约定](../../../conventions/delegation.md)、[系统不变量](../../../architecture/invariants.md)。用户命令转换/Client/Node新归属覆盖旧白名单的具体归属，正确性不变量保持。
- ADR：[ADR-062](../docs/adr/ADR-062-command-codec-and-domain-ownership.md)；已接受R1。
- Spec：[本轮批准规范](../spec/server-scheduler-boundaries.md)，S1/I1；接口准确签名/字段以所引I节为唯一正本。
- Depends on：TASK-002。执行前读取前置Contract Required Evidence并核实实际postconditions；没有证据则DRAFT，不自行实现前置任务。
- Input Revisions（本次读取后内容指纹；相关语义变化时退回DRAFT并更新）：
- Spec R1：`spec/server-scheduler-boundaries.md`；SHA256 `0ef385acb394201e860a53a50ca94eefa2415219bba4bbec4b44a3141eac0407`。
- Plan R4：`tasks/plan.md`；SHA256 `5b6e8630fdc87c86732bc1aad8ae4b2ef3f17eb06eb6a0be50638014c5ef3e29`。
- Task R4：`tasks/todo.md`；SHA256 `35c06d4df826ad5c09c3e48406b5f832351c21de8df9498f8a4fd069d785a9de`。
- ADR-062 R1：`docs/adr/ADR-062-command-codec-and-domain-ownership.md`；SHA256 `53fc377ec77eda93eba48c3a176884be06a8d7e0e72b8ad54068d192af84a07c`。
- 源码核验基线：2026-10-22，主模型通过read/LSP核对下列现有文件/符号；拟新增接口已在Spec冻结。前置任务会修改源码，READY前须重读这些落点并记录实际差异，不能照搬旧行号。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-003/AC-01 | C1 / P1 | V1；V4 |
| TASK-003/AC-02 | C2 / P2 | V2；V4 |
| TASK-003/AC-03 | C3 / P3 | V3；V4 |

## Change Targets

### C1：command定义与codec

- File：`server/src/command.rs`（修改）；`server/src/command/error.rs`（拟新增）；`server/src/command/codec.rs`（拟新增）；`server/src/command/codec/kv.rs`（拟新增）。
- Type / Structure / Function / Method：ExecutionError/OutcomeUnknownCause/UnavailablePath（拟新增）；command_meta、execution_error、response_header、result_meta、range/cas_response/error、TryFrom impl（拟迁移）。
- Current Behavior：类型在peer，转换在service及其convert。
- Target Behavior：按Spec I1真实迁移，取显式身份/范围值不读StoreMeta；纯codec无网络、保留语义。
- Interface：见Interfaces C1；全部目标签名见Spec I1，helper可私有，旧名称出口删除。

### C2：执行消费者

- File：`server/src/peer.rs`（修改并删除旧错误定义）；`server/src/peer/execution.rs`（修改）；`server/src/node.rs`（修改）；`server/src/node/router.rs`（修改）；`server/tests/unit/context.rs`（仅迁移test_region_mismatch的PeerError引用与类型断言）。
- Type / Structure / Function / Method：PeerError/OutcomeUnknownCause定义（删除）；Peer/NodeStorage/Router的txn/range/resolve；client_write_error。
- Current Behavior：返回peer::PeerError，service依赖peer。
- Target Behavior：统一返回command::ExecutionError，OpenRaft归约仍Peer；门禁不移动。
- Interface：见Interfaces C2；只替换错误类型；相关参数/门禁/执行顺序保持。

### C3：service及旧文件

- File：`server/src/service.rs`（修改）；`server/src/service/kv.rs`（修改）；`server/src/service/kv/convert.rs`（删除，转换迁入command）。
- Type / Structure / Function / Method：command_meta/peer_error/响应编码（迁走）；Kv::range/compare_and_mutate；convert文件删除。
- Current Behavior：service直接解析并构造native业务字段。
- Target Behavior：仅取真实上下文、调用command、派发Node、包tonic Response；旧实现/别名消失。
- Interface：见Interfaces C3；Kv trait wire签名无变化；command调用按I1。

## Preconditions

- 任务1正式设计已由新的StageDesignGateReview对R1明确AGREE；三ADR已接受、Spec/Plan/Todo已批准。本次任务2审查不是代码验收。
- 前置任务TASK-002的实际接口/postconditions已经由主模型验收后才启动本任务；未满足不能添加兼容shim或偷偷越权补前置实现。
- 受信部署与客户端业务形状矩阵按系统不变量；不能新增本任务未授权的重复validation。修改导出符号前LSP references必须覆盖全部实际调用方。

## Postconditions

- P1：C1～C3使ExecutionError真实定义与KV codec位于command，旧PeerError出口/别名及旧convert文件消失，command不引用peer/context/service。
- P2：C1/C2保持原验证顺序、四类CAS结果、Range count/more与absence、真实范围诊断和未知写结果分类，门禁仍由Router/Peer执行。
- P3：C2/C3的生产与测试消费者均使用新出口，纯转换边界和真实Kv执行链分别有行为证据，service只取上下文/派发/包装tonic。

## Owns

- ExecutionError及KV codec原子迁移、必要编译调用方。
- 只拥有Change Targets和下面列明测试的修改；私有helper/局部实现自由，新增helper必须在Evidence列出。

## Does Not Own

- 控制面网络、revision通道、生命周期重设计或清理无关MVCC/Raft。
- 不改其他契约的权威输入/AC/状态，不改历史Stage；主模型负责上游变更批准和治理索引。

## Invariants

- Spec S1/I1及所引ADR：事实/codec/transport/消费owner分离；command无上层依赖，Node/Peer无具体Scheduler实现，Client不持Node。
- 系统不变量：revision只来自Scheduler，取消废号合法；无旧peek/本地号fallback；完整AppliedView/读屏障、真实membership身份与地址、admission/permit、未知写不重放保持。
- 错误约定：真实运行错误类型化并保留可得来源；数据路径端口诊断按Spec I4，不可借此将生命周期全转字符串；内部不变量仍fail-fast。
- Spec S5：stop先关闭接纳/结清revision，再停Raft等数据TaskSet；不得用abort冒充排空。

## Interfaces

- Consumes：上述Spec节和前置任务提供的确切类型/行为；不以Contract发明新模型。
- Produces：C1～C3与P1～P3；目标签名/字段取所引Spec I节，未变化者保持现有签名。
- C1 Changes：全部目标签名见Spec I1，helper可私有，旧名称出口删除；未变对象明确保持现有签名和类型。
- C1 Callers：生产签名与字段以I1为准；service不保留PeerError re-export；所有tests/unit/service.rs、service/kv.rs、service/kv/convert.rs、peer.rs、node.rs、node/router.rs引用同步。
- C2 Changes：只替换错误类型；相关参数/门禁/执行顺序保持；未变对象明确保持现有签名和类型。
- C2 Callers：生产签名与字段以I1为准；service不保留PeerError re-export；所有tests/unit/service.rs、service/kv.rs、service/kv/convert.rs、peer.rs、node.rs、node/router.rs引用同步。
- C3 Changes：Kv trait wire签名无变化；command调用按I1；未变对象明确保持现有签名和类型。
- C3 Callers：生产签名与字段以I1为准；service不保留PeerError re-export；所有tests/unit/service.rs、service/kv.rs、service/kv/convert.rs、peer.rs、node.rs、node/router.rs引用同步。
- 本任务统一接口说明：生产签名与字段以I1为准；service不保留PeerError re-export；所有tests/unit/service.rs、service/kv.rs、service/kv/convert.rs、peer.rs、node.rs、node/router.rs引用同步。
- 测试消费者/写集：
- `server/tests/unit/service.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/service/kv.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/service/kv/convert.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/peer.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/node.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/node/router.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/context.rs::test_region_mismatch`：仅将已发现的旧peer错误引用迁到command::ExecutionError，不改变上下文/范围门禁或其他测试行为。
- `server/tests/unit/command/error.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/command/codec/kv.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。

## Allowed

- 修改C1～C3明列文件/符号，以及上列测试；新增目标文件必须经现有模块根登记，测试镜像路径沿用规范。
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

- V1：C1～C3/P1→LSP references逐个导出符号迁移，检查旧PeerError/peer_error和旧convert文件不再作为生产出口；command无反向依赖。
- V2：C1/C2/P2→cargo test --locked -p server --lib command::；拟新增test_kv_codec_roundtrip/test_execution_error_kinds（测试真实输入输出，不比较复制字段wiring），验证四CAS分支、错误确定性及缺失/边界。
- V3：C2/C3/P3→cargo test --locked -p server --lib test_kv_create_update_delete 与 test_follower_rpc_validation_precedes_not_leader；真实Kv创建/更新/读取/删除、follower与验证顺序，允许集合排除Proxy注入。
- V4：C1～C3/P1～P3 → 实际文件/符号与Allowed逐项对照、LSP引用与依赖owner审查、父任务三AC逐项覆盖。若测试filter无匹配必须停止定位/补足，不把0 tests当通过；禁止为过门禁运行旧Proxy注入全量套件。所有新命令/场景输出回Evidence。

## Required Evidence

- 修改：command根及新增error/codec/codec/kv，peer/execution/node/router，service/kv及镜像测试；context::test_region_mismatch按批准最小迁移。旧service/kv/convert.rs与PeerError定义/别名无残留。
- V1/V4：迁移前LSP artifact://75；迁移后ExecutionError/command_meta/execution_error引用覆盖消费者；主模型读新领域错误、纯codec和service真实上下文调用，command无上层反向依赖。新unused_imports抑制已移除，迁移注释原文保留。
- V2：cargo test --locked -p server --lib command::，10 passed/179 filtered，artifact://81。V3：test_kv_create_update_delete与test_follower_rpc_validation_precedes_not_leader各1 passed/188 filtered，真实执行链通过。002前置已验收，003三AC完成。
- Contract deviation：主模型批准补齐context.rs::test_region_mismatch既有错误消费者的最小迁移写集，代码引用完整迁移，技术接口/AC不变。
- 上游假设修正：原合同漏列context单元测试中的PeerError消费；由执行者在编辑前报告并补齐，不新增上下文生产修改权限。

## Stop Conditions

- Spec/ADR/Task/项目不变量冲突、输入指纹语义失效、前置postconditions未建立或实际调用者超出Allowed。
- 保证取消、deadline、结果确定性、完整身份/地址或资源实际join必须引入未批准语义/权限。
- 不能用允许的真实路径/纯状态方法证明新增行为；测试必须注入/mock才能运行时，上报具体覆盖缺口，不暗自放宽验证。
- 任一Ask First触发；停止写入、保留已有变更并交主模型决定，不自行重做上游设计。
