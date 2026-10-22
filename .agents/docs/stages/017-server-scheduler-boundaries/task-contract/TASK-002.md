# Task Contract：TASK-002 恢复UnrepresentableRange协议

## Status

COMPLETED

修订号：R4。2026-10-22 CodeContracts完成实现与验证，主模型阅读新codec/Go分类/proto及真实RPC断言后验收三AC。包级R-G1审查仍待G1整体完成。

## Task

- ID：TASK-002
- Source：[父任务](../tasks/todo.md)，`TASK-002：恢复UnrepresentableRange协议`（以ID唯一定位，父任务标题正文为准）。
- Result：恢复UnrepresentableRange协议；仅履行父任务三项有效AC，不扩展功能。

## Authority Sources

- Repository policy：项目根`AGENTS.md`；[错误约定](../../../conventions/error-handling.md)、[测试规范](../../../conventions/testing.md)、[委派约定](../../../conventions/delegation.md)、[系统不变量](../../../architecture/invariants.md)。用户命令转换/Client/Node新归属覆盖旧白名单的具体归属，正确性不变量保持。
- ADR：[ADR-062](../docs/adr/ADR-062-command-codec-and-domain-ownership.md)；已接受R1。
- Spec：[本轮批准规范](../spec/server-scheduler-boundaries.md)，S1/I1；接口准确签名/字段以所引I节为唯一正本。
- Depends on：TASK-001。执行前读取前置Contract Required Evidence并核实实际postconditions；没有证据则DRAFT，不自行实现前置任务。
- Input Revisions（本次读取后内容指纹；相关语义变化时退回DRAFT并更新）：
- Spec R1：`spec/server-scheduler-boundaries.md`；SHA256 `0ef385acb394201e860a53a50ca94eefa2415219bba4bbec4b44a3141eac0407`。
- Plan R4：`tasks/plan.md`；SHA256 `5b6e8630fdc87c86732bc1aad8ae4b2ef3f17eb06eb6a0be50638014c5ef3e29`。
- Task R4：`tasks/todo.md`；SHA256 `35c06d4df826ad5c09c3e48406b5f832351c21de8df9498f8a4fd069d785a9de`。
- ADR-062 R1：`docs/adr/ADR-062-command-codec-and-domain-ownership.md`；SHA256 `53fc377ec77eda93eba48c3a176884be06a8d7e0e72b8ad54068d192af84a07c`。
- 源码核验基线：2026-10-22，主模型通过read/LSP核对下列现有文件/符号；拟新增接口已在Spec冻结。前置任务会修改源码，READY前须重读这些落点并记录实际差异，不能照搬旧行号。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-002/AC-01 | C1 / P1 | V1；V4 |
| TASK-002/AC-02 | C2 / P2 | V2；V4 |
| TASK-002/AC-03 | C3 / P3 | V3；V4 |

## Change Targets

### C1：native协议与Rust拒绝

- File：`protos/kubemeta/error.proto`（修改）；`server/src/service/kv/convert.rs`（修改）。
- Type / Structure / Function / Method：Error.kind；RangeCommand::try_from(native::RangeRequest)。
- Current Behavior：RangeError经to_string压为InvalidRequest；oneof无领域变体。
- Target Behavior：增加编号16空消息并按枚举保留领域拒绝；结构错误仍InvalidRequest。
- Interface：见Interfaces C1；Spec S1与ADR062 D3的消息/类别；现有TryFrom签名不变。

### C2：Go消费者与生成入口

- File：`client/go/internal/compat/errors.go`（修改）；`client/go/internal/compat/results.go`（修改必要消费分支）；`client/go/api/kubemeta/error.pb.go`（由生成器更新，禁止手改）。
- Type / Structure / Function / Method：ClassifyError、MapError、DecodeRangeResponse、DecodeCasResponse；生成文件经工具更新。
- Current Behavior：未知类别走default，当前无领域拒绝分支。
- Target Behavior：读ReadOnly/RetryNone，写不相容Unknown/RetryNone，公开InvalidArgument；结果解码保持错误无payload检查。
- Interface：见Interfaces C2；Go公开函数签名无变化；生成Error新增变体。

### C3：行为测试

- File：`server/tests/unit/service/kv/convert.rs`（修改）；`server/tests/unit/service/kv.rs`（修改）；`client/go/internal/compat/errors_test.go`（修改）；`client/go/internal/compat/results_test.go`（修改）；`server/tests/server.rs`（仅修改test_server_shape_rejections的跨资源领域拒绝断言）。
- Type / Structure / Function / Method：test_range_unrepresentable、test_kv_range_error_kinds、TestErrorDecisionClassify/Map、TestDecodeRangeResponse/CasResponse；test_server_shape_rejections跨资源部分。
- Current Behavior：部分range测试固定InvalidRequest文案。
- Target Behavior：改测独立类型、未知类别保守、错误无execution/result；删除受影响文案分类断言。
- Interface：见Interfaces C3；生产调用者接口不变。

## Preconditions

- 任务1正式设计已由新的StageDesignGateReview对R1明确AGREE；三ADR已接受、Spec/Plan/Todo已批准。本次任务2审查不是代码验收。
- 前置任务TASK-001的实际接口/postconditions已经由主模型验收后才启动本任务；未满足不能添加兼容shim或偷偷越权补前置实现。
- 受信部署与客户端业务形状矩阵按系统不变量；不能新增本任务未授权的重复validation。修改导出符号前LSP references必须覆盖全部实际调用方。

## Postconditions

- P1：C1把单资源正规化失败编码为编号16的独立领域拒绝，必需字段/oneof等结构错误仍为InvalidRequest，既有编号不复用。
- P2：C2对该类别读返回ReadOnly/RetryNone，写不相容返回Unknown/RetryNone，公开映射InvalidArgument；未知类别仍保守，不按文本分类。
- P3：C1～C3由既有生成器得到一致Rust/Go协议消费，真实错误响应为gRPC OK且无execution/result，分类测试不固定诊断措辞。

## Owns

- 本任务领域拒绝端到端schema/映射/消费。
- 只拥有Change Targets和下面列明测试的修改；私有helper/局部实现自由，新增helper必须在Evidence列出。

## Does Not Own

- 移动其他codec或重做Go路由/重试、改不变量、手改生成物。
- 不改其他契约的权威输入/AC/状态，不改历史Stage；主模型负责上游变更批准和治理索引。

## Invariants

- Spec S1/I1及所引ADR：事实/codec/transport/消费owner分离；command无上层依赖，Node/Peer无具体Scheduler实现，Client不持Node。
- 系统不变量：revision只来自Scheduler，取消废号合法；无旧peek/本地号fallback；完整AppliedView/读屏障、真实membership身份与地址、admission/permit、未知写不重放保持。
- 错误约定：真实运行错误类型化并保留可得来源；数据路径端口诊断按Spec I4，不可借此将生命周期全转字符串；内部不变量仍fail-fast。
- Spec S5：stop先关闭接纳/结清revision，再停Raft等数据TaskSet；不得用abort冒充排空。

## Interfaces

- Consumes：上述Spec节和前置任务提供的确切类型/行为；不以Contract发明新模型。
- Produces：C1～C3与P1～P3；目标签名/字段取所引Spec I节，未变化者保持现有签名。
- C1 Changes：Spec S1与ADR062 D3的消息/类别；现有TryFrom签名不变；未变对象明确保持现有签名和类型。
- C1 Callers：消费Spec S1/I1；proto新增16，Rust TryFrom和Go分类函数现有签名不变；crates/kubemeta-proto/build.rs只读运行，禁止手工写Rust OUT_DIR生成代码。generate.sh允许生成api/kubemeta/error.pb.go及确实受schema影响的其他native生成文件，变化清单必须报告，不手改。
- C2 Changes：Go公开函数签名无变化；生成Error新增变体；未变对象明确保持现有签名和类型。
- C2 Callers：消费Spec S1/I1；proto新增16，Rust TryFrom和Go分类函数现有签名不变；crates/kubemeta-proto/build.rs只读运行，禁止手工写Rust OUT_DIR生成代码。generate.sh允许生成api/kubemeta/error.pb.go及确实受schema影响的其他native生成文件，变化清单必须报告，不手改。
- C3 Changes：生产调用者接口不变；未变对象明确保持现有签名和类型。
- C3 Callers：消费Spec S1/I1；proto新增16，Rust TryFrom和Go分类函数现有签名不变；crates/kubemeta-proto/build.rs只读运行，禁止手工写Rust OUT_DIR生成代码。generate.sh允许生成api/kubemeta/error.pb.go及确实受schema影响的其他native生成文件，变化清单必须报告，不手改。
- 本任务统一接口说明：消费Spec S1/I1；proto新增16，Rust TryFrom和Go分类函数现有签名不变；crates/kubemeta-proto/build.rs只读运行，禁止手工写Rust OUT_DIR生成代码。generate.sh允许生成api/kubemeta/error.pb.go及确实受schema影响的其他native生成文件，变化清单必须报告，不手改。
- 测试消费者/写集：
- `server/tests/unit/service/kv/convert.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/service/kv.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `client/go/internal/compat/errors_test.go`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `client/go/internal/compat/results_test.go`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/server.rs::test_server_shape_rejections`：只更新跨资源范围的独立错误类型断言，移除其InvalidRequest文案固定断言，保留execution/result absent及所有其他业务断言；不扩生产或无关测试权限。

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

- V1：C1/P1→cargo test --locked -p server --lib test_range_unrepresentable；原生Range跨资源返回独立变体16，缺字段仍InvalidRequest。
- V2：C2/P2→工作目录client/go执行 go test ./internal/compat -run "TestErrorDecision(Classify|Map)|TestDecode(Range|Cas)Response"；按Spec类别/确定性断言，不匹配诊断文本。
- V3：C1～C3/P3→bash client/go/generate.sh，cargo build --locked -p server；`cargo test --locked -p server --test server test_server_shape_rejections`经真实gRPC检查领域拒绝、gRPC OK和execution/result absent，确认生成来源/编号无复用。
- V4：C1～C3/P1～P3 → 实际文件/符号与Allowed逐项对照、LSP引用与依赖owner审查、父任务三AC逐项覆盖。若测试filter无匹配必须停止定位/补足，不把0 tests当通过；禁止为过门禁运行旧Proxy注入全量套件。所有新命令/场景输出回Evidence。

## Required Evidence

- 修改：error.proto、Rust kv/convert.rs、Go compat/errors.go及生成error.pb.go、四份原有单元测试和集成test_server_shape_rejections跨资源断言。Go results.go复用原逻辑，无无效改动。
- V1：cargo test --locked -p server --lib test_range_unrepresentable，1 passed/192 filtered，artifact://65。V2：Go四个匹配顶层分类/映射/解码测试全部通过，artifact://58。
- V3：现有generate.sh生成成功，cargo build --locked -p server成功；真实gRPC test_server_shape_rejections为1 passed/10 filtered，独立类型且无execution/result。V4：Go references覆盖消费点；Rust LSP无结果，以源码搜索和成功构建补足并明确限度。主模型核对编号16、分类/映射和真实RPC断言，002三AC验收；001已完成。
- Contract deviation：主模型批准将现有真实RPC用例server/tests/server.rs::test_server_shape_rejections的跨资源部分加入C3写集，以消除合同漏列消费者；接口/行为/AC不变，不新增测试框架。
- 上游假设修正：原合同遗漏该真实RPC用例仍固定InvalidRequest的断言；执行者在编辑前报告，现已按精确符号补齐授权。

## Stop Conditions

- Spec/ADR/Task/项目不变量冲突、输入指纹语义失效、前置postconditions未建立或实际调用者超出Allowed。
- 保证取消、deadline、结果确定性、完整身份/地址或资源实际join必须引入未批准语义/权限。
- 不能用允许的真实路径/纯状态方法证明新增行为；测试必须注入/mock才能运行时，上报具体覆盖缺口，不暗自放宽验证。
- 任一Ask First触发；停止写入、保留已有变更并交主模型决定，不自行重做上游设计。
