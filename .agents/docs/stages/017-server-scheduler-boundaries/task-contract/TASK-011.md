# Task Contract：TASK-011 清理服务依赖与反向工具引用

## Status

COMPLETED

修订号：R4。2026-10-23 RecoveryIntegration完成生产依赖/标准地址/反向工具清理及无消费者Proxy删除，主模型核验三AC；恢复/关闭行为保留，待最终R-G3整链审查。

## Task

- ID：TASK-011
- Source：[父任务](../tasks/todo.md)，`TASK-011：清理服务依赖与反向工具引用`（以ID唯一定位，父任务标题正文为准）。
- Result：清理服务依赖与反向工具引用；仅履行父任务三项有效AC，不扩展功能。

## Authority Sources

- Repository policy：项目根`AGENTS.md`；[错误约定](../../../conventions/error-handling.md)、[测试规范](../../../conventions/testing.md)、[委派约定](../../../conventions/delegation.md)、[系统不变量](../../../architecture/invariants.md)。用户命令转换/Client/Node新归属覆盖旧白名单的具体归属，正确性不变量保持。
- ADR：[ADR-063](../docs/adr/ADR-063-client-channels-and-lifecycle.md)；已接受R1。
- Spec：[本轮批准规范](../spec/server-scheduler-boundaries.md)，S7、I5/I7；接口准确签名/字段以所引I节为唯一正本。
- Depends on：TASK-010。执行前读取前置Contract Required Evidence并核实实际postconditions；没有证据则DRAFT，不自行实现前置任务。
- Input Revisions（本次读取后内容指纹；相关语义变化时退回DRAFT并更新）：
- Spec R2：`spec/server-scheduler-boundaries.md`；冻结接口/AC不变，既有生命周期依赖消费[ADR-065 R1](../docs/adr/ADR-065-openraft-constructor-failure-boundary.md)的库边界；无需重复hash核验。
- Plan R4：`tasks/plan.md`；SHA256 `5b6e8630fdc87c86732bc1aad8ae4b2ef3f17eb06eb6a0be50638014c5ef3e29`。
- Task R4：`tasks/todo.md`；SHA256 `35c06d4df826ad5c09c3e48406b5f832351c21de8df9498f8a4fd069d785a9de`。
- ADR-063 R1：`docs/adr/ADR-063-client-channels-and-lifecycle.md`；SHA256 `57f3e800a67f6b88e44de9fc06aafdc7e47151b964f291bc16faef1225025e8c`。
- 源码核验基线：2026-10-22，主模型通过read/LSP核对下列现有文件/符号；拟新增接口已在Spec冻结。前置任务会修改源码，READY前须重读这些落点并记录实际差异，不能照搬旧行号。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-011/AC-01 | C1 / P1 | V1；V4 |
| TASK-011/AC-02 | C2 / P2 | V2；V4 |
| TASK-011/AC-03 | C2 / P3 | V3；V4 |

## Change Targets

### C1：Cargo与地址

- File：`server/Cargo.toml`（修改依赖分组）；`Cargo.lock`（仅工具更新实际依赖变化）；`server/src/server.rs`（修改残留地址使用）；`server/src/bootstrap.rs`（修改）；`server/src/scheduler.rs`（修改）。
- Type / Structure / Function / Method：dependencies/dev-dependencies scheduler；CanonicalAddress各使用/advertised_client_address/advertised_peer_address/bind_*及网络校验。
- Current Behavior：server生产链接独立scheduler服务crate，bootstrap引用server工具。
- Target Behavior：标准SocketAddrV4，scheduler只dev依赖；地址换算由装配入口，bootstrap无server引用，IPv4/原实际地址不变。
- Interface：见Interfaces C1；Spec I5/I7，已迁移目标签名保持，不新建共享包装。

### C2：相关测试导入

- File：`server/tests/unit/scheduler.rs`（修改）；`server/tests/unit/server.rs`（修改）；`server/tests/unit/bootstrap.rs`（修改）；`server/tests/unit/scheduler/test_support.rs`（修改）。
- Type / Structure / Function / Method：地址构造/Client测试与真实Scheduler harness。
- Current Behavior：部分通过CanonicalAddress或旧server工具。
- Target Behavior：用标准地址；真实服务harness仍走dev-dependency；无compat alias。
- Interface：见Interfaces C2；测试调用目标按I5/I7；非地址行为不变。

## Preconditions

- 任务1正式设计已由新的StageDesignGateReview对R1明确AGREE；三ADR已接受、Spec/Plan/Todo已批准。本次任务2审查不是代码验收。
- 前置任务TASK-010的实际接口/postconditions已经由主模型验收后才启动本任务；未满足不能添加兼容shim或偷偷越权补前置实现。
- 受信部署与客户端业务形状矩阵按系统不变量；不能新增本任务未授权的重复validation。修改导出符号前LSP references必须覆盖全部实际调用方。

## Postconditions

- P1：C1使server生产依赖图不含独立scheduler服务crate，真实Scheduler harness仍通过dev-dependency可用，无第三方版本顺手变动。
- P2：C1/C2保持IPv4校验、首次port0真实通告、恢复原实际端口及双bind先于任何远端副作用，不扩展到新地址格式。
- P3：C1/C2移除bootstrap→server工具反向引用和旧地址/网络/转换alias，目标接口维持010已验收语义，无双实现残留。

## Owns

- 仅依赖/地址工具残留清理。
- 只拥有Change Targets和下面列明测试的修改；私有helper/局部实现自由，新增helper必须在Evidence列出。

## Does Not Own

- 扩展地址格式/协议/网络重试或重做已验收恢复语义。
- 不改其他契约的权威输入/AC/状态，不改历史Stage；主模型负责上游变更批准和治理索引。

## Invariants

- Spec S7、I5/I7及所引ADR：事实/codec/transport/消费owner分离；command无上层依赖，Node/Peer无具体Scheduler实现，Client不持Node。
- 系统不变量：revision只来自Scheduler，取消废号合法；无旧peek/本地号fallback；完整AppliedView/读屏障、真实membership身份与地址、admission/permit、未知写不重放保持。
- 错误约定：真实运行错误类型化并保留可得来源；数据路径端口诊断按Spec I4，不可借此将生命周期全转字符串；内部不变量仍fail-fast。
- Spec S5：stop先关闭接纳/结清revision，再停Raft等数据TaskSet；不得用abort冒充排空。

## Interfaces

- Consumes：上述Spec节和前置任务提供的确切类型/行为；不以Contract发明新模型。
- Produces：C1～C2与P1～P3；目标签名/字段取所引Spec I节，未变化者保持现有签名。
- C1 Changes：Spec I5/I7，已迁移目标签名保持，不新建共享包装；未变对象明确保持现有签名和类型。
- C1 Callers：不改Config对外schema、IPv6支持、scheduler crate公开API；Cargo.lock仅实际依赖图自然变化，不用手工改第三方版本。若010已完成生产地址迁移，本任务验证并删除残留而不改已有目标签名。
- C2 Changes：测试调用目标按I5/I7；非地址行为不变；未变对象明确保持现有签名和类型。
- C2 Callers：不改Config对外schema、IPv6支持、scheduler crate公开API；Cargo.lock仅实际依赖图自然变化，不用手工改第三方版本。若010已完成生产地址迁移，本任务验证并删除残留而不改已有目标签名。
- 本任务统一接口说明：不改Config对外schema、IPv6支持、scheduler crate公开API；Cargo.lock仅实际依赖图自然变化，不用手工改第三方版本。若010已完成生产地址迁移，本任务验证并删除残留而不改已有目标签名。
- 测试消费者/写集：
- `server/tests/unit/scheduler.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/server.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/bootstrap.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/scheduler/test_support.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。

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

- V1：C1/P1→cargo tree -p server --edges normal --depth 1 无独立scheduler服务crate；dev harness仍能构建并连接真实Scheduler。
- V2：C1/C2/P2→真实IPv4初始port0、恢复原端口、bind冲突先于远端副作用；cargo test --locked -p server --lib test_start_dynamic_peer_port（若现名不同先--list定位并报告，不缩断言）。
- V3：C1/C2/P3→LSP references核对CanonicalAddress旧引用清零、bootstrap无server导入、无TsoClient/旧流/转换别名；cargo build --locked -p server --bin server。
- V4：C1～C2/P1～P3 → 实际文件/符号与Allowed逐项对照、LSP引用与依赖owner审查、父任务三AC逐项覆盖。若测试filter无匹配必须停止定位/补足，不把0 tests当通过；禁止为过门禁运行旧Proxy注入全量套件。所有新命令/场景输出回Evidence。

## Required Evidence

- 修改server/Cargo.toml将scheduler移dev-dependencies，bootstrap/server改SocketAddrV4并删旧advertised工具和反向import，test_support删无消费者Proxy/State/注入方法；未手改Cargo.lock或第三方版本。
- V1：cargo tree -p server --edges normal --depth 1无独立scheduler生产边，真实测试harness仍构建可用。主模型阅读Cargo分组及bootstrap实际标准地址入口核对。
- V2：动态peer端口1 passed（artifact://429）、恢复/冲突6 passed（431）、公开N1固定/port0恢复2 passed（433）；N3原地址保持沿013证据392，未无谓重跑。
- V3/V4：server二进制build成功（435）；主模型LSP删除前CanonicalAddress67处仅所列两server文件，两个旧工具各3处，均已迁移/删除，bootstrap无server依赖、无旧alias/shim。独立scheduler自身合法类型保持。
- Contract deviation：none；无新增注释/依赖/抑制属性。保留尚未消费的既有出口warning，不将警告压制当实现完成。

## Stop Conditions

- Spec/ADR/Task/项目不变量冲突、输入指纹语义失效、前置postconditions未建立或实际调用者超出Allowed。
- 保证取消、deadline、结果确定性、完整身份/地址或资源实际join必须引入未批准语义/权限。
- 不能用允许的真实路径/纯状态方法证明新增行为；测试必须注入/mock才能运行时，上报具体覆盖缺口，不暗自放宽验证。
- 任一Ask First触发；停止写入、保留已有变更并交主模型决定，不自行重做上游设计。
