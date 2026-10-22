# Task Contract：TASK-004 统一控制面模型和codec

## Status

COMPLETED

修订号：R4。2026-10-22 CodeContracts完成全部控制面/心跳/TSO模型与codec、unary绝对期限及完整心跳生产，主模型核验三AC；无用interval_bounds已删除，后续005编译通过。待G1新reviewer审核。

## Task

- ID：TASK-004
- Source：[父任务](../tasks/todo.md)，`TASK-004：统一控制面模型和codec`（以ID唯一定位，父任务标题正文为准）。
- Result：统一控制面模型和codec；仅履行父任务三项有效AC，不扩展功能。

## Authority Sources

- Repository policy：项目根`AGENTS.md`；[错误约定](../../../conventions/error-handling.md)、[测试规范](../../../conventions/testing.md)、[委派约定](../../../conventions/delegation.md)、[系统不变量](../../../architecture/invariants.md)。用户命令转换/Client/Node新归属覆盖旧白名单的具体归属，正确性不变量保持。
- ADR：[ADR-062](../docs/adr/ADR-062-command-codec-and-domain-ownership.md), [ADR-063](../docs/adr/ADR-063-client-channels-and-lifecycle.md)；已接受R1。
- Spec：[本轮批准规范](../spec/server-scheduler-boundaries.md)，S1/S2、I2～I5；接口准确签名/字段以所引I节为唯一正本。
- Depends on：TASK-003。执行前读取前置Contract Required Evidence并核实实际postconditions；没有证据则DRAFT，不自行实现前置任务。
- Input Revisions（本次读取后内容指纹；相关语义变化时退回DRAFT并更新）：
- Spec R1：`spec/server-scheduler-boundaries.md`；SHA256 `0ef385acb394201e860a53a50ca94eefa2415219bba4bbec4b44a3141eac0407`。
- Plan R4：`tasks/plan.md`；SHA256 `5b6e8630fdc87c86732bc1aad8ae4b2ef3f17eb06eb6a0be50638014c5ef3e29`。
- Task R4：`tasks/todo.md`；SHA256 `35c06d4df826ad5c09c3e48406b5f832351c21de8df9498f8a4fd069d785a9de`。
- ADR-062 R1：`docs/adr/ADR-062-command-codec-and-domain-ownership.md`；SHA256 `53fc377ec77eda93eba48c3a176884be06a8d7e0e72b8ad54068d192af84a07c`。
- ADR-063 R1：`docs/adr/ADR-063-client-channels-and-lifecycle.md`；SHA256 `57f3e800a67f6b88e44de9fc06aafdc7e47151b964f291bc16faef1225025e8c`。
- 源码核验基线：2026-10-22，主模型通过read/LSP核对下列现有文件/符号；拟新增接口已在Spec冻结。前置任务会修改源码，READY前须重读这些落点并记录实际差异，不能照搬旧行号。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-004/AC-01 | C1 / P1 | V1；V4 |
| TASK-004/AC-02 | C2 / P2 | V2；V4 |
| TASK-004/AC-03 | C3 / P3 | V3；V4 |

## Change Targets

### C1：领域与codec

- File：`server/src/command.rs`（修改）；`server/src/command/control.rs`（拟新增）；`server/src/command/heartbeat.rs`（拟新增）；`server/src/command/revision.rs`（拟新增）；`server/src/command/codec.rs`（修改003创建文件）；`server/src/command/codec/control.rs`（拟新增）；`server/src/command/codec/heartbeat.rs`（拟新增）；`server/src/command/codec/revision.rs`（拟新增）。
- Type / Structure / Function / Method：Spec I2/I3/I4的领域结构、ControlDecodeError/RemoteRejection、encode/decode各具体RPC（拟新增/迁移）。
- Current Behavior：模型/编码/校验在scheduler，心跳有两套。
- Target Behavior：统一真实类型与codec，解码错误不返回scheduler::Error；保留所有响应关联和区间校验。
- Interface：见Interfaces C1；I2～I4具体命名/参数/输出；端口helper由006负责。

### C2：Client unary消费者

- File：`server/src/scheduler.rs`（修改）；`server/src/scheduler/tso.rs`（修改）；`server/src/bootstrap.rs`（修改）；`server/src/peer/execution.rs`（仅将TsoRange类型消费迁到command，保留网络与批次行为）。
- Type / Structure / Function / Method：Client::connect/get_members/alloc_id/put_store/bootstrap/get_region/get_region_by_id/get_all_stores、Error、envelope/discovery_cluster/decode_store/decode_route/validate_*。
- Current Behavior：unary隐式启动budget，codec在网络层。
- Target Behavior：按I5固定发现与原deadline，删除重复codec/DTO与生产is_bootstrapped，调用command；TsoClient网络运行机制此时保持至006。
- Interface：见Interfaces C2；I5 unary target；bootstrap对应await/参数迁移，尚不接身份分支。

### C3：心跳事实生产与旧镜像

- File：`server/src/peer.rs`（修改）；`server/src/node.rs`（修改）；`server/src/server.rs`（修改并删除镜像转换）；`server/src/context.rs`（仅删除迁移后无消费者的RegionMeta::interval_bounds）。
- Type / Structure / Function / Method：HeartbeatSnapshot/HeartbeatPeer/HeartbeatProgress/Epoch/Inputs（重复定义删除）；Peer/NodeStorage::heartbeat_snapshot；region_heartbeat_input及无用RegionMeta::interval_bounds删除。
- Current Behavior：Server补范围再转网络模型。
- Target Behavior：Peer直接生产I3含静态范围的模型；现有Server心跳loop直接传command值，网络owner整链由007切换。
- Interface：见Interfaces C3；I3生产者返回值；当前loop功能不降级。

## Preconditions

- 任务1正式设计已由新的StageDesignGateReview对R1明确AGREE；三ADR已接受、Spec/Plan/Todo已批准。本次任务2审查不是代码验收。
- 前置任务TASK-003的实际接口/postconditions已经由主模型验收后才启动本任务；未满足不能添加兼容shim或偷偷越权补前置实现。
- 受信部署与客户端业务形状矩阵按系统不变量；不能新增本任务未授权的重复validation。修改导出符号前LSP references必须覆盖全部实际调用方。

## Postconditions

- P1：C1/C2覆盖I2～I4列明的全部已使用RPC请求/结果转换，count/ID/路由覆盖/成员顺序/重复Store/TSO区间/ACK校验不遗漏。
- P2：C1/C2的decoder只返回command定义的typed错误，Client保留网络来源并按原期限调用，不产生command→scheduler/context/peer依赖环。
- P3：C3让Peer直接返回含真实范围、成员、F和日志index的同一command心跳模型，Server重复DTO转换删除，现有心跳功能不以空实现替代。

## Owns

- 纯模型/codec及调用接口迁移、显式unary期限。
- 只拥有Change Targets和下面列明测试的修改；私有helper/局部实现自由，新增helper必须在Evidence列出。

## Does Not Own

- 把Client::run伪实现、替换TSO网络循环、心跳owner或改身份文件。
- 不改其他契约的权威输入/AC/状态，不改历史Stage；主模型负责上游变更批准和治理索引。

## Invariants

- Spec S1/S2、I2～I5及所引ADR：事实/codec/transport/消费owner分离；command无上层依赖，Node/Peer无具体Scheduler实现，Client不持Node。
- 系统不变量：revision只来自Scheduler，取消废号合法；无旧peek/本地号fallback；完整AppliedView/读屏障、真实membership身份与地址、admission/permit、未知写不重放保持。
- 错误约定：真实运行错误类型化并保留可得来源；数据路径端口诊断按Spec I4，不可借此将生命周期全转字符串；内部不变量仍fail-fast。
- Spec S5：stop先关闭接纳/结清revision，再停Raft等数据TaskSet；不得用abort冒充排空。

## Interfaces

- Consumes：上述Spec节和前置任务提供的确切类型/行为；不以Contract发明新模型。
- Produces：C1～C3与P1～P3；目标签名/字段取所引Spec I节，未变化者保持现有签名。
- C1 Changes：I2～I4具体命名/参数/输出；端口helper由006负责；未变对象明确保持现有签名和类型。
- C1 Callers：所有数据结构/codec按Spec I2～I4；unary按I5，Client::run生命周期出口留007。禁止把原TsoClient简单从command重导出。现有scheduler test_support通过connect的async发现调整，具体网络worker此时不变。
- C2 Changes：I5 unary target；bootstrap对应await/参数迁移，尚不接身份分支；未变对象明确保持现有签名和类型。
- C2 Callers：所有数据结构/codec按Spec I2～I4；unary按I5，Client::run生命周期出口留007。禁止把原TsoClient简单从command重导出。现有scheduler test_support通过connect的async发现调整，具体网络worker此时不变。
- C3 Changes：I3生产者返回值；当前loop功能不降级；未变对象明确保持现有签名和类型。
- C3 Callers：所有数据结构/codec按Spec I2～I4；unary按I5，Client::run生命周期出口留007。禁止把原TsoClient简单从command重导出。现有scheduler test_support通过connect的async发现调整，具体网络worker此时不变。
- 本任务统一接口说明：所有数据结构/codec按Spec I2～I4；unary按I5，Client::run生命周期出口留007。禁止把原TsoClient简单从command重导出。现有scheduler test_support通过connect的async发现调整，具体网络worker此时不变。
- 测试消费者/写集：
- `server/tests/unit/scheduler.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/scheduler/test_support.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/bootstrap.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/server.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/node.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/peer.rs::test_peer_heartbeat_snapshot_matches_raft_state`：仅将原HeartbeatPeer/快照断言迁到command::RegionHeartbeat/PeerIdentity，保持真实Raft事实断言。
- `server/tests/unit/command/codec/control.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/command/codec/heartbeat.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/command/codec/revision.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。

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

- V1：C1/C2/P1→cargo test --locked -p server --lib command::；表I2所有RPC count/ID/route范围/重复Store/Bootstrap排序及heartbeat/TSO边界，拟新增test_control_decode/test_heartbeat_decode/test_revision_decode。
- V2：C1/C2/P2→检查decoder返回ControlDecodeError且Client保留typed source；真实Scheduler GetMembers/AllocId/PutStore/Bootstrap/GetRegion/GetAllStores正常链路。
- V3：C3/P3→cargo test --locked -p server --lib test_heartbeat_snapshot（新增/迁移筛选需--list确认），实际Raft快照含真实成员/范围/F且Server无镜像转换；编译所有受影响调用方。
- V4：C1～C3/P1～P3 → 实际文件/符号与Allowed逐项对照、LSP引用与依赖owner审查、父任务三AC逐项覆盖。若测试filter无匹配必须停止定位/补足，不把0 tests当通过；禁止为过门禁运行旧Proxy注入全量套件。所有新命令/场景输出回Evidence。

## Required Evidence

- 修改：command模型与三codec、scheduler/TSO、bootstrap、Peer/Node/Server及对应镜像测试；获批execution TsoRange消费、peer快照用例和无用context::interval_bounds删除均已完成。
- V1：command::为13 passed/171 filtered，artifact://94。V2：真实bootstrap_multi_peer_roundtrip、region_heartbeat_full_state_is_accepted_and_recorded及client_connect_retries_until_scheduler_listens各1 passed，artifact://96/98/104。
- V3：test_heartbeat_snapshot为2 passed/182 filtered（artifact://101）；真实Peer心跳快照1 passed/183 filtered（artifact://106）。V4：LSP/调用方迁移与command无反向依赖核对，主模型读Client发现/错误、领域模型与TSO输出，三AC验收。
- 删除无消费者interval_bounds前LSP仅返回声明；005检查点编译覆盖该收尾。未新增抑制属性，沿用command模块原有allow；未使用根重导出的编译warning仍保留。迁移原注释按规保留。
- Contract deviation：按已批准的精确写集补齐两个消费者及无用旧helper删除；技术接口、AC和运行行为无偏离。

## Stop Conditions

- Spec/ADR/Task/项目不变量冲突、输入指纹语义失效、前置postconditions未建立或实际调用者超出Allowed。
- 保证取消、deadline、结果确定性、完整身份/地址或资源实际join必须引入未批准语义/权限。
- 不能用允许的真实路径/纯状态方法证明新增行为；测试必须注入/mock才能运行时，上报具体覆盖缺口，不暗自放宽验证。
- 任一Ask First触发；停止写入、保留已有变更并交主模型决定，不自行重做上游设计。
