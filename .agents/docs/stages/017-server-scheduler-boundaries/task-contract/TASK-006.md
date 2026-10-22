# Task Contract：TASK-006 切换revision请求响应端口

## Status

COMPLETED

修订号：R4，消费Spec R2/ADR-065。2026-10-22 WP-A在008联合检查点完成，主模型分别验收006三AC；端口/取消/期限/关闭与真实路径通过，G2待新reviewer。

## Task

- ID：TASK-006
- Source：[父任务](../tasks/todo.md)，`TASK-006：切换revision请求响应端口`（以ID唯一定位，父任务标题正文为准）。
- Result：切换revision请求响应端口；仅履行父任务三项有效AC，不扩展功能。

## Authority Sources

- Repository policy：项目根`AGENTS.md`；[错误约定](../../../conventions/error-handling.md)、[测试规范](../../../conventions/testing.md)、[委派约定](../../../conventions/delegation.md)、[系统不变量](../../../architecture/invariants.md)。用户命令转换/Client/Node新归属覆盖旧白名单的具体归属，正确性不变量保持。
- ADR：[ADR-063](../docs/adr/ADR-063-client-channels-and-lifecycle.md)；已接受R1。
- Spec：[本轮批准规范](../spec/server-scheduler-boundaries.md)，S4、I4～I7；接口准确签名/字段以所引I节为唯一正本。
- Depends on：TASK-004、TASK-005实际验收，加WP-A三契约共同授权与冻结Spec输入；包内006→007→008是编辑顺序，不要求包内前项先COMPLETED。
- Input Revisions（本次读取后内容指纹；相关语义变化时退回DRAFT并更新）：
- Spec R2：`spec/server-scheduler-boundaries.md`；接口与AC不变，S5按用户批准的[ADR-065 R1](../docs/adr/ADR-065-openraft-constructor-failure-boundary.md)限定库内构造失败tick；主模型复核后共同READY，不重复hash核验。
- Plan R4：`tasks/plan.md`；SHA256 `5b6e8630fdc87c86732bc1aad8ae4b2ef3f17eb06eb6a0be50638014c5ef3e29`。
- Task R4：`tasks/todo.md`；SHA256 `35c06d4df826ad5c09c3e48406b5f832351c21de8df9498f8a4fd069d785a9de`。
- ADR-063 R1：`docs/adr/ADR-063-client-channels-and-lifecycle.md`；SHA256 `57f3e800a67f6b88e44de9fc06aafdc7e47151b964f291bc16faef1225025e8c`。
- 源码核验基线：2026-10-22，主模型通过read/LSP核对下列现有文件/符号；拟新增接口已在Spec冻结。前置任务会修改源码，READY前须重读这些落点并记录实际差异，不能照搬旧行号。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-006/AC-01 | C2/C3 / P1 | V1；V4 |
| TASK-006/AC-02 | C1/C2 / P2 | V2；V4 |
| TASK-006/AC-03 | C1/C2/C3 / P3 | V3；V4 |

## Change Targets

### C1：端口及TSO worker

- File：`server/src/command.rs`（修改）；`server/src/command/revision.rs`（修改004创建文件）；`server/src/scheduler.rs`（修改）；`server/src/scheduler/tso.rs`（修改并移除旧网络出口）。
- Type / Structure / Function / Method：RevisionRequest/RevisionFailure/TsoRange、allocate_revision/peek_revision（拟新增）；TsoClient/TsoShared删除；StreamExchange安全机制迁移。
- Current Behavior：调用future直接持网络exchange。
- Target Behavior：标准有界端口桥接取消/原deadline；Client内独占流；端口错误不压平生命周期source。
- Interface：见Interfaces C1；I4消息/helper，I5最终run消费receiver；流不导出。

### C2：Peer与Node注入链

- File：`server/src/peer.rs`（修改）；`server/src/peer/execution.rs`（修改）；`server/src/node.rs`（修改）；`server/src/bootstrap/node.rs`（修改）；`server/src/bootstrap.rs`（修改）；`server/src/server.rs`（修改）。
- Type / Structure / Function / Method：Peer::new、PeerExecution::new、WriteCoordinator::enqueue、run_write_queue/run_write_batch/allocate_write_batch、ReadCoordinator::enqueue/run_read_queue/process_read_batch；NodeStorage::new/start/assemble_peer；bootstrap_node/assemble/run。
- Current Behavior：Node保存TsoClient，各执行参数为具体网络句柄。
- Target Behavior：按I6/I7原子切换sender/receiver，Node长期无revision字段；全部生命周期/调用者保持可接线。
- Interface：见Interfaces C2；I4/I6/I7目标；006～008同一集成owner分步编辑，最终整链验收，无stub。

### C3：真实共享fixture

- File：`server/src/node.rs`（仅本C修改test_support::TsoFixture及其函数）。
- Type / Structure / Function / Method：test_support::TsoFixture/client/close/Drop/tso_fixture。
- Current Behavior：fixture返回TsoClient，连接发现旧签名。
- Target Behavior：改返回sender，fixture拥有真实Client worker与stop/join，close等待结束不伪造成功。
- Interface：见Interfaces C3；fixture::client(&self)->mpsc::Sender<RevisionRequest>；其余测试helper内部签名同步。

## Preconditions

- 任务1正式设计已由新的StageDesignGateReview对R1明确AGREE；三ADR已接受、Spec/Plan/Todo已批准。本次任务2审查不是代码验收。
- WP-A启动前TASK-004/005实际postconditions须验收，三份契约同时门禁、同一owner消费冻结Spec接口；007/008的包内编辑结果不冒充已完成前置，至008整链检查点后逐份验收。
- 受信部署与客户端业务形状矩阵按系统不变量；不能新增本任务未授权的重复validation。修改导出符号前LSP references必须覆盖全部实际调用方。

## Postconditions

- P1：C2/C3把生产Node/Peer及列明fixtures改为中立sender，Node长期不保存revision客户端或sender，具体TsoClient出口移除。
- P2：C1/C2中入队/排队/RPC/退避/reply共享调用方原deadline；过期或取消的未发送请求不发RPC，在途取消丢整条流且下一响应不串配。
- P3：C1～C3在WP-A最终整链中关闭receiver并结清所有reply，TSO不受心跳ACK阻塞，已admission未知业务写不被重放；真实fixture负责stop/join。

## Owns

- revision端口、TSO网络worker、注入与fixture迁移。
- 只拥有Change Targets和下面列明测试的修改；私有helper/局部实现自由，新增helper必须在Evidence列出。

## Does Not Own

- 心跳状态机策略（007）、Server统一停止策略（008）、身份格式（009）；禁止fake response/no-op worker。
- 不改其他契约的权威输入/AC/状态，不改历史Stage；主模型负责上游变更批准和治理索引。

## Invariants

- Spec S4、I4～I7及所引ADR：事实/codec/transport/消费owner分离；command无上层依赖，Node/Peer无具体Scheduler实现，Client不持Node。
- 系统不变量：revision只来自Scheduler，取消废号合法；无旧peek/本地号fallback；完整AppliedView/读屏障、真实membership身份与地址、admission/permit、未知写不重放保持。
- 错误约定：真实运行错误类型化并保留可得来源；数据路径端口诊断按Spec I4，不可借此将生命周期全转字符串；内部不变量仍fail-fast。
- Spec S5：stop先关闭接纳/结清revision，再停Raft等数据TaskSet；不得用abort冒充排空。

## Interfaces

- Consumes：上述Spec节和前置任务提供的确切类型/行为；不以Contract发明新模型。
- Produces：C1～C3与P1～P3；目标签名/字段取所引Spec I节，未变化者保持现有签名。
- C1 Changes：I4消息/helper，I5最终run消费receiver；流不导出；未变对象明确保持现有签名和类型。
- C1 Callers：所有跨模块目标按Spec I4～I7；PeerExecution内部携带TsoClient参数整体替换为sender，调用方不得继续隐藏旧客户端。Client run与HB由007完成整链，生命周期008完成；不能用空HB worker/假的run让006独立编译后宣布交付。共同集成时以冻结消息为输入，三份契约各自责任不扩权。
- C2 Changes：I4/I6/I7目标；006～008同一集成owner分步编辑，最终整链验收，无stub；未变对象明确保持现有签名和类型。
- C2 Callers：所有跨模块目标按Spec I4～I7；PeerExecution内部携带TsoClient参数整体替换为sender，调用方不得继续隐藏旧客户端。Client run与HB由007完成整链，生命周期008完成；不能用空HB worker/假的run让006独立编译后宣布交付。共同集成时以冻结消息为输入，三份契约各自责任不扩权。
- C3 Changes：fixture::client(&self)->mpsc::Sender<RevisionRequest>；其余测试helper内部签名同步；未变对象明确保持现有签名和类型。
- C3 Callers：所有跨模块目标按Spec I4～I7；PeerExecution内部携带TsoClient参数整体替换为sender，调用方不得继续隐藏旧客户端。Client run与HB由007完成整链，生命周期008完成；不能用空HB worker/假的run让006独立编译后宣布交付。共同集成时以冻结消息为输入，三份契约各自责任不扩权。
- 本任务统一接口说明：所有跨模块目标按Spec I4～I7；PeerExecution内部携带TsoClient参数整体替换为sender，调用方不得继续隐藏旧客户端。Client run与HB由007完成整链，生命周期008完成；不能用空HB worker/假的run让006独立编译后宣布交付。共同集成时以冻结消息为输入，三份契约各自责任不扩权。
- 测试消费者/写集：
- `server/tests/unit/node.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/peer.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/raft.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/scheduler.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/server.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/bootstrap.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/context.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/node/router.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/server/cluster.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/server/raft.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/server/snapshot_replication.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/service/kv.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/command/revision.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/scheduler/tso.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。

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

- V1：C2/C3/P1→逐一LSP references检查TsoClient构造器/fixture及列明测试消费者；生产Node/Peer不导入scheduler，Node长期无revision字段。
- V2：C1/P2→拟新增tests/unit/scheduler/tso.rs::test_revision_cancel_discards_stream、test_revision_original_deadline和command/revision.rs::test_revision_queue_expiry；cargo test --locked -p server --lib test_revision_；真实TSO正常allocate/peek，取消后下一请求不串配，纯channel排队/过期验证。
- V3：C1～C3/P3→标准channel关闭/在途reply关闭与Client stop，拟新增test_revision_close_settles_replies；全部等待明确结束，未知业务写仍由Peer分类。在008结束的WP-A联合检查点运行真实整链，006/007/008各自AC证据独立回写后共同分别验收；006此前不得单独COMPLETED。
- V4：C1～C3/P1～P3 → 实际文件/符号与Allowed逐项对照、LSP引用与依赖owner审查、父任务三AC逐项覆盖。若测试filter无匹配必须停止定位/补足，不把0 tests当通过；禁止为过门禁运行旧Proxy注入全量套件。所有新命令/场景输出回Evidence。

## Required Evidence

- 修改：command revision端口/helper，scheduler TSO worker，Peer/Node/start装配及全部列明fixture消费者；旧TsoClient出口删除，Node长期不持revision/具体Client。
- V2：test_revision_为6 passed（artifact://312），覆盖原期限、排队过期、取消丢流及关闭；V3：补充真实Peek停止结清test_stop_settles_revision为1 passed（artifact://315）。312最后零匹配不计通过，已由315补足。
- V1/V4：主模型LSP代理覆盖Node.start24、Node.new11、Peer.new11、RevisionRequest46、allocate10、peek4等引用；子环境无LSP设备，未虚称子agent查询。Node/Peer生产无scheduler依赖，类型与实际消费者已核对。
- WP-A联合构建成功（artifact://304），真实N=1/N=3/公开Server CAS路径通过；stop先结清revision再Node数据排空。主模型阅读端口、TSO worker、Node字段与停止路径后验收三AC。
- Contract deviation：仅消费用户批准的Spec S5 R2/ADR-065库边界；项目任务完成义务不变，无新增依赖或兼容旧出口。

## Stop Conditions

- Spec/ADR/Task/项目不变量冲突、输入指纹语义失效、前置postconditions未建立或实际调用者超出Allowed。
- 保证取消、deadline、结果确定性、完整身份/地址或资源实际join必须引入未批准语义/权限。
- 不能用允许的真实路径/纯状态方法证明新增行为；测试必须注入/mock才能运行时，上报具体覆盖缺口，不暗自放宽验证。
- 任一Ask First触发；停止写入、保留已有变更并交主模型决定，不自行重做上游设计。
