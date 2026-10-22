# Task Contract：TASK-008 统一启动监督与停止

## Status

COMPLETED

修订号：R4，消费Spec R2/ADR-065。WP-A联合检查点完成，主模型分别验收启动取消、begin_stop/stop、driver/reply/TaskSet/peer关闭顺序及真实错误来源，三AC通过，待G2新reviewer。

## Task

- ID：TASK-008
- Source：[父任务](../tasks/todo.md)，`TASK-008：统一启动监督与停止`（以ID唯一定位，父任务标题正文为准）。
- Result：统一启动监督与停止；仅履行父任务三项有效AC，不扩展功能。

## Authority Sources

- Repository policy：项目根`AGENTS.md`；[错误约定](../../../conventions/error-handling.md)、[测试规范](../../../conventions/testing.md)、[委派约定](../../../conventions/delegation.md)、[系统不变量](../../../architecture/invariants.md)。用户命令转换/Client/Node新归属覆盖旧白名单的具体归属，正确性不变量保持。
- ADR：[ADR-063](../docs/adr/ADR-063-client-channels-and-lifecycle.md)；已接受R1。
- Spec：[本轮批准规范](../spec/server-scheduler-boundaries.md)，S5、I5～I7；接口准确签名/字段以所引I节为唯一正本。
- Depends on：WP-A共同外部前置TASK-004、TASK-005实际验收；本任务消费006/007包内编辑结果，不要求其先COMPLETED；三份共同授权、按008终点整链验证后分别验收。
- Input Revisions（本次读取后内容指纹；相关语义变化时退回DRAFT并更新）：
- Spec R2：`spec/server-scheduler-boundaries.md`；S5消费用户批准的[ADR-065 R1](../docs/adr/ADR-065-openraft-constructor-failure-boundary.md)：未返回Raft的构造失败tick只记录上游取消，不虚称已join；项目任务仍真实收尾，复核共同READY。
- Plan R4：`tasks/plan.md`；SHA256 `5b6e8630fdc87c86732bc1aad8ae4b2ef3f17eb06eb6a0be50638014c5ef3e29`。
- Task R4：`tasks/todo.md`；SHA256 `35c06d4df826ad5c09c3e48406b5f832351c21de8df9498f8a4fd069d785a9de`。
- ADR-063 R1：`docs/adr/ADR-063-client-channels-and-lifecycle.md`；SHA256 `57f3e800a67f6b88e44de9fc06aafdc7e47151b964f291bc16faef1225025e8c`。
- 源码核验基线：2026-10-22，主模型通过read/LSP核对下列现有文件/符号；拟新增接口已在Spec冻结。前置任务会修改源码，READY前须重读这些落点并记录实际差异，不能照搬旧行号。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-008/AC-01 | C1/C2 / P1 | V1；V4 |
| TASK-008/AC-02 | C2/C3 / P2 | V2；V4 |
| TASK-008/AC-03 | C1/C2/C3 / P3 | V3；V4 |

## Change Targets

### C1：Node接纳与清理

- File：`server/src/node.rs`（修改006/007接线后的生命周期）。
- Type / Structure / Function / Method：begin_stop（拟新增）、start、stop、finish_stop、NodeStartError/NodeStopError。
- Current Behavior：stopping.swap同时充当接纳/重复stop标识。
- Target Behavior：begin_stop后仍实际stop；安全创建转移边界取消，Router持有部分组；数据TaskSet稳定归零。
- Interface：见Interfaces C1；I6；begin_stop同步幂等，stop/finish_stop原签名保持。

### C2：Server完整监督

- File：`server/src/server.rs`（修改）；`server/src/bootstrap.rs`（修改）；`server/src/bootstrap/node.rs`（修改）。
- Type / Structure / Function / Method：Server::run、RunFailure/ExitEvent、finalize_stop、heartbeat_exit/peer_exit、assemble/bootstrap_node。
- Current Behavior：启动前半段无shutdown监督，心跳panic跳收尾。
- Target Behavior：从入口监督取消/已启动listener，保留资源owner、typed运行失败，按Spec S5 join/排空；primary/cleanup都报告。
- Interface：见Interfaces C2；I7外部签名不变，内部协作stop参数；实际阻塞工作不得丢完成凭证。

### C3：Client停止

- File：`server/src/scheduler.rs`（修改007创建的run）；`server/src/scheduler/heartbeat.rs`（修改007创建文件）；`server/src/scheduler/tso.rs`（修改006/007工作结果）。
- Type / Structure / Function / Method：Client::run及其stop/join（拟新增的运行实现）。
- Current Behavior：旧流由Server取消，TSO未受节点统一生命周期管理。
- Target Behavior：stop关闭receiver并结清reply、等所有子任务真实结束，所有提前退出可见。
- Interface：见Interfaces C3；I5；不依赖sender自然drop；不改变已admission结果。

## Preconditions

- 任务1正式设计已由新的StageDesignGateReview对R1明确AGREE；三ADR已接受、Spec/Plan/Todo已批准。本次任务2审查不是代码验收。
- WP-A外部前置004/005实际验收、三契约同时READY，由同一owner完成006/007计划内编辑再进入本任务；禁止把其包内中间代码标为已验收输入。Spec接口已固定，本任务完成后运行整链并分别核验三份AC。
- 受信部署与客户端业务形状矩阵按系统不变量；不能新增本任务未授权的重复validation。修改导出符号前LSP references必须覆盖全部实际调用方。

## Postconditions

- P1：C1/C2保证预就绪shutdown不产生新远端动作，启动中取消在安全资源转移边界生效，所有已创建/暂存Peer与阻塞工作有实际owner和完成凭证。
- P2：C2/C3保证真实通信/Node失败返回保真RunError且primary/cleanup均可报告，提前退出可观察，全部长驻任务显式stop/join，无detached worker。
- P3：C1～C3保证begin_stop后stop仍实际执行，revision reply先结清再停Raft等数据回执，TaskSet单消费者归零、peer listener最后关闭；WP-A三份各AC证据齐全后才分别COMPLETED。

## Owns

- 全生命周期监督和关闭顺序收口。
- 只拥有Change Targets和下面列明测试的修改；私有helper/局部实现自由，新增helper必须在Evidence列出。
- Client::run由007建立，本任务只在同一owner的后续顺序编辑中完成stop/join，不能另起写者与007并发；WP-A共同验收不合并或豁免各契约AC。

## Does Not Own

- 改变TaskSet通用实现、OpenRaft worker语义、用abort代排空、放宽未知结果。
- 不改其他契约的权威输入/AC/状态，不改历史Stage；主模型负责上游变更批准和治理索引。

## Invariants

- Spec S5、I5～I7及所引ADR：事实/codec/transport/消费owner分离；command无上层依赖，Node/Peer无具体Scheduler实现，Client不持Node。
- 系统不变量：revision只来自Scheduler，取消废号合法；无旧peek/本地号fallback；完整AppliedView/读屏障、真实membership身份与地址、admission/permit、未知写不重放保持。
- 错误约定：真实运行错误类型化并保留可得来源；数据路径端口诊断按Spec I4，不可借此将生命周期全转字符串；内部不变量仍fail-fast。
- Spec S5：stop先关闭接纳/结清revision，再停Raft等数据TaskSet；不得用abort冒充排空。

## Interfaces

- Consumes：上述Spec节和前置任务提供的确切类型/行为；不以Contract发明新模型。
- Produces：C1～C3与P1～P3；目标签名/字段取所引Spec I节，未变化者保持现有签名。
- C1 Changes：I6；begin_stop同步幂等，stop/finish_stop原签名保持；未变对象明确保持现有签名和类型。
- C1 Callers：全部接口按I5～I7；TaskSet::next_completed/wait/close_external_producers只读保持，server::raft PeerServer的现有into_parts生命周期出口保持（无需修改其RPC）。Node的清理状态字段是私有实现选择，但必须满足S5不早退。
- C2 Changes：I7外部签名不变，内部协作stop参数；实际阻塞工作不得丢完成凭证；未变对象明确保持现有签名和类型。
- C2 Callers：全部接口按I5～I7；TaskSet::next_completed/wait/close_external_producers只读保持，server::raft PeerServer的现有into_parts生命周期出口保持（无需修改其RPC）。Node的清理状态字段是私有实现选择，但必须满足S5不早退。
- C3 Changes：I5；不依赖sender自然drop；不改变已admission结果；未变对象明确保持现有签名和类型。
- C3 Callers：全部接口按I5～I7；TaskSet::next_completed/wait/close_external_producers只读保持，server::raft PeerServer的现有into_parts生命周期出口保持（无需修改其RPC）。Node的清理状态字段是私有实现选择，但必须满足S5不早退。
- 本任务统一接口说明：全部接口按I5～I7；TaskSet::next_completed/wait/close_external_producers只读保持，server::raft PeerServer的现有into_parts生命周期出口保持（无需修改其RPC）。Node的清理状态字段是私有实现选择，但必须满足S5不早退。
- 测试消费者/写集：
- `server/tests/unit/node.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/server.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/scheduler/heartbeat.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/scheduler/tso.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/server.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。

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

- V1：C1/C2/P1→拟新增test_start_cancel_resource_owner/test_precompleted_shutdown；cargo test --locked -p server --lib test_start_cancel 与 test_precompleted_shutdown；真实可取消启动无后续副作用，已创建组归owner。
- V2：C2/C3/P2→真实配置/允许I/O错误、driver标准channel提前关闭，检查RunError保留原source并统一stop/join；原heartbeat panic期待删除，不以panic文案作合同。
- V3：C1～C3/P3→拟新增test_begin_stop_then_stop/test_stop_settles_revision；真实启动/正常关闭观察端口释放、reply结束、TaskSet单消费者归零、peer最后停止；静态核对阻塞完成凭证。
- V4：C1～C3/P1～P3 → 实际文件/符号与Allowed逐项对照、LSP引用与依赖owner审查、父任务三AC逐项覆盖。若测试filter无匹配必须停止定位/补足，不把0 tests当通过；禁止为过门禁运行旧Proxy注入全量套件。所有新命令/场景输出回Evidence。

## Required Evidence

- 修改：Node生命周期、Server入口/监督/统一finalize_stop及Client子任务收尾，迁移列明fixture/真实服务测试，无通用TaskSet/OpenRaft修改。
- V1：test_start_cancel_keeps_created_groups_for_stop与test_precompleted_shutdown_has_no_scheduler_side_effects各1过（artifact://312）；V2：真实Scheduler关闭返回typed RunError并收尾，1过（325）。
- V3：begin_stop_then_stop_after_start_failure1过（312），stop_settles_revision1过（315）；TaskSet单消费者/排空（310）、peer_server_shutdown（283）及真实公开服务/CAS（301）通过。构建server/scheduler二进制成功（304）。
- V4：主模型阅读Server创建future保留owner、Node分别的stopping/stop_complete、workers join/reply结清后Node.stop/peer最后关闭，primary/cleanup保留；LSP代理调用者已覆盖，零匹配filter已补正并明确不计通过。
- Contract deviation：按用户已接受ADR-065明确Raft::new失败tick仅有上游取消、无join凭证；不虚称库任务已退出。项目自有driver/TaskSet/成功Raft资源仍显式收尾，未做掉电/kill。

## Stop Conditions

- Spec/ADR/Task/项目不变量冲突、输入指纹语义失效、前置postconditions未建立或实际调用者超出Allowed。
- 保证取消、deadline、结果确定性、完整身份/地址或资源实际join必须引入未批准语义/权限。
- 不能用允许的真实路径/纯状态方法证明新增行为；测试必须注入/mock才能运行时，上报具体覆盖缺口，不暗自放宽验证。
- 任一Ask First触发；停止写入、保留已有变更并交主模型决定，不自行重做上游设计。
