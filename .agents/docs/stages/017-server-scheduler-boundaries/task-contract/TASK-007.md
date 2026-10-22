# Task Contract：TASK-007 切换心跳生产消费及ACK门禁

## Status

COMPLETED

修订号：R4，消费Spec R2/ADR-065。WP-A整链完成，主模型验收完整watch/身份ACK/就绪门禁及原期限；退避被普通更新提前结束的缺陷已修并留回归，三AC验收，待G2审查。

## Task

- ID：TASK-007
- Source：[父任务](../tasks/todo.md)，`TASK-007：切换心跳生产消费及ACK门禁`（以ID唯一定位，父任务标题正文为准）。
- Result：切换心跳生产消费及ACK门禁；仅履行父任务三项有效AC，不扩展功能。

## Authority Sources

- Repository policy：项目根`AGENTS.md`；[错误约定](../../../conventions/error-handling.md)、[测试规范](../../../conventions/testing.md)、[委派约定](../../../conventions/delegation.md)、[系统不变量](../../../architecture/invariants.md)。用户命令转换/Client/Node新归属覆盖旧白名单的具体归属，正确性不变量保持。
- ADR：[ADR-063](../docs/adr/ADR-063-client-channels-and-lifecycle.md)；已接受R1。
- Spec：[本轮批准规范](../spec/server-scheduler-boundaries.md)，S3、I3/I5～I7；接口准确签名/字段以所引I节为唯一正本。
- Depends on：WP-A共同外部前置TASK-004、TASK-005实际验收；消费006的包内编辑结果与冻结Spec，不以006先COMPLETED作为启动门禁。三份同一owner共同授权，008整链后分别验收。
- Input Revisions（本次读取后内容指纹；相关语义变化时退回DRAFT并更新）：
- Spec R2：`spec/server-scheduler-boundaries.md`；S5按用户批准的[ADR-065 R1](../docs/adr/ADR-065-openraft-constructor-failure-boundary.md)明确库边界，Client/Node直接拥有的任务仍须真实join；接口/AC不变，复核共同READY。
- Plan R4：`tasks/plan.md`；SHA256 `5b6e8630fdc87c86732bc1aad8ae4b2ef3f17eb06eb6a0be50638014c5ef3e29`。
- Task R4：`tasks/todo.md`；SHA256 `35c06d4df826ad5c09c3e48406b5f832351c21de8df9498f8a4fd069d785a9de`。
- ADR-063 R1：`docs/adr/ADR-063-client-channels-and-lifecycle.md`；SHA256 `57f3e800a67f6b88e44de9fc06aafdc7e47151b964f291bc16faef1225025e8c`。
- 源码核验基线：2026-10-22，主模型通过read/LSP核对下列现有文件/符号；拟新增接口已在Spec冻结。前置任务会修改源码，READY前须重读这些落点并记录实际差异，不能照搬旧行号。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-007/AC-01 | C1 / P1 | V1；V4 |
| TASK-007/AC-02 | C2 / P2 | V2；V4 |
| TASK-007/AC-03 | C3 / P3 | V3；V4 |

## Change Targets

### C1：Node生产者

- File：`server/src/node.rs`（修改）；`server/src/peer.rs`（修改）。
- Type / Structure / Function / Method：NodeStorage::observe（拟新增）、check_raft_groups、heartbeat_snapshot；Peer::heartbeat_snapshot。
- Current Behavior：Server拉取，网络loop兼健康检查。
- Target Behavior：本地独立观察发布完整Pending/Active/generation，角色撤销可见，不等待网络。
- Interface：见Interfaces C1；I3/I6 observe签名；既有采集返回command模型。

### C2：Client心跳与driver

- File：`server/src/scheduler.rs`（修改）；`server/src/scheduler/heartbeat.rs`（拟新增）；`server/src/scheduler/tso.rs`（修改006工作结果以接入driver）。
- Type / Structure / Function / Method：Client::run、ClientRunError/ControlPlaneReadiness（拟新增）；HeartbeatConfig从server迁入；RegionHeartbeatStream出口删除。
- Current Behavior：流暴露，Server维护失败计数/ACK/重连。
- Target Behavior：按S2/S3拥有独立worker，单在途，当前值先消费、角色代际丢流、普通更新不重置期限；保留原通信边界。
- Interface：见Interfaces C2；I5完整run与readiness出口；C1通过watch输入不反向持Node。

### C3：Server门禁装配

- File：`server/src/server.rs`（修改并删除旧心跳loop）；`server/src/bootstrap.rs`（修改）。
- Type / Structure / Function / Method：store_heartbeat_loop/region_heartbeat_loop/guarded_by_leadership/wait_for_region_change/listener_gate_open（旧实现删除）；Server::run/AssembledNode。
- Current Behavior：Server维护网络状态及无代际bool ready。
- Target Behavior：start成功后监督Node observe与Client run，listen前核对readiness/current identities，状态无await窗口。
- Interface：见Interfaces C3；I5/I7；外部Server API不变。

## Preconditions

- 任务1正式设计已由新的StageDesignGateReview对R1明确AGREE；三ADR已接受、Spec/Plan/Todo已批准。本次任务2审查不是代码验收。
- WP-A外部前置004/005已实际验收，三份一起核验READY；同一owner已经完成006计划内编辑，再进行本契约编辑。006此时仍可未验收，不允许伪填其COMPLETED；008在本契约建立run之后完成stop/join。
- 受信部署与客户端业务形状矩阵按系统不变量；不能新增本任务未授权的重复validation。修改导出符号前LSP references必须覆盖全部实际调用方。

## Postconditions

- P1：C1/C2使Node仅发布完整领域watch且独立检查本地健康，Client不持Node，全部register前只能Pending，follower/unknown撤销状态可被消费。
- P2：C2/C3使代际变化取消旧流，普通进度不重置期限；Server只在readiness身份与最新Active一致时listen，发送成功/旧ACK/陈旧门禁均不开放leader监听。
- P3：C1～C3在008结束的WP-A检查点证明报告周期/失败边界保持、driver在start成功后启动且异常关闭可观察；所有长驻任务最终被stop/join。

## Owns

- 领域心跳生产、Client心跳机制及带身份门禁整链。
- 只拥有Change Targets和下面列明测试的修改；私有helper/局部实现自由，新增helper必须在Evidence列出。
- WP-A中本任务建立Client::run及心跳调用，008只在同一owner后续编辑完成stop/join集成；交叠文件禁止并行写，不能在008检查点前宣布本任务独立完成。

## Does Not Own

- 变更Raft选举/成员或添加周期关监听；任意容量探测；生命周期最终收尾归008。
- 不改其他契约的权威输入/AC/状态，不改历史Stage；主模型负责上游变更批准和治理索引。

## Invariants

- Spec S3、I3/I5～I7及所引ADR：事实/codec/transport/消费owner分离；command无上层依赖，Node/Peer无具体Scheduler实现，Client不持Node。
- 系统不变量：revision只来自Scheduler，取消废号合法；无旧peek/本地号fallback；完整AppliedView/读屏障、真实membership身份与地址、admission/permit、未知写不重放保持。
- 错误约定：真实运行错误类型化并保留可得来源；数据路径端口诊断按Spec I4，不可借此将生命周期全转字符串；内部不变量仍fail-fast。
- Spec S5：stop先关闭接纳/结清revision，再停Raft等数据TaskSet；不得用abort冒充排空。

## Interfaces

- Consumes：上述Spec节和前置任务提供的确切类型/行为；不以Contract发明新模型。
- Produces：C1～C3与P1～P3；目标签名/字段取所引Spec I节，未变化者保持现有签名。
- C1 Changes：I3/I6 observe签名；既有采集返回command模型；未变对象明确保持现有签名和类型。
- C1 Callers：Client::run、ControlPlaneReadiness和Node::observe完全采用Spec I5/I6；Server不能调用Client内部流或重新进行协议转换。所有配置由装配传值，Node只消费本地Duration。
- C2 Changes：I5完整run与readiness出口；C1通过watch输入不反向持Node；未变对象明确保持现有签名和类型。
- C2 Callers：Client::run、ControlPlaneReadiness和Node::observe完全采用Spec I5/I6；Server不能调用Client内部流或重新进行协议转换。所有配置由装配传值，Node只消费本地Duration。
- C3 Changes：I5/I7；外部Server API不变；未变对象明确保持现有签名和类型。
- C3 Callers：Client::run、ControlPlaneReadiness和Node::observe完全采用Spec I5/I6；Server不能调用Client内部流或重新进行协议转换。所有配置由装配传值，Node只消费本地Duration。
- 本任务统一接口说明：Client::run、ControlPlaneReadiness和Node::observe完全采用Spec I5/I6；Server不能调用Client内部流或重新进行协议转换。所有配置由装配传值，Node只消费本地Duration。
- 测试消费者/写集：
- `server/tests/unit/server.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/server/cluster.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/node.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/scheduler.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/scheduler/heartbeat.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/command/heartbeat.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。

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

- V1：C1/C2/P1→拟新增test_heartbeat_pending_active/test_heartbeat_full_snapshot，cargo test --locked -p server --lib test_heartbeat_（--list选择非注入case）；Active仅在全部登记后，成员/F采集真实，健康不等待网络。
- V2：C2/C3/P2→拟新增test_heartbeat_old_ack/test_heartbeat_progress_keeps_deadline/test_heartbeat_readiness_identity；纯状态转移验证旧ACK/陈旧ready拒绝、普通更新不会饿死计时；真实Raft角色变化验证撤销。
- V3：C1～C3/P3→在008结束的WP-A联合检查点运行真实N=1/N=3 RPC心跳/监听/关闭，初始follower直接门禁、leader等ACK；Client输入关闭typed错误，所有driver有join；删除受影响Proxy/默认值/文案测试，保留允许的领域状态/真实服务断言。各任务分别回写AC，007不提前单独COMPLETED。
- V4：C1～C3/P1～P3 → 实际文件/符号与Allowed逐项对照、LSP引用与依赖owner审查、父任务三AC逐项覆盖。若测试filter无匹配必须停止定位/补足，不把0 tests当通过；禁止为过门禁运行旧Proxy注入全量套件。所有新命令/场景输出回Evidence。

## Required Evidence

- 修改：Node observe/generation/健康，Client心跳driver/readiness，Server最新身份监听门禁与对应标准watch/真实RPC测试，旧Server通信loop删除。
- V1/V2最终test_heartbeat_为11 passed（artifact://323）；另代际追踪1过（306）、最新readiness匹配1过（308）。修复普通更新提前结束retry backoff及进入helper前已消费身份变更的竞争，原绝对retry截止点保持。
- V3：N=1真实服务1过（263），N=3完整心跳及leader变化各1过（265/267）；修复后N=3心跳1过（320）、真实Scheduler关闭/source及收尾1过（325）。非注入路径。
- V4：主模型阅读watch/ACK/retry及listen无await段，LSP代理Client.run3、readiness29、observe3引用；联合构建/公开CAS等回归已过。三AC分别验收，不以006先完成作为前提。
- Contract deviation：none；Spec S5 R2/ADR-065已批准，未扩大配置/周期性关监听或Raft语义。

## Stop Conditions

- Spec/ADR/Task/项目不变量冲突、输入指纹语义失效、前置postconditions未建立或实际调用者超出Allowed。
- 保证取消、deadline、结果确定性、完整身份/地址或资源实际join必须引入未批准语义/权限。
- 不能用允许的真实路径/纯状态方法证明新增行为；测试必须注入/mock才能运行时，上报具体覆盖缺口，不暗自放宽验证。
- 任一Ask First触发；停止写入、保留已有变更并交主模型决定，不自行重做上游设计。
