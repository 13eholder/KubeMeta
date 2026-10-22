# Task Contract：TASK-010 接入公开入口身份恢复

## Status

COMPLETED

修订号：R4，消费Spec R2/ADR-065。2026-10-23 RecoveryIntegration完成公开身份恢复矩阵，013已修复持旧连接N3重绑，主模型核验三AC。F直接证据来自既有下层恢复用例，与公开入口调用链合证，不冒充公开API直接暴露F。

## Task

- ID：TASK-010
- Source：[父任务](../tasks/todo.md)，`TASK-010：接入公开入口身份恢复`（以ID唯一定位，父任务标题正文为准）。
- Result：接入公开入口身份恢复；仅履行父任务三项有效AC，不扩展功能。

## Authority Sources

- Repository policy：项目根`AGENTS.md`；[错误约定](../../../conventions/error-handling.md)、[测试规范](../../../conventions/testing.md)、[委派约定](../../../conventions/delegation.md)、[系统不变量](../../../architecture/invariants.md)。用户命令转换/Client/Node新归属覆盖旧白名单的具体归属，正确性不变量保持。
- ADR：[ADR-063](../docs/adr/ADR-063-client-channels-and-lifecycle.md), [ADR-064](../docs/adr/ADR-064-store-identity-and-address-recovery.md)；已接受R1。
- Spec：[本轮批准规范](../spec/server-scheduler-boundaries.md)，S2/S6、I5/I7～I8；接口准确签名/字段以所引I节为唯一正本。
- Depends on：TASK-006、TASK-007、TASK-008在WP-A整链后均分别验收，另TASK-009实际验收；缺任何一份证据则DRAFT，不只凭008写完推断前两份完成。
- Input Revisions（本次读取后内容指纹；相关语义变化时退回DRAFT并更新）：
- Spec R2：`spec/server-scheduler-boundaries.md`；冻结接口/AC不变，生命周期按用户批准的[ADR-065 R1](../docs/adr/ADR-065-openraft-constructor-failure-boundary.md)明确库边界，状态仍依赖前置实现。
- Plan R4：`tasks/plan.md`；SHA256 `5b6e8630fdc87c86732bc1aad8ae4b2ef3f17eb06eb6a0be50638014c5ef3e29`。
- Task R4：`tasks/todo.md`；SHA256 `35c06d4df826ad5c09c3e48406b5f832351c21de8df9498f8a4fd069d785a9de`。
- ADR-063 R1：`docs/adr/ADR-063-client-channels-and-lifecycle.md`；SHA256 `57f3e800a67f6b88e44de9fc06aafdc7e47151b964f291bc16faef1225025e8c`。
- ADR-064 R1：`docs/adr/ADR-064-store-identity-and-address-recovery.md`；SHA256 `ec4f019aab151e1ccd7ec32ad0df6bc20d52f342442a19b26d5e118f326d239f`。
- 源码核验基线：2026-10-22，主模型通过read/LSP核对下列现有文件/符号；拟新增接口已在Spec冻结。前置任务会修改源码，READY前须重读这些落点并记录实际差异，不能照搬旧行号。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-010/AC-01 | C1 / P1 | V1；V4 |
| TASK-010/AC-02 | C2 / P2 | V2；V4 |
| TASK-010/AC-03 | C3 / P3 | V3；V4 |

## Change Targets

### C1：bind只读预检

- File：`server/src/bootstrap.rs`（修改）；`server/src/server.rs`（修改bind/私有记录字段及错误来源）。
- Type / Structure / Function / Method：PreparedBind/prepare_bind（拟新增）；Server::bind/Server私有identity字段/BindErrorSource。
- Current Behavior：bind只解析地址，run无本地身份。
- Target Behavior：只读record复用port0实际端口，冲突/占用/格式错误typed失败，记录随Server交assemble。
- Interface：见Interfaces C1；I7；公开Server API不变，BindError不透明来源保真。

### C2：装配恢复分支

- File：`server/src/bootstrap.rs`（修改恢复分支）；`server/src/bootstrap/node.rs`（修改恢复装配）。
- Type / Structure / Function / Method：assemble/bootstrap_topology/join_topology/adopt_existing/wait_for_stores/wait_for_region；AssembledNode/BootstrapError。
- Current Behavior：无条件AllocId后PutStore，五秒外层不限制内部十秒重试。
- Target Behavior：按S6两状态cluster/原地址/远端拓扑核验与幂等重放，Allocated明确RPC；持久Bound先于Raft，所有等待同所属deadline。
- Interface：见Interfaces C2；I7 assemble参数/结果；bootstrap_node读取原身份Region状态，不伪造首次空库。

### C3：公开恢复验证

- File：`server/tests/server.rs`（修改并新增列明真实恢复用例）；`server/tests/unit/bootstrap.rs`（修改）；`server/tests/unit/server.rs`（修改）。
- Type / Structure / Function / Method：拟新增test_server_restart_identity_fixed/test_server_restart_identity_port_zero/test_restart_address_conflict；已有test_restart_with_persistent_state_joins_and_restores_the_watermark只保留其下层范围。
- Current Behavior：下层测试手工StoreMeta，未覆盖assemble。
- Target Behavior：公开入口首启写入/正常停/同目录恢复验证身份/地址/数据/F，N=1/N=3；错误不覆盖远端。
- Interface：见Interfaces C3；测试仅调用已有公开Server接口。

## Preconditions

- 任务1正式设计已由新的StageDesignGateReview对R1明确AGREE；三ADR已接受、Spec/Plan/Todo已批准。本次任务2审查不是代码验收。
- WP-A的006/007/008已在整链检查点各自验收COMPLETED，009亦实际验收；缺任何一份证据不能启动恢复接线，不偷偷补前置实现。
- 受信部署与客户端业务形状矩阵按系统不变量；不能新增本任务未授权的重复validation。修改导出符号前LSP references必须覆盖全部实际调用方。

## Postconditions

- P1：C1～C3使固定地址及首次port0部署经公开Server入口同目录重启保持原cluster/store/region/peer/实际地址、数据/F，后续revision单调，不新增Store。
- P2：C1/C2使两身份状态先cluster核验、同ID同地址幂等注册；地址/版本/远端映射冲突或端口占用具名失败，不覆盖本地/远端身份或改membership地址。
- P3：C2保持原绝对期限并按Allocated/Bound明确序列查询/严格采纳AlreadyBootstrapped，未知Bootstrap竞争不覆盖已存在拓扑，RPC重试复用完整request。

## Owns

- 身份与地址读取接入、恢复分支和期限整链。
- 只拥有Change Targets和下面列明测试的修改；私有helper/局部实现自由，新增helper必须在Evidence列出。

## Does Not Own

- 改Raft membership地址、删除数据、迁移旧格式、测试注入。
- 不改其他契约的权威输入/AC/状态，不改历史Stage；主模型负责上游变更批准和治理索引。

## Invariants

- Spec S2/S6、I5/I7～I8及所引ADR：事实/codec/transport/消费owner分离；command无上层依赖，Node/Peer无具体Scheduler实现，Client不持Node。
- 系统不变量：revision只来自Scheduler，取消废号合法；无旧peek/本地号fallback；完整AppliedView/读屏障、真实membership身份与地址、admission/permit、未知写不重放保持。
- 错误约定：真实运行错误类型化并保留可得来源；数据路径端口诊断按Spec I4，不可借此将生命周期全转字符串；内部不变量仍fail-fast。
- Spec S5：stop先关闭接纳/结清revision，再停Raft等数据TaskSet；不得用abort冒充排空。

## Interfaces

- Consumes：上述Spec节和前置任务提供的确切类型/行为；不以Contract发明新模型。
- Produces：C1～C3与P1～P3；目标签名/字段取所引Spec I节，未变化者保持现有签名。
- C1 Changes：I7；公开Server API不变，BindError不透明来源保真；未变对象明确保持现有签名和类型。
- C1 Callers：全部目标按I5/I7/I8；peer membership与PeerNode定义只读，禁止用Scheduler改址替代恢复。生产注册链中Bound先核验再no-op PutStore，Allocated可同ID重放，不增加元数据事务。
- C2 Changes：I7 assemble参数/结果；bootstrap_node读取原身份Region状态，不伪造首次空库；未变对象明确保持现有签名和类型。
- C2 Callers：全部目标按I5/I7/I8；peer membership与PeerNode定义只读，禁止用Scheduler改址替代恢复。生产注册链中Bound先核验再no-op PutStore，Allocated可同ID重放，不增加元数据事务。
- C3 Changes：测试仅调用已有公开Server接口；未变对象明确保持现有签名和类型。
- C3 Callers：全部目标按I5/I7/I8；peer membership与PeerNode定义只读，禁止用Scheduler改址替代恢复。生产注册链中Bound先核验再no-op PutStore，Allocated可同ID重放，不增加元数据事务。
- 本任务统一接口说明：全部目标按I5/I7/I8；peer membership与PeerNode定义只读，禁止用Scheduler改址替代恢复。生产注册链中Bound先核验再no-op PutStore，Allocated可同ID重放，不增加元数据事务。
- 测试消费者/写集：
- `server/tests/server.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/bootstrap.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/server.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。
- `server/tests/unit/bootstrap/test_support.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。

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

- V1：C1～C3/P1→cargo test --locked -p server --test server test_server_restart_identity_；拟新增固定/首次port0真实N1正常停止恢复，以及N3原地址顺序启动；同Store/Region/peer/F/数据不变且后续revision单调。
- V2：C1/C2/P2→真实bind占用/显式配置改址、纯格式损坏及cluster/mapping冲突typed分类；保留目录/远端，无新身份覆盖；cargo test --locked -p server --lib test_restart_address_（拟新增）。
- V3：C2/P3→真实Scheduler已有Bootstrap匹配采纳/冲突拒绝，标准协作取消/期限测试，--list确认允许集合；每次RPC重试不重新编码新ID/成员，阶段期限不延长。
- V4：C1～C3/P1～P3 → 实际文件/符号与Allowed逐项对照、LSP引用与依赖owner审查、父任务三AC逐项覆盖。若测试filter无匹配必须停止定位/补足，不把0 tests当通过；禁止为过门禁运行旧Proxy注入全量套件。所有新命令/场景输出回Evidence。

## Required Evidence

- 修改：bootstrap.rs、server.rs及三个列明真实测试文件；prepare_bind/restore_address/reject_existing_business_data/discover_route/verify_allocated_store/verify_bound完成两状态恢复，Bound持久先于资源创建，原deadline保持。
- AC01：N1公开固定/port0同配置同目录恢复2 passed（artifact://404），保留旧客户端验证原身份/地址/Store数/历史数据与后续revision单调；N3持旧客户端恢复1 passed（392）。直接F恢复既有下层用例1 passed（416）；公开Server没有直接读取F接口，未将Range头冒充F。
- AC02：test_restart_address_为6 passed（426），覆盖占用/改址/缺身份、Allocated、cluster和mapping冲突，记录与远端不覆盖。AC03：AlreadyBootstrapped3项（408）、join5项（410）、原期限/协作取消各1项（412/414）通过；禁用旧Proxy用例已删除且未作为证据。
- V4：主模型阅读Bound/Allocated分流、完整映射核对与写入顺序；刷新LSP索引后prepare_bind/assemble各2引用（声明+唯一生产调用），与实际Server入口一致。013构建400成功。Spec/公开签名不变，无hash/新增注释/依赖/shim。
- Contract deviation：新增013承接真实N3暴露的原008关闭/重绑缺陷，原终态证据保留；010没有越权改停止策略。旧无调用Proxy支撑交011删除，无掉电/kill证明。

## Stop Conditions

- Spec/ADR/Task/项目不变量冲突、输入指纹语义失效、前置postconditions未建立或实际调用者超出Allowed。
- 保证取消、deadline、结果确定性、完整身份/地址或资源实际join必须引入未批准语义/权限。
- 不能用允许的真实路径/纯状态方法证明新增行为；测试必须注入/mock才能运行时，上报具体覆盖缺口，不暗自放宽验证。
- 任一Ask First触发；停止写入、保留已有变更并交主模型决定，不自行重做上游设计。
