# Task Contract：TASK-009 实现版本化身份记录

## Status

COMPLETED

修订号：R4。2026-10-22 RuntimeLifecycle完成I8身份格式、同步持久化与真实文件验证，主模型阅读实现及实际输出后验收三AC；身份接入公开启动链留给010。

## Task

- ID：TASK-009
- Source：[父任务](../tasks/todo.md)，`TASK-009：实现版本化身份记录`（以ID唯一定位，父任务标题正文为准）。
- Result：实现版本化身份记录；仅履行父任务三项有效AC，不扩展功能。

## Authority Sources

- Repository policy：项目根`AGENTS.md`；[错误约定](../../../conventions/error-handling.md)、[测试规范](../../../conventions/testing.md)、[委派约定](../../../conventions/delegation.md)、[系统不变量](../../../architecture/invariants.md)。用户命令转换/Client/Node新归属覆盖旧白名单的具体归属，正确性不变量保持。
- ADR：[ADR-064](../docs/adr/ADR-064-store-identity-and-address-recovery.md)；已接受R1。
- Spec：[本轮批准规范](../spec/server-scheduler-boundaries.md)，S6/I8；接口准确签名/字段以所引I节为唯一正本。
- Depends on：TASK-001。执行前读取前置Contract Required Evidence并核实实际postconditions；没有证据则DRAFT，不自行实现前置任务。
- Input Revisions（本次读取后内容指纹；相关语义变化时退回DRAFT并更新）：
- Spec R1：`spec/server-scheduler-boundaries.md`；SHA256 `0ef385acb394201e860a53a50ca94eefa2415219bba4bbec4b44a3141eac0407`。
- Plan R4：`tasks/plan.md`；SHA256 `5b6e8630fdc87c86732bc1aad8ae4b2ef3f17eb06eb6a0be50638014c5ef3e29`。
- Task R4：`tasks/todo.md`；SHA256 `35c06d4df826ad5c09c3e48406b5f832351c21de8df9498f8a4fd069d785a9de`。
- ADR-064 R1：`docs/adr/ADR-064-store-identity-and-address-recovery.md`；SHA256 `ec4f019aab151e1ccd7ec32ad0df6bc20d52f342442a19b26d5e118f326d239f`。
- 源码核验基线：2026-10-22，主模型通过read/LSP核对下列现有文件/符号；拟新增接口已在Spec冻结。前置任务会修改源码，READY前须重读这些落点并记录实际差异，不能照搬旧行号。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-009/AC-01 | C1 / P1 | V1；V4 |
| TASK-009/AC-02 | C2 / P2 | V2；V4 |
| TASK-009/AC-03 | C2 / P3 | V3；V4 |

## Change Targets

### C1：身份类型与纯格式

- File：`server/src/bootstrap/identity.rs`（拟新增）；`server/src/command.rs`（仅为持久身份内嵌RegionEpoch补充serde序列化/反序列化派生，字段与运行语义不变）。
- Type / Structure / Function / Method：StoreIdentity/AllocatedIdentity/BoundIdentity/IdentityPeer/IdentityError、encode_identity/decode_identity（拟新增）；RegionEpoch既有结构的serde实现。
- Current Behavior：无Store持久身份格式。
- Target Behavior：I8固定magic/version/bincode标准且完整消费，字段包含原实际地址/全部peer描述；损坏/未知版本typed拒绝。
- Interface：见Interfaces C1；I8完整类型与函数；不引用context::PeerNode。

### C2：身份I/O及根出口

- File：`server/src/bootstrap/identity.rs`（拟新增，含本C的I/O部分）；`server/src/bootstrap.rs`（修改根出口及错误来源）。
- Type / Structure / Function / Method：load_identity/persist_identity（拟新增）；bootstrap根身份类型/能力出口，BootstrapError来源。
- Current Behavior：每次启动alloc新身份，无identity I/O。
- Target Behavior：只读load不建目录；persist完整写/sync/rename/dirsync后回执，真实错误路径source保真。
- Interface：见Interfaces C2；I8；真正接入Server bind/assemble归010，不提前改变远端流程。

## Preconditions

- 任务1正式设计已由新的StageDesignGateReview对R1明确AGREE；三ADR已接受、Spec/Plan/Todo已批准。本次任务2审查不是代码验收。
- 前置任务TASK-001的实际接口/postconditions已经由主模型验收后才启动本任务；未满足不能添加兼容shim或偷偷越权补前置实现。
- 受信部署与客户端业务形状矩阵按系统不变量；不能新增本任务未授权的重复validation。修改导出符号前LSP references必须覆盖全部实际调用方。

## Postconditions

- P1：C1使Allocated/Bound保存原实际地址和明确身份，magic/版本/完整消费边界固定，损坏/未知版本typed拒绝而不解释为空身份。
- P2：C2只在完整写/sync-file/rename/sync-directory后回执成功，新父目录项同步且I/O路径/source保真；失败不发布持久成功。
- P3：C1/C2经真实目录正常保存/重开和纯格式边界验证，不读取临时文件冒充正式身份、不自动迁移旧目录；未验证掉电/kill明确记录。

## Owns

- 本地身份格式与I/O模块。
- 只拥有Change Targets和下面列明测试的修改；私有helper/局部实现自由，新增helper必须在Evidence列出。

## Does Not Own

- Server bind/远端注册分支（010）、地址迁移/旧格式迁移、共享RocksDB机制。
- 不改其他契约的权威输入/AC/状态，不改历史Stage；主模型负责上游变更批准和治理索引。

## Invariants

- Spec S6/I8及所引ADR：事实/codec/transport/消费owner分离；command无上层依赖，Node/Peer无具体Scheduler实现，Client不持Node。
- 系统不变量：revision只来自Scheduler，取消废号合法；无旧peek/本地号fallback；完整AppliedView/读屏障、真实membership身份与地址、admission/permit、未知写不重放保持。
- 错误约定：真实运行错误类型化并保留可得来源；数据路径端口诊断按Spec I4，不可借此将生命周期全转字符串；内部不变量仍fail-fast。
- Spec S5：stop先关闭接纳/结清revision，再停Raft等数据TaskSet；不得用abort冒充排空。

## Interfaces

- Consumes：上述Spec节和前置任务提供的确切类型/行为；不以Contract发明新模型。
- Produces：C1～C2与P1～P3；目标签名/字段取所引Spec I节，未变化者保持现有签名。
- C1 Changes：I8完整类型与函数；不引用context::PeerNode；未变对象明确保持现有签名和类型。
- C1 Callers：精确文件名/格式/目标签名只引用I8；根出口pub(crate)，identity子模块对其他顶层封闭。无公开crate导出变化。受信不共享data_dir前提不重复构造锁服务。
- C2 Changes：I8；真正接入Server bind/assemble归010，不提前改变远端流程；未变对象明确保持现有签名和类型。
- C2 Callers：精确文件名/格式/目标签名只引用I8；根出口pub(crate)，identity子模块对其他顶层封闭。无公开crate导出变化。受信不共享data_dir前提不重复构造锁服务。
- 本任务统一接口说明：精确文件名/格式/目标签名只引用I8；根出口pub(crate)，identity子模块对其他顶层封闭。无公开crate导出变化。受信不共享data_dir前提不重复构造锁服务。
- 测试消费者/写集：
- `server/tests/unit/bootstrap/identity.rs`：本轮目标的对应行为测试/构造调用，已有用例迁移；上述Verification标“拟新增”的符号不代表已存在。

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

- V1：C1/P1→拟新增test_identity_allocated_bound_format/test_identity_version_and_trailing_bytes；cargo test --locked -p server --lib test_identity_；纯字节边界验证magic/版本/余字节/损坏拒绝，非注入运行。
- V2：C2/P2→真实临时目录save/load/reopen，拟新增test_identity_persist_reopen/test_identity_io_source；检查返回路径与原I/O，sync-file→rename→sync-directory顺序源码审阅。
- V3：C1/C2/P3→记录未做掉电/kill实验，只有正常文件重开证明；load不写，临时文件不作为正式身份，旧业务目录不能自动重建身份。
- V4：C1～C2/P1～P3 → 实际文件/符号与Allowed逐项对照、LSP引用与依赖owner审查、父任务三AC逐项覆盖。若测试filter无匹配必须停止定位/补足，不把0 tests当通过；禁止为过门禁运行旧Proxy注入全量套件。所有新命令/场景输出回Evidence。

## Required Evidence

- 修改：bootstrap/identity.rs、bootstrap根出口/Identity来源、command::RegionEpoch serde派生及镜像身份测试。新增私有ensure_directory/parent_directory/sync_directory/io_error，未新增依赖/注释。
- V1～V3：cargo test --locked -p server --lib test_identity_，4 passed/187 filtered，artifact://245；覆盖格式/版本/尾随字节、真实保存/重开、load缺失不建目录、临时文件忽略及真实I/O source。测试目录准备问题已修正后重验。
- V4：主模型阅读固定编码与同步write→sync-file→rename→sync-dir、新父目录项同步及只读load，运行结果与来源链一致；Rust LSP无返回不冒充引用穷尽，静态调用核对与编译补证。
- Contract deviation：none；RegionEpoch serde为已批准写集，原字段语义不变。001前置与G1审查已满足，009三AC验收，续发同owner WP-A。
- 未做掉电/kill实验，仅证明正常文件操作/重开及同步顺序；无自动迁移，未提前接入010恢复流程。

## Stop Conditions

- Spec/ADR/Task/项目不变量冲突、输入指纹语义失效、前置postconditions未建立或实际调用者超出Allowed。
- 保证取消、deadline、结果确定性、完整身份/地址或资源实际join必须引入未批准语义/权限。
- 不能用允许的真实路径/纯状态方法证明新增行为；测试必须注入/mock才能运行时，上报具体覆盖缺口，不暗自放宽验证。
- 任一Ask First触发；停止写入、保留已有变更并交主模型决定，不自行重做上游设计。
