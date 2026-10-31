# 启动与身份重构任务

**状态**：TASK-001～TASK-013全部完成；R4代码、行为验收与reviewer共识已归档，2026-11-01经用户批准封版
**日期**：2026-10-31

本清单属于本轮新 Stage。设计依据与验证定义见 [Spec](../spec/startup-identity.md)，执行依赖与文件 owner 见 [Plan](plan.md)。架构决定以 [ADR-070](../docs/adr/ADR-070-persistent-identity-runtime-address.md) 和 [ADR-071](../docs/adr/ADR-071-phased-startup-and-retry.md) 为准。

## TASK-001：迁移计划并完成设计审查

本任务完成证据固定为 R2，后续用户范围修订由 TASK-012 承接，不重开本任务。

- [x] AC-01：独立计划迁入本 Stage；ADR/Spec/Plan/Task 之间无互相冲突的合同或失效链接。
- [x] AC-02：两条 reviewer 审查切片对同一有效文档版本明确 AGREE；全部阻断项有讨论与处置记录。
- [x] AC-03：非原子启动、正常过渡错误与未知写不重放同时明确，Stage/INDEX 为 draft，不声称实现已验收。
- 验证：本轮文档链接/索引检查与设计审查记录。
- 依赖：无。
- 文件：STAGE.md、两篇 ADR、spec/startup-identity.md、tasks/plan.md、tasks/todo.md、verify/design-review.md。

## TASK-002：领域描述收敛为既有 meta 类型

- [x] AC-01：StoreMeta 直接聚合 Region；本地 Peer 唯一性与三阶段身份核对保留；同义描述与默认身份占位退出。
- [x] AC-02：BootstrapInput 组合 Region；Store 用于当前注册/发现，持久化只保存必要身份值，不强制改动其 serde 派生。
- [x] AC-03：全部当前构造/读取消费者一次迁移，不留重复描述或同义转接层。
- 验证：Spec V01/V02/V03/V04；现有 context/peer/router 描述边界行为。
- 依赖：TASK-001、TASK-013。
- 文件：server/src/command/meta.rs、command/control.rs、context.rs；对应消费者由各切片 owner 同步迁移。

## TASK-003：SharedStorage 接管本地元数据

- [x] AC-01：同一 DB/CF 保存身份与 Region，使用 Spec 的格式与同步批次；不存在独立身份文件写入路径。
- [x] AC-02：一次 inventory 能发现描述外的 Raft/快照痕迹；成功读取后的缺身份/孤儿组 fail-fast，I/O/格式失败不当空库。
- [x] AC-03：保持当前实现正常重开与同步/取消完成凭证；SharedStorage 原位置扩充，不强制拆新文件或增加历史识别。
- 验证：Spec V02/V03/V04/V12；真实当前存储接口及重开边界。
- 依赖：TASK-001、TASK-002。
- 文件：server/src/raft/log_store.rs 的 SharedStorage、必要 snapshot/store.rs inventory 及直接行为测试；不新建存储层。

## TASK-004：Scheduler 硬身份与运行登记分离

- [x] AC-01：只恢复 Store ID claim 与静态拓扑；GetStore/GetAllStores 不恢复旧地址、不返回空地址占位。
- [x] AC-02：首次 claim 先持久后发布；重登记与改址只更新运行态，冲突拒绝不部分修改旧 owner。
- [x] AC-03：RegionHeartbeat/TSO 的当前身份合同保持；删除 BOOTSTRAP_LEGACY_KEY、旧 Bootstrap 分类/拒绝及仅覆盖历史输入的测试，直接复用现行 Store 键和编码 helper。
- 验证：Spec V07/V08 与当前 claim/解码行为；不验历史格式拒绝。
- 依赖：TASK-001、TASK-013。
- 文件：scheduler/src/meta_store.rs、metadata.rs、service.rs、必要的 model 出口及对应 tests/unit 文件。

## TASK-005：中立地址端口和控制面转换

- [x] AC-01：PeerAddressRequest/Failure 与 GetStore codec 使用 Spec 的窄合同，不泄露具体 Scheduler Client。
- [x] AC-02：入队/应答共用原 deadline；StoreNotFound 按类型识别，闭合、超时、协议失败分类明确。
- [x] AC-03：地址请求不与 TSO 共 FIFO；不扩展 proto、公共错误分类或业务写重试授权。
- 验证：Spec V07/V09/V12；只有边界行为需要新增持久回归，不写纯转发/字段复制测试。
- 依赖：TASK-001、TASK-013。
- 文件：新 server/src/command/discovery.rs、command/control.rs、command/codec.rs、command/codec/control.rs；command.rs 根出口由主集成者持有。

## TASK-006：Client 地址 worker 与重登记

- [x] AC-01：Pending 可处理地址请求并按既有周期登记；Active 仅对 StoreNotFound 定向重登记，使用本次绑定地址。
- [x] AC-02：每个交换保持原预算/失败阈值；地址请求取消、stop 和 receiver close 能结清队列与在途 reply。
- [x] AC-03：不制造伪 heartbeat、不回退持久旧地址、不新增装配期后台 worker。
- 验证：Spec V08/V09/V12；真实 Scheduler、Client、RPC 与正常关闭。
- 依赖：TASK-004、TASK-005。
- 文件：server/src/scheduler.rs、新 scheduler/discovery.rs、scheduler/heartbeat.rs；对应已有 worker 测试。

## TASK-007：Raft 只持久身份并复用首次成形/自然恢复

- [x] AC-01：TypeConfig::Node=command::Peer；日志、快照、wire、metrics/错误泛型及心跳投影一致，map key/Node peer_id 不失配。
- [x] AC-02：pristine 仅授权角色执行现有首次成形；已初始化不重复 initialize，保留 vote/log 并沿自然恢复/原等待机制推进，不新增成员修复协调循环。
- [x] AC-03：完整 membership/applied LogId 门禁保留，未满足时可按原期限失败，成员操作失败保留来源；不承诺中断成形必然补完。
- 验证：Spec V01/V02/V04/V05；现有首次成形、正常重开、pristine 判断与快照恢复行为。
- 依赖：TASK-002、TASK-003。
- 文件：server/src/raft.rs、peer.rs、raft/wire.rs；仅迁移直接受影响的泛型消费者及既有测试，不主动改写 snapshot/format.rs。

## TASK-008：现有 Factory 共享最小连接缓存

- [x] AC-01：new_client 不查控制面；现有 Factory 产生的 Network 共享成功连接，无 Node 级连接管理层或跨未来多组共享要求。
- [x] AC-02：不强制 single-flight；无全局锁跨 await，缓存/解析/RPC 共用一次期限，Network 不内部重放 RPC。
- [x] AC-03：不可达/外层取消条件失效本次实例；并发查询回包和迟到失败不能覆盖或清除新缓存，RemoteError 保留连接。
- 验证：Spec V05/V09/V12；真实传输、重连、快照与并发刷新。
- 依赖：TASK-005、TASK-006、TASK-007。
- 文件：server/src/raft/net.rs；Node/raft 根接线由主集成者完成，对应现有网络行为测试同步更新。

## TASK-009：统一启动接线与停止监督

- [x] AC-01：Server bind 只依赖本次配置；按扫描记录补齐并持久化，删除身份预检与 BTreeMap 启动计划；所有组复用资源句柄。
- [x] AC-02：Client driver 先于 Node.start，启动等待同时监督 driver/peer；不原子化跨 Store 开门，正常拒绝由调用方有界重试。
- [x] AC-03：失败/取消保留主因、等待 start 资源交接并统一 stop；不重复消费完成结果、不靠 sender 析构让 driver 退出。
- 验证：Spec V01/V02/V03/V12；Server 公开入口与进程关闭/重开行为。
- 依赖：TASK-003、TASK-004、TASK-006、TASK-007、TASK-008。
- 文件：server/src/server.rs、node.rs、bootstrap.rs、bootstrap/topology.rs、bootstrap/node.rs；移除 bootstrap/identity.rs 及 obsolete 纯布局测试。

## TASK-010：Go 地址缓存与发现侧重试

- [x] AC-01：已预热的同一 Client 可在同身份 Store 换确定不同端点后恢复；旧响应/旧失败不能回填或失效新 target。
- [x] AC-02：StoreNotFound 在发现侧按原预算等待；Close 可取消；地址/连接按实例退休且保留序号屏障。
- [x] AC-03：读和确定拒绝保持原重试合同；已发送写仅使后续调用重新发现，当前写不自动重放，接收次数断言保留。
- 验证：Spec V10/V11；公开 Client、真实 Scheduler/数据端点及既有 retry/Close 行为测试。
- 依赖：TASK-001、TASK-004。
- 文件：client/go/client/v3/runtime.go、kv.go、txn.go、对应 runtime/kv/client/live 行为测试。

## TASK-011：集成验收与当前合同同步

- [x] AC-01：全部有效验收 V01～V05、V07～V12 有当前真实行为证据；V06 撤销，不新增历史输入拒绝测试。
- [x] AC-02：当前调用方/fixture/错误出口/活文档同步，重复类型与独立身份存储退出，历史识别分支和专用测试删除；不追改已封版 Stage。
- [x] AC-03：运行 Plan 的集成命令并记录本次结果；仅在用户授权封版且有效任务/契约均满足后才改变 Stage 终态。
- 验证：Spec 的验证定义、Plan 命令及当次实施报告。
- 依赖：TASK-002～TASK-010。
- 文件：既有 server/scheduler/client 行为测试与当前 architecture/domain 正本；按切片 owner 归属，不创建无关文档或生成物。

## TASK-012：按用户裁定收窄 R3 范围

- [x] AC-01：撤回新增快照文件头、格式版本、CRC 覆盖调整及专用旧快照识别/兼容要求；快照只承接 Node 成员值的类型联动。
- [x] AC-02：ADR/Spec/Plan/Task 与 Stage 索引明确最小改动边界，既有 R2 设计证据保留，未受影响文件不列为主动重构目标。
- [x] AC-03：reviewer 对 R3 差异明确同意；当前文档链接、版本与索引检查通过，实现任务仍未开始。
- 验证：用户范围裁定、两条只读差异复核与本轮文档检查；不运行恢复测试或修改实现。
- 依赖：TASK-001。
- 文件：本 Stage 的 ADR、Spec、Plan、Task、STAGE 与设计审查记录。

## TASK-013：按当前单模型系统重审 R4

- [x] AC-01：删除历史文件/格式/请求识别、专用拒绝、替代键空间、额外版本字节及历史验收 V06；现有 legacy Bootstrap 链也列入删除。
- [x] AC-02：取消强制存储文件拆分、Store serde 改动、Node 级连接管理、single-flight 与新增成员修复承诺；保留当前身份、持久化、重启、缓存并发和结果确定性。
- [x] AC-03：reviewer 对有效 R4 明确达成共识，链接/索引/任务依赖通过；实现仍未开始，R2/R3 完成证据不重开。
- 验证：本轮必要性重审、R4 文档检查和 reviewer 结论；不运行实现或恢复测试。
- 依赖：TASK-012。
- 文件：当前 Stage 的 ADR/Spec/Plan/Task/STAGE/审查记录，以及不变量正本的历史防护条款。

用户本轮要求主模型独立实现，代码完成后仅委派只读reviewer。没有可编辑子代理或实现委派Contract；TASK-002～TASK-011的验收及两条reviewer共识见[实施审查记录](../verify/design-review.md#实施审查)，2026-11-01经用户批准封版。
