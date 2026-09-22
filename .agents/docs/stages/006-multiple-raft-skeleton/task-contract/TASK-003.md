# Task Contract：启动收尾与整体关闭

## Status

COMPLETED

修订 r5；2026-09-22 LifecycleWriter 实现并返工，LifecycleReviewer 最终 correct、无阻断，Main 独立聚焦及集成验证通过。五文件写权限已交回；资源级而非全库 join 的保证保持，不提交。

## Task

- ID：TASK-003
- Source：[父 Task r5](../tasks/todo.md)，标题 TASK-003：启动收尾与整体关闭。
- Result：交付父 Task 的 AC-01、AC-02，不扩展相邻职责。

## Authority Sources

- Repository policy：仓库已加载规则；[模块边界](../../../architecture/module-boundaries.md)、[委派规范](../../../conventions/delegation.md)、[测试规范](../../../conventions/testing.md)。
- ADR：ADR-031/033/034 r1、ADR-032 r4 已接受；新增 [ADR-035 r1](../docs/adr/ADR-035-resource-level-shutdown.md) 为当前生命周期权威，用户已选择资源级收束。
- Spec：[主 Spec r5](../spec/multiple-raft-skeleton.md) S8、S13—S15 及通知接口；[Config Spec r2](../spec/shared-config.md) 配置规则不变。
- Depends on：TASK-002；[OpenRaft K10/K11](../../../domain/openraft.md) 已由 LifecycleScout 调查及 LifecycleReviewer 核实，新增关闭后只读 core 探测证据由 Main 记录。旧契约见 [r4 快照](../verify/baseline-task003-r4.txt)，不得用其过强退出保证验收。
- Input Revisions：ADR-035 r1、主 Spec/父 Task r5、Config Spec r2，用户批准及 TASK-002 已验收。SHA-256（server/src）：node.rs=`dae54af3bd2236159e5f3dcaac8202869d3f1a1743797bac7a02994f32300293`；router.rs=`3c1afd845fd6158757dad297999f29f3d2f3254f4ea34946b8e76dfb7dc48e47`；peer.rs=`f066c259d3c0063e8687ecbd269ca706d91e0b7057cdb7ab810b2b7dae5a427b`；server.rs=`de3203d4fd54bdb394fac6a1ce0a81c63bc9f9bdbb6e17950e9d85a455677cb5`；raft/state_machine.rs=`ac7623bd8b0dab40b8416864ec8c97d7cc7f1e80eaab1248d61c7a649eacfd51`；domain/openraft.md=`6288f872fe1a039cb189f9affab4ae70f834f6a69f80119365324a2abfa6f210`。
- 阅读顺序：适用仓库规则 → 上述 architecture/conventions → ADR → Spec → 父 Task → 本 Contract → Change Targets。内部只读授权：command/kv.rs、raft.rs、raft/state_machine.rs、raft/rocksdb.rs、raft/log_store.rs、现有 service/kv/convert.rs；仅用于理解边界，不允许跨模块调用这些内部路径。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-003/AC-01 | C1、C3、C4 / P1 | V1、V3、V4 |
| TASK-003/AC-02 | C2、C3、C4 / P2 | V2、V3、V4 |

## Change Targets

### C1：失败收尾和节点关闭
- File：server/src/node.rs（修改）。
- Type / Structure：NodeStorage。
- Function / Method：NodeStorage::create_peer/add_peer、自由函数 bootstrap、build_raft；拟新增 shutdown。
- Current Behavior：TASK-002 已拆分构造/创建/登记，但尚未完成就绪与所有失败收尾。
- Target Behavior：等待 Leader/线性读就绪；create_peer/build_raft 透传状态机释放通知，失败按 ADR-035 区分 new 失败仅取消内部 tick 与已创建组显式关闭。bootstrap 收回未登记 Peer，再关闭节点；节点错误汇总仅覆盖可观察错误，重复注册旧 clone 不关闭其 core。
- Interface：I1。

### C2：派发及 admission 关闭
- File：server/src/router.rs、server/src/peer.rs（修改）。
- Type / Structure：Router/PeerState、Peer；关闭状态与完成任务管理的私有结构允许局部选择。
- Function / Method：Router::resolve/register、Peer::new/txn/range；拟新增 Router::close、Peer::shutdown。
- Current Behavior：closed 无置位方，完成任务与 SM 生命周期未纳入退出协调。
- Target Behavior：单一共享关闭协调禁止 admission，等待项目完成任务，再等待库 core/tick 与 SM 对象释放；所有重复/并发调用等同一结果，调用方取消不能使关闭工作失去归属。结束后只读 is_initialized 探测 Stopped=正常、其他Fatal=错误。ff→spawn 无 await 不变量保持。
- Interface：I2。

### C3：进程生命周期接入
- File：server/src/server.rs（修改）。
- Type / Structure：Server。
- Function / Method：Server::bind、Server::serve。
- Current Behavior：listen 失败及 serve 结束没有显式节点关闭。
- Target Behavior：保留端口先预留，listen 失败及正常/错误 serve 结束均显式收尾；保留原错误并报告关闭错误。
- Interface：I3。

### C4：worker-owned 状态机释放通知
- File：server/src/raft/state_machine.rs（修改，新增第五源码）。
- Type / Structure：StateMachine；拟新增私有释放 guard，不改 AppliedView/ViewReader 的数据语义。
- Function / Method：StateMachine::new；文件内 test_apply_batch/test_apply_failed/test_apply_membership 的 new 调用同步。
- Current Behavior：new 返回 (Self, ViewReader)，未暴露状态机释放边界。
- Target Behavior：new 返回三元组，worker 持有 StateMachine 内 guard；其发送通知须晚于独占 writer/自身持有引用释放。receiver 独立交给 Peer，不由 reader/Peer clone 代发。正常/异常释放通知均不自行分类原因；不声称 worker JoinHandle 已 join。
- Interface：I4。

## Preconditions

- 上游与用户资源级修订已批准；TASK-002 验收、固定源码调查和独立审阅均完成。不得把已明确的库限制重新解释为更强 join 保证。
- 部署配置由部署方保证，目录 fresh；Command 形状由现有转换层建立。执行者不增加重复 validation 或恢复 fallback。

## Postconditions

- P1：父 AC-01 对应 Change Targets 可观察行为成立，证据按映射记录。
- P2：父 AC-02 对应 Change Targets 可观察行为成立，没有扩大接口或改变其他组/层职责。

## Owns

启动/退出资源生命周期及与现有取消语义的一致性。

## Does Not Own

强制超时退出、数据销毁、快照恢复或 Raft 算法。

## Invariants

- ADR-031：唯一 StoreMeta 经 Arc<GlobalCtx> 共享；每 Store 每 Region 至多一个副本；生产一个组，无 Peer 通信。
- Spec S12/S15：组内 revision、线性读及入队后 permit 归属不变；取消不撤销已接纳工作。
- 模块边界：只使用所属模块根出口；内部读取授权不产生依赖许可。

## Interfaces

- I1：NodeStorage::shutdown(&self) -> impl Future<Output=anyhow::Result<()>>（async fn）；new(ctx,storage)、create_peer/add_peer、bootstrap(ctx) 外部签名保持。私有 build_raft 与 test_support::raft_and_reader 返回 (Raft, ViewReader, tokio::sync::oneshot::Receiver<()>)，同步本模块与 peer 测试调用。
- I2：Router::close(&self) -> Vec<Peer>；Peer::new(region_id,ctx,raft,view_reader,sm_released: tokio::sync::oneshot::Receiver<()>) -> Self；async shutdown(&self)->anyhow::Result<()>，重复/并发/取消等待者共享完整资源级收束。原 txn/range 签名保持。生命周期 receiver 不是配置参数。
- I3：Server::bind/serve 公开签名不变，资源级关闭及原始错误保留。
- I4：StateMachine::new() -> (Self, ViewReader, tokio::sync::oneshot::Receiver<()>)；node::build_raft 和该文件三个测试调用同步。raft 根既有 StateMachine 出口保持，不新增顶层依赖/库补丁。
- Consumes：K10/K11 及 ADR-035 的库边界；Produces：可证明的项目任务终结、core/tick join、StateMachine 释放和可观察 core 错误分类，而非全库任务 join。

## Allowed

- 仅修改 C1—C4：node.rs/router.rs/peer.rs/server.rs/raft/state_machine.rs 五个文件及文件内测试；可读固定 OpenRaft 生命周期源码，禁止改依赖、runtime或库源码。raft内部读取不许可node越过raft根调用。
- 函数内部算法、私有 helper 与局部命名由执行者决定；不得以细节自由改变已批准语义。
- 每次只有一个代码写者；跳过格式化器、lint 和项目全量测试，中间只运行 Verification 指定的聚焦验证；TASK-004 由主模型统一执行最终检查。

## Ask First

- 修改 Change Targets 以外路径、修改公开签名或增加依赖；需要额外测试文件/领域知识文档时先申请精确写权限。

## Forbidden

- 自动分配全局 revision、动态 Region RPC、Peer 消息总线、持久目录/恢复、proto/config 兼容 shim。
- 修改 vendor/生成文件或封版历史；把 DRAFT 当 READY；测试失败时削弱断言或吞掉错误。

## Verification

- V1：node 内 test_bootstrap_partial_failure/test_unregistered_peer_cleanup、server 内 test_listen_failure_cleanup（拟新增），实例隔离故障点覆盖 new、initialize/就绪、未登记和 listen 失败。已创建组观察 core停止和SM释放、所有项目句柄drop后DB可重开；new自身失败只能验证资源释放与错误传播，不断言内部tick join。cargo test -p server --lib node::；cargo test -p server --lib server::。端口冲突不能充抵listen失败。
- V2：peer/node 内 test_shutdown_inflight/test_shutdown_repeated/test_shutdown_cancelled_waiter（拟新增）；gate证明取消请求不释放permit、重复/并发或取消shutdown等待者仍可继续等待完整关闭；新请求拒绝。server内正常/错误退出观察同一资源级结果并保留原错误。cargo test -p server --lib peer::；cargo test -p server --lib server::。不改server/tests/server.rs，集成由Main运行。
- V3：对照domain K10/K11与ADR035，检查未将Drop通知/取消信号写成join；shutdown之后才调用只读is_initialized；Stopped正常，其余可观察Fatal报错，并尝试其他组。Reviewer核对未暴露的SM/tick错误没有被宣称完整捕获。
- V4：raft/state_machine.rs 中拟新增 test_state_machine_release，与实际Peer关闭场景共同证明等待释放通知，不能由仍存活的reader提前完成；同步原apply测试。cargo test -p server --lib raft::state_machine::。guard实现与字段释放顺序由Reviewer核对；不写仅验证oneshot拷贝/接线的测试。

## Required Evidence

修改五源码：node.rs、router.rs、peer.rs、server.rs、raft/state_machine.rs。新增 NodeShutdown/close_peers/reclaim/ready/abandon、Peer Lifecycle/RequestGuard/ScanHolding/wait_idle/run_shutdown、Router::close、Server 私有 bind/close helper、StateMachine ReleaseGuard 与三元 new；Peer 五参、build_raft/test_support 三元调用均迁移。故障计划只在实例/私有参数中，new/initialize/就绪走真实库错误路径，未改变配置/依赖/runtime。

Main 实跑 `cargo check -p server --all-targets` 通过；node:: 7 项、peer:: 7 项、raft::state_machine:: 4 项、server:: 3 项、router:: 2 项及 `cargo test -p server --test server` 全部 5 项通过。测试分别覆盖：真实 new 快照读取错误、重复 initialize 的 NotAllowed、blank apply 的真实 Fatal、未登记/listen 清理与 DB 重开；写与读扫描在途、节点/Peer 重复并发关闭、取消关闭等待者；SM持有期/释放及reader保留。

LifecycleReviewer 最终复核：ScanHolding 字段按 permit→tracked 释放；ReleaseGuard 在状态机资源字段之后；入口计数/Notify/watch 无丢唤醒；NodeShutdown 一次取得组列表并独立收束，调用者取消不漏组；post-shutdown is_initialized 分类与固定源码一致。其余未暴露的内部错误不冒充已捕获。

返工记录：初版 Router 重复 close 空列表使节点关闭早返，已改节点共享关闭；range计数早于扫描结束，已随 ScanHolding 交付；全局/魔数故障与合成 new/ready 旁路已替换成实例计划和真实库路径；new Err 明确等待SM通知；滞后注释已更正。最终无未解决功能偏离。保留边界：关闭 runner 自身 bug panic 可能使等待者无界等待，未新增 catch/超时/强杀框架，与无有限时间关闭承诺一致。

## Stop Conditions

- 上游版本变化、依赖未完成、内部类型/接口与本文不符。
- 必须越权写文件、引入新协议/范围例外、改变用户已确定前提才能完成。
- 无法证明 admission/关闭资源语义，或特殊 key 的真实使用与批准范围冲突；停止并报告具体符号和最小所需裁定。
