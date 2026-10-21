# Spec：节点生命周期、Router 单注册表与 NodeContext 归属

**版本**：1  
**日期**：2026-10-21  
**状态**：已批准（2026-10-21，设计审查）；待 TASK-001 Contract READY。

上游决策见 [ADR-061](../docs/adr/ADR-061-node-storage-lifecycle-router-and-context.md)。本 Spec 定义目标行为、验收和任务边界；精确符号、写权限与停止条件由 Task Contract 维护。

## 1. 目标、用户与完成定义

把 `server` 的节点生命周期收拢为可预测的对象所有权：

- `Server` 负责进程级 bind/run；
- `NodeStorage` 负责节点资源和 Peer 集合的 start/stop；
- `Peer` 负责单 Region 的 start/stop；
- `Router` 是唯一 Peer 注册表；
- `bootstrap` 只构造资源与启动计划。

用户：后续实施者、reviewer、维护节点启动/停止语义的工程师。

完成定义：AC01～AC10 均有本次实现的真实验证证据；生产 API 只保留 Spec 规定出口；模块依赖无回边；既有 KV/TSO/MVCC/Raft 行为、日志/快照格式和错误语义不退化。

## 2. 范围与前提

固定前提：

- 当前为 beta 阶段，允许一次性结构调整，不承诺内部兼容。
- 不改变系统不变量、native 协议、TSO/MVCC 算法、日志/快照格式或恢复语义。
- 不新增依赖、DTO、兼容 alias、旧新双入口或生产测试钩子。
- 代码不新增注释；迁移代码原样保留已有注释。
- 不做故障注入、mock、模拟集群或冒烟测试；验证使用具有明确断言的 Rust 单元/集成回归。

| 纳入 | 排除 |
|---|---|
| NodeContext 归属、单 Arc 共享与 context 模块 | 拆分 Config/StoreMeta 为多个 Arc |
| Router 单表、ready 阶段与复制/业务双视图 | 第二张 Peer 表或兼容注册路径 |
| Server/NodeStorage/Peer 的构造与 start/stop | 新网络协议、新 RPC 或 Service 语义 |
| bootstrap 构造资源与启动计划 | bootstrap 直接启动 Peer 或操作 Raft |
| PeerStartMode 仅作为调用参数 | 写入 NodeContext、RegionMeta 或 Peer 长期状态 |
| 身份门禁、启动失败收尾、停止与健康检查 | 日志/快照格式、成员成形算法变更 |

## 3. 目标行为

### R1：NodeContext 与 context 模块

- `context` 拥有 `NodeContext`、`StoreMeta`、`RegionMeta`、`PeerNode` 及描述校验。
- `NodeContext` 是每节点唯一的 `Config + StoreMeta` 不可变共享对象，经单 Arc 提供给 NodeStorage、Router 和 Peer。
- 它不是进程静态全局；多节点测试每节点各一份。
- context 不依赖 node、peer、raft、server 或 bootstrap；Peer 不再导入 node。
- `PeerStartMode` 不在 context；不建立第二套 PeerConfig、Region DTO 或 TopologyManager。

### R2：Router 单注册表

- Router 内部唯一 `PeerState { peer, ready }`；NodeStorage 不再持有 PeerEntry、Peer map 或独立 raft_groups。
- `stage` 在 Peer 构造后核对静态描述、本地 peer_id、Store 归属和成员描述有效性，确认 Region 唯一后以 ready=false 发布复制视图；不要求运行时 membership 已匹配。
- 复制查找忽略 ready；业务 txn/range 要求 ready 且 epoch 匹配。
- `register` 在 Peer.start 返回后核对实际完整 membership（peer、Store、通告地址）并发布 ready。
- 重复 stage/register 是 fail-fast 装配不变量破坏，不覆盖旧 Peer。

### R3：Server 与 bootstrap

- `Server::bind` 只校验并绑定 client/peer socket，不访问 Scheduler、不创建目录、不打开 DB、不创建 Raft、不 spawn 任务。
- `Server::run` 在创建任何 Peer 前取得 NodeStorage 所有权；启动 peer listener、调用 `NodeStorage.start(plan)`、监督服务/心跳/任务/组故障/停止输入，并执行共同收尾。
- bootstrap 构造 NodeContext、共享存储和启动计划；通过 `NodeStorage::new` 构造尚无 Peer 的节点；不启动 Peer、不操作 Raft、不拥有停止流程。
- 启动计划为 `BTreeMap<u64, PeerStartMode>`；bootstrap 在存储移入 NodeStorage 前依据 `config.cluster.bootstrap` 与 `SharedStorage::region_has_state(region_id)` 构造：`bootstrap && !has_state` 为 Initialize，否则为 Join。
- `SharedStorage::region_has_state` 只回答该 Region 是否有需要恢复的持久化 Raft 状态；查询失败保留来源并进入启动错误，不返回 mode、不暴露日志内部类型。

### R4：NodeStorage 生命周期

- `NodeStorage::new` 只建立资源、NodeContext 引用、Router 与 TaskSet，不创建 Peer。
- `NodeStorage::start(plan)`：
  1. 校验 plan 恰好覆盖 StoreMeta 的全部 Region；
  2. 为每个 Region 创建 RaftGroup 与 Peer，经 Router.stage 全部登记为 ready=false；
  3. 按 Region 顺序逐组调用 `Peer::start(mode, deadline)`，每组使用独立绝对期限；
  4. 每组返回并经身份/成员核对后 Router.register 发布 ready；
  5. 全部 ready 后才允许 client 门禁开放。
- 任一启动失败停止所有已创建 Peer；Server::run 负责共同 stop 尾部。
- `NodeStorage::stop` 先置 stopping，经 Router 快照调用全部 Peer.close，再逐组 Peer.stop，最后等待 TaskSet 稳定归零。

### R5：Peer 生命周期与执行

- `Peer::new` 构造 Peer 与 RaftGroup，不保存启动方式。
- `Peer::start(mode, deadline)` 在调用内选择 initialize/join，返回前复核本地 Raft 身份。
- `Peer::stop` 停止自己的 RaftGroup 并检查可观察 core 停止原因；不停止其他 Peer。
- `PeerStartMode` 只存在于 Node.start 的 plan 和 Peer.start 参数；不写入 Peer 字段。
- PeerExecution 是 peer 内部实现：请求只做 permit/admission/入队/等待；写驱动后台提案并由 StateMachine 应用；读驱动后台屏障/扫描；禁止每请求裸 spawn。TaskSet 仍是唯一位于 node/peer 边界的数据任务集合。
- 新增 `server/src/tasks.rs`；NodeStorage 用单 Arc 持有 TaskSet，Peer/PeerExecution 构造时注入。TaskSet 只纳管写队列驱动、写回执完成、读队列驱动、读批次；心跳、listener、client 服务不纳入。
- TaskSet 支持登记任务、运行期消费完成结果、停止期等待稳定空集；任一时刻只有一个结果消费者，运行期空集可被后续 spawn 唤醒，run 切 stop 时清除旧 waiter 再交接。
- 父任务先登记，子任务在父任务结束前登记；外部生产者关闭后仍允许已接纳父任务登记后续子任务。锁顺序固定为接纳门禁 → 读写队列 → TaskSet，标准锁 guard 不跨 await；正常停止不用 abort_all。
- `Peer::close` 与首次 enqueue、Waiting→Admitting、RevisionReject 重入共用同一接纳门禁。关闭后 pending 工作确定拒绝，已 admission 工作按真实结果结清，停止期间不得再产生替换提案；close 不取消已发送提案，也不提前释放底层任务 permit。

### R6：身份门禁

- Peer 构造与 Router.stage：静态 Region 描述、本地 peer_id、Store 归属、完整成员描述有效性；成形前不要求运行时 membership。
- Peer.start 返回与 Router.register：实际完整 membership（peer、Store、通告地址）与 Region 描述一致。
- 构造、start 返回、Router.register 为不变量三阶段门禁；stage 是复制入口额外的静态核对，不替代正式 register。
- 完整成员映射不只比较 voter ID。

### R7：停止、故障与错误

- 停止顺序：关闭业务/heartbeat/client → NodeStorage.stopping → 全部 Peer.close → 逐组 Peer.stop 并检查 core → 等待 TaskSet 归零 → 停止 peer listener 并等待其退出 → 清空 Router 登记。
- stopping 只豁免预期 `Fatal::Stopped`；StorageError 等其他 fatal 保真返回。
- 固定 Store 心跳 tick 在网络等待前调用 check_raft_groups；不依赖 leader、ACK 或业务请求。
- 库内部使用类型化错误；公开 BindError/RunError 不透明；anyhow 只出现在 `src/bin/server.rs`。
- 任务 panic fail-fast；普通运行失败先共同收尾；caller 取消不提前释放 permit，不重放未知写。

### R8：能力出口

- crate 根只导出 Config、CONFIG_FILE、ConfigLoadError、Server、BindError、RunError。
- NodeStorage、Peer、RaftGroup、Router、TaskSet、SchedulerClient、TSO、SharedStorage、SnapshotManager 不从 crate 根导出。
- server::raft 只经 NodeStorage 的 vote/append_entries/install_snapshot 窄入口处理复制，不取得 RaftGroup/raw OpenRaft。
- RaftGroup 删除生产 `raft()`；保留 `view()`，并新增窄能力：`metrics()`、`client_write_ff(command)`、`vote/append_entries/install_snapshot` RPC、`shutdown()`、运行期与关闭后均可调用的 `core_stop_reason()`。成形函数 `start_bootstrap/start_join` 留在 raft 模块并只使用组内私有能力。
- Peer 使用 metrics/view 构造心跳并核对身份；PeerExecution 使用 client_write_ff；NodeStorage 复制入口转交 Peer；Peer.stop 使用 shutdown 与最终停止原因。测试 raw 能力仅在 cfg(test) 测试基础设施中提供。

### R9：目标接口

```rust
pub fn Server::bind(config: Config) -> Result<Server, BindError>;
pub fn Server::client_addr(&self) -> SocketAddr;
pub async fn Server::run<F>(self, shutdown: F) -> Result<(), RunError>
where F: Future<Output = ()> + Send;

pub(crate) enum PeerStartMode { Initialize, Join }

NodeStorage::start(
    BTreeMap<u64, PeerStartMode>,
) -> Result<(), NodeStartError>;
NodeStorage::stop() -> Result<(), NodeStopError>;

Peer::start(
    PeerStartMode,
    Instant,
) -> Result<(), RaftStartError>;
Peer::close();
Peer::stop() -> Result<(), RaftStopError>;

SharedStorage::region_has_state(
    u64,
) -> Result<bool, RaftStateError>;
```

- `region_has_state` 对持久化 Raft 日志状态返回 true：存在 last log id 或 last purged log id 即视为需要恢复；不返回 mode、不暴露日志内部类型，失败保留来源。
- `PeerStartMode` 归 peer 模块；`NodeStartError`、`NodeStopError`、`NodeRuntimeError`、`RaftStopError`、`RaftStateError` 是 crate 内部类型化错误，具体变体由 Contract 固定。
- `NodeStorage::new`、Router、TaskSet、PeerExecution 的构造参数与内部签名由 Contract 按其当前资源与依赖方向固定；不得引入 NodeContext 之外的共享配置副本。
- `BTreeMap` plan 由 bootstrap 构造并移交 Server::run；NodeStorage.start 只消费，不重新读取配置或存储状态。

## 4. 验收

### AC01：NodeContext 边界

- `server/src/context.rs` 拥有 NodeContext/StoreMeta/RegionMeta/PeerNode 与描述校验。
- NodeContext 持有 Config+StoreMeta，单 Arc 共享；context 不依赖运行时上层。
- peer 不再依赖 node；不存在第二套上下文、成员 DTO 或启动方式字段。
- 证据：源码符号、依赖检查、既有描述/身份测试。

### AC02：Router 单表

- Router 唯一 `PeerState { peer, ready }`；NodeStorage 无 PeerEntry、Peer map、raft_groups。
- stage 发布复制视图，register 发布业务 ready；复制忽略 ready，业务要求 ready + epoch。
- 重复 stage/register fail-fast，不覆盖旧 Peer。
- 证据：Router/NodeStorage 单测、重复登记与 epoch 回归。

### AC03：Server 与 bootstrap 所有权

- bind 无 Scheduler/目录/DB/Raft/task 副作用。
- run 在首个活动 Peer 前取得 NodeStorage；NodeStorage.start 是 Peer 启动唯一入口。
- bootstrap 只构造资源、NodeStorage 和 plan；不启动 Peer、不操作 Raft、不持有 stop。
- plan 由 `config.cluster.bootstrap` 与 `SharedStorage::region_has_state` 决定；NodeStorage 不查询该事实。
- 证据：bootstrap/Server 单测、启动失败收尾、真实 peer listener 路径、Initialize/Join 分流。

### AC04：NodeStorage start/stop

- start 校验 plan 精确覆盖 Region；先全部 stage，后逐组 start；每组启动并核对成功后发布该组 ready，全部组 ready 后才允许开放 client 门禁。
- 部分启动失败停止全部已创建 Peer；已完成的 ready 不改变失败收尾。
- stop 覆盖 close→stop→TaskSet 归零，错误继续剩余组。
- 证据：启动计划缺失/多余、部分失败、顺序、停止聚合测试。

### AC05：Peer 生命周期

- Peer 有 new/start(mode, deadline)/stop；PeerStartMode 不成为字段。
- start 在调用内选择 initialize/join，并在返回前核对身份。
- Peer 不持 NodeStorage、不读取 Router、不拥有其他 Peer 停止权。
- 证据：Peer 单测、启动方式隔离、停止与身份门禁测试。

### AC06：身份门禁分阶段

- 构造与 stage 只核对静态描述/本地身份/Store 归属/成员描述有效性，不要求运行时 membership。
- start 返回与 register 核对实际完整 membership。
- 三阶段门禁均保留，stage 不替代 register。
- 证据：fresh-start、错误 peer/store/address、未成形 stage、成形后 register 测试。

### AC07：执行与任务语义保持

- 请求路径仍为 permit/admission/入队/等待；写驱动后台提案、StateMachine 应用；读驱动后台屏障/扫描。
- 无每请求裸 spawn；TaskSet 单消费者、空集唤醒、父子登记、锁序和聚合停止规则保持。
- 四类数据任务全部经 TaskSet 登记；运行期完成结果可消费，停止期 wait 覆盖所有后代任务并稳定归零；任务 panic/非预期取消可观察。
- `Peer.close` 与 enqueue/admission/requeue 线性化：关闭后 pending 确定拒绝，已 admission 按真实结果结清，不产生新替换提案，不取消已发送提案或提前释放 permit。
- caller 取消不提前释放 permit，不重放未知写。
- 证据：tasks/admission/cancel/read/write 既有回归。

### AC08：停止、健康与错误

- 正常停止与运行失败复用一次 NodeStorage.stop；client/listener/TaskSet/Peer 顺序正确。
- 固定 Store 心跳 tick 在无业务请求时仍检查组故障；stopping 不屏蔽非预期 fatal。
- 库内无 anyhow；BindError/RunError 不透明且保留 source。
- 证据：停止/故障/心跳/错误来源测试。

### AC09：公共能力出口

- crate 根只导出 Spec R8 所列类型；NodeStorage/Router/Peer/RaftGroup/TaskSet 等不可从外部取得。
- server::raft 不取得 RaftGroup；生产 raw getter 删除，metrics/client_write_ff/RPC/shutdown 窄接口覆盖全部生产调用。
- 证据：lib.rs 导出审阅、调用方检索、复制入口与 raw getter 残留检查。

### AC10：范围保持与最终验证

- 不修改 native 协议、TSO/MVCC、Raft 成员算法、日志/快照格式或恢复语义。
- 不新增依赖、兼容 shim、生产测试开关、注释或故障注入/冒烟测试。
- `cargo test --locked -p server`、`cargo clippy --locked --workspace --all-targets -- -D warnings`、`cargo +nightly fmt --all -- --check`、`cargo test --locked --workspace` 通过。
- 证据：本次真实验证输出、模块依赖与残留接口检查。

## 5. 任务分解

最终交付仍是一次性生命周期切换；为控制审查和执行边界，实施拆成六个顺序 Contract。中间任务可以保持编译，但 TASK-005 完成前不得发布旧新双公共入口，TASK-006 负责全量收口：

| Task | 边界 | 主要 AC |
|---|---|---|
| TASK-001 | context 静态类型、NodeContext 与心跳 DTO 归属 | AC01、AC06 |
| TASK-002 | 节点级 TaskSet 与 PeerExecution 四类任务纳管 | AC07 |
| TASK-003 | 本地启动状态查询与 RaftGroup 窄能力 | AC03、AC09 |
| TASK-004 | Router 单表、NodeStorage/Peer 生命周期与接纳关闭 | AC02、AC04、AC05、AC06、AC07 |
| TASK-005 | bootstrap/Server/public API 一次性切换与聚合收尾 | AC03、AC08、AC09 |
| TASK-006 | 调用方回归、活文档、残留接口与统一验证 | AC01–AC10 |

- 依赖：ADR-061 接受；本 Spec 批准；对应 Contract READY；Stage 16 保持活动。
- Task 顺序为 TASK-001 → TASK-006；TASK-005 是对外行为唯一切换点。
- 精确文件、符号、权限、停止条件和验证映射由各 [Task Contract](../task-contract/TASK-001.md) 维护。

## 6. 已知限制

- 本 Spec 不实施代码，也不声称现有实现已完成迁移。
- READY Contract 是后续实施门禁，不构成验收通过；Stage 16 在实现和 Contract 完成前不得封版。
- OpenRaft 私有 worker/快照 I/O/最后 DB 引用的释放边界仍按固定版本事实，不新增同进程重开保证。
