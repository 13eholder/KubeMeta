# ADR-075：NodeStorage 统一管理 Scheduler Worker、单 Region 心跳流与删除 readiness

## 状态

已接受；2026-11-05 已实现。

## 日期

2026-11-05

## 上下文

[ADR-072](ADR-072-scheduler-conversion-boundary.md) 与 [ADR-074](ADR-074-scheduler-client-fail-fast.md) 之后，Client 已经只暴露远端拒绝、传输失败 fail-fast，但仍有以下结构问题：

- `Client::run` 同时持有传输、worker 监督与四个 worker 的 JoinSet；NodeStorage 只观察心跳状态，不拥有调度器 worker。
- TSO worker 直接持有 `SchedulerClient<Channel>`，绕过 Client；Client 不是与 scheduler 交互的唯一入口。
- Region heartbeat 每个 Region 一条流、一个 worker；Region 数量大时流与任务数量线性增长。
- `ControlPlaneReadiness` 要求本地 Leader Region 的当前观察身份收到 ACK 后才打开 client listener。为此需要 ACK 通道、观察代际、流代际与 readiness 校验；但它只延迟 listener，不提供安全保证。
- 重试/失败计数分散在 worker 内，失败界限与 Client 调用语义脱节。

2026-11-05 用户裁决：

- 删除 readiness；
- Region heartbeat 使用单条共享流；
- Store 与 Region 心跳各一个 worker；
- Worker 由 NodeStorage 统一管理，每个 worker 具有 `new/run/handle/stop`；
- 任务使用具体类型，不提取公共 Task 枚举或 trait；
- 地址发现 worker 一并纳入 NodeStorage；
- 错误集群全局 fail-fast，超时不重试；
- retry 机制放在 Client 层。

TinyKV 的 `kv/util/worker/worker.go`、`kv/raftstore/runner/scheduler_task.go` 与 `kv/raftstore/scheduler_client/client.go` 提供了同构参考：worker 循环接收任务并调用 `Handle`，sender 放在共享 context，所有 Region 共用一条 heartbeat 流；本项目不照搬其无类型 `Task` 与 fire-and-forget 错误语义。

## 决定

### 1. 删除 readiness

删除 `ControlPlaneReadiness`、`ObservationIdentity`、`RegionObservation.generation`、`observe_generation`、ACK 通道、`readiness_for`、`publish_readiness`、`readiness_matches`、`ClientRunError::ReadinessClosed` 与 `Server::run` 的 readiness gate。

`Server::run` 在 `NodeStorage::start` 成功返回后直接 `client_socket.listen()`，不再等待 Scheduler ACK。`HeartbeatState` 简化为：

```rust
enum HeartbeatState {
    Pending,
    Active {
        store: StoreHeartbeat,
        regions: BTreeMap<u64, RegionHeartbeat>,
    },
}
```

理由：readiness 不提供安全保证。Store 与 Region 拓扑在 bootstrap 阶段已经提交；Raft term/epoch 拒绝旧 Leader；Scheduler Leader 运行态是异步更新的，客户端已有重试预算；Scheduler 不可达时 fail-fast 会终止节点。删除后只损失启动期短暂 no-leader/NotLeader 可见性。

### 2. Client 成为唯一 Scheduler 交互体

- TSO 流、打开/收发/校验逻辑移入 `scheduler.rs`；`tso.rs` 不再持有 `SchedulerClient<Channel>`。
- `RegionHeartbeatSession` 由 Client 创建并持有，所有 Region 共用一条 bidi 流。
- 删除 `Client::run` 与 Client 内的 worker 监督；Client 只保留连接、请求能力、重试策略与会话状态。
- `RemoteRejection` 重命名为 `SchedulerError`；它只表示远端业务拒绝。

### 3. Region heartbeat 单流与响应关联

- `Client::open_region_heartbeat()` 返回唯一 `RegionHeartbeatSession`。
- 发送为 fire-and-forget：worker 的 `handle` 只把心跳写入请求流，不等待 ACK；请求通道满时丢弃该样本，避免阻塞响应读取。
- worker 同时读取响应流，用于校验 cluster、发现流结束/传输失败、统计业务拒绝。
- 会话维护发送顺序 FIFO：成功响应按 `region_id` 校验并回填；错误响应 `region_id == 0`，按 FIFO 归属到最早在途 Region。
- 每个 Region 维护连续失败计数；成功清零，连续 5 次失败返回 fatal。
- 失败且未满 5 次时，向 producer 返回 `Retry { region_id, due: now + 1s }`；producer 到期后从最新 `HeartbeatState` 取该 Region 的心跳重发。退避与失败界限在 Client 会话；最新输入由 producer 提供，避免重发旧 Leader/旧 epoch。
- 错误集群响应全局 panic；流结束、传输失败、超时 panic。

### 4. Worker 结构与归属

四个具体 I/O worker，均持有 `Client`，均提供 `new/run/handle/stop`，不提取公共 base trait；另有不持有 `Client` 的 `RegionHeartbeatScheduler` producer，同样由 NodeStorage 管理：

| Worker | 任务输入 | 回复 | 说明 |
|---|---|---|---|
| `TsoWorker` | `RevisionRequest` | `oneshot` | 直接调用 `Client::tso_allocate/tso_peek` |
| `StoreHeartbeatWorker` | 定时与 `HeartbeatState` | 无 | 调用 `Client::register_store/store_heartbeat` |
| `RegionHeartbeatWorker` | `RegionHeartbeat` | 无 | 驱动单流 session 与重试期限 |
| `AddressWorker` | `PeerAddressRequest` | `oneshot` | 调用 `Client::get_store` |

`run` 负责 select stop、任务和（Region worker 的）响应/重试期限；`handle` 处理单条任务；`stop` 是 `run` 退出时的清理（关闭 receiver、结清 pending reply）。外部停止通过 `NodeStorage` 持有的 watch sender 通知，不在 worker 外部直接调用 `stop`。

NodeStorage 持有 worker 的 `JoinSet`，`start` 启动；独立 `stop_scheduler_workers()` 通知并 drain，返回 `SchedulerStop { failure, panic }`。既有 `NodeStorage::stop` 继续返回 `Result<(), NodeRuntimeError>`，保留 `DataTasks`/`GroupFatal` 出口。`Server::run` 在 `node.start` 等待阶段与服务循环都消费 `next_scheduler_exit()`；worker 失败时立即取消启动等待并进入统一停止。panic payload 由 `next_scheduler_exit`/`stop_scheduler_workers` 交回 Server，并入既有 `StopOutcome.panic`，在数据任务、Raft、client transport 与 peer listener 收尾后统一重抛；不在 drain 方法内提前 unwind。

### 5. 共享 sender

`NodeContext` 增加 `SchedulerHandle`：

```rust
struct SchedulerHandle {
    revisions: mpsc::Sender<RevisionRequest>,
    addresses: mpsc::Sender<PeerAddressRequest>,
}
```

`Peer::new`、`PeerExecution` 与 `create_raft` 不再接收 sender 参数，统一从 `Arc<NodeContext>` 取。Region heartbeat sender 由 Node 侧 producer 持有，不进入 NodeContext；Store heartbeat 由 worker 自己的定时器驱动。

### 6. Retry 放在 Client

不建立泛化 `RetryClient`。基础 Client 一次尝试；按能力放置策略：

- `Client::register_store`、`Client::store_heartbeat`：5 次、1s 退避；`StoreNotFound` 在同一预算内先 `put_store` 再重试。
- Region heartbeat：会话失败计数 + producer 1s 后按最新状态重发；5 次失败 fatal。
- TSO、地址发现、bootstrap：不重试；TSO/地址保留调用方 deadline，bootstrap 保留 typed error 控制流。
- 传输失败、超时、错误集群继续 panic，不进入 retry。

理由：`get_region` 的 `RegionNotFound` 是首次 Bootstrap 控制流，`get_store` 的 `StoreNotFound` 是 Raft 地址发现结果，泛化重试会隐藏这些语义；只有 store/region heartbeat 需要退避与失败界限。

## 考虑的替代方案

### 保留 readiness

优点是 client listener 不会在 Scheduler 尚未记录 Leader 时打开。拒绝原因：不提供安全保证，却引入 ACK 关联、观察代际与流代际；客户端本身已按预算重试；删除后启动更简单。

### 保留每 Region 一条流

优点是故障隔离、启动 ACK 并行。拒绝原因：流与 worker 数量随 Region 线性增长；用户选择单流。单流在 Region 数量极大时受服务端单流串行处理限制，本 ADR 记录该风险；若基准显示瓶颈，再以固定分片数扩展，不改变本 ADR 的 Client/worker 分层。

### 泛化 RetryClient

拒绝原因：四个操作的错误语义不同，泛化重试会吞掉控制流错误；重试策略应随能力放置。

### 字面闭包任务

拒绝原因：`Box<dyn for<'a> FnOnce(&'a mut Client) -> BoxFuture<'a, ()>>` 需要每任务堆分配与 boxed future，TSO 处于写路径；类型擦除后任务集合不可静态检查。使用具体类型 + `oneshot` 与 TinyKV 的 typed task struct 等价。

## 后果

- 删除 readiness、ACK 通道、观察代际与 per-Region 流；启动路径缩短。
- 单流 Region heartbeat 减少流与任务数量，但存在单流队头阻塞与服务端串行处理上限；需要规模基准，必要时固定分片。
- NodeStorage 成为调度器 worker 的唯一 owner；`Client::run` 删除，`ClientRunError` 的 worker 监督变体迁移到 NodeStorage。
- `HeartbeatConfig` 删除，`SchedulerConfig` 的两个心跳间隔字段、默认值、零值校验与 `with_heartbeat_intervals` 一并删除；周期改为 `STORE_HEARTBEAT_INTERVAL=10s`、`REGION_HEARTBEAT_INTERVAL=60s` 常量。使用 20ms 心跳的测试需改用生产常量并调整等待上限。
- `NodeContext` 增加 sender，约 20 处测试字面量已更新；`NodeStorage::new` 的 revision/地址 receiver 收束为 `SchedulerPorts`。
- 已同步 `invariants.md` 的 Client/worker 所属与心跳失败边界、`module-boundaries.md` 的模块职责/依赖白名单、`request-flow.md` 的启动/心跳/监督叙述；实现后已核对代码与活文档一致。
- 失败检测：`StoreNotFound` 通过 1s 退避在约 5s 内重登；Region 业务拒绝通过 1s 重试在约 5s 内达到 5 次；传输失败立即终止。
