# Scheduler Client、Worker 与单流心跳规格

**版本**：R1
**状态**：2026-11-05 用户批准，已实现
**日期**：2026-11-05

依据：[ADR-075](../docs/adr/ADR-075-scheduler-workers-and-single-heartbeat-stream.md)、[ADR-074](../docs/adr/ADR-074-scheduler-client-fail-fast.md)、[ADR-072](../docs/adr/ADR-072-scheduler-conversion-boundary.md)。

## S1：目标与边界

把 Scheduler 客户端收敛为唯一交互体；TSO、Store 心跳、Region 心跳与地址发现各自成为 NodeStorage 管理的独立 worker；Region 心跳使用一条共享 bidi 流；删除启动 readiness。

行为约束：

- 错误集群响应全局 panic；超时不重试；传输失败、流结束、非 Up Store 状态 panic。
- 远端业务拒绝返回 `SchedulerError`，不 panic，由调用方或 worker 按能力处理。
- Store 心跳在 Client 内重试 5 次、1s 退避；Region 心跳失败按 Region 计数，5 次 fatal，producer 1s 后按最新状态重发。
- 不修改 proto、scheduler 服务端与 Go 客户端。

不包含：Region 心跳固定分片、跨 Store 原子开门、历史行为兼容。

## S2：模块与文件布局

| 文件 | 内容 |
|---|---|
| `server/src/scheduler.rs` | `Client`、`SchedulerError`、`RegionHeartbeatSession`、`TsoStream`、`store_heartbeat`/`register_store`、`tso_allocate`/`tso_peek`、`connect`、`cluster_id` |
| `server/src/scheduler/convert.rs` | wire 域类型、`From`、信封校验、`SchedulerError` 映射、TSO 数值合同、Region 心跳请求构造 |
| `server/src/scheduler/tso.rs` | `TsoWorker` |
| `server/src/scheduler/heartbeat.rs` | `StoreHeartbeatWorker`、`RegionHeartbeatWorker`、`RegionHeartbeatScheduler`（producer） |
| `server/src/scheduler/discovery.rs` | `AddressWorker` |
| `server/src/context.rs` | `NodeContext` 增加 `SchedulerHandle` |
| `server/src/node.rs` | NodeStorage 持有 `Client` 与 worker JoinSet；启动/停止/失败暴露 |
| `server/src/bootstrap.rs` | 创建 channel 与 `SchedulerHandle`；不再返回 Client/worker channel |
| `server/src/server.rs` | 删除 readiness gate；node.start 后直接 client listen |
| `server/src/peer.rs`、`server/src/raft.rs` | 从 `NodeContext` 取 revision/address sender |
| `server/tests/unit/**`、`server/tests/server.rs` | 同步夹具、删除 readiness/代际用例、新增 worker/重试用例 |

删除：`Client::run`、`HeartbeatConfig`、`ControlPlaneReadiness`、`ObservationIdentity`、`RegionObservation`、`readiness_for`、`publish_readiness`、`readiness_matches`、`HeartbeatAck`、`ClientRunError::ReadinessClosed`。

固定常量：

```rust
const STORE_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);
const STORE_HEARTBEAT_RETRY: Duration = Duration::from_secs(1);
const STORE_HEARTBEAT_MAX_ATTEMPTS: u32 = 5;
const REGION_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(60);
const REGION_HEARTBEAT_RETRY: Duration = Duration::from_secs(1);
const REGION_HEARTBEAT_MAX_FAILURES: u32 = 5;
const REGION_HEARTBEAT_BUFFER: usize = 64;
```

同步删除 `SchedulerConfig` 的 `store_heartbeat_interval_ms`、`region_heartbeat_interval_ms`、对应默认值/零值校验，以及 `Config::with_heartbeat_intervals`。配置不再接受这两个字段；测试中 20ms 心跳改为生产常量，`test_scheduler_transport_failure_is_fatal` 的等待上限需按 Store 心跳周期调整。

## S3：Client 合同

### 基础能力

```rust
pub(crate) struct Client {
    inner: SchedulerClient<Channel>,
    cluster_id: u64,
    tso: Arc<tokio::sync::Mutex<Option<TsoStream>>>,
}

impl Client {
    pub(crate) async fn connect(endpoint: SocketAddrV4) -> Result<Self, SchedulerError>;
    pub(crate) fn cluster_id(&self) -> u64;

    pub(crate) async fn alloc_id(&mut self, count: u32) -> Result<IdRange, SchedulerError>;
    pub(crate) async fn put_store(&mut self, store: &Store) -> Result<(), SchedulerError>;
    pub(crate) async fn bootstrap(&mut self, input: &BootstrapInput) -> Result<(), SchedulerError>;
    pub(crate) async fn get_region(&mut self, key: Bytes) -> Result<RegionRoute, SchedulerError>;
    pub(crate) async fn get_region_by_id(&mut self, region_id: u64) -> Result<RegionRoute, SchedulerError>;
    pub(crate) async fn get_all_stores(&mut self) -> Result<Vec<Store>, SchedulerError>;
    async fn get_store(&mut self, store_id: u64) -> Result<Store, SchedulerError>;

    pub(crate) async fn register_store(&mut self, store: &Store) -> Result<(), SchedulerError>;
    pub(crate) async fn store_heartbeat(&mut self, store: &Store, input: &StoreHeartbeat) -> Result<(), SchedulerError>;

    pub(crate) async fn tso_allocate(&self, count: NonZeroU32, min_revision: i64) -> Result<TsoRange, SchedulerError>;
    pub(crate) async fn tso_peek(&self, min_revision: i64) -> Result<i64, SchedulerError>;
    pub(crate) async fn open_region_heartbeat(&self) -> RegionHeartbeatSession;
}
```

- unary、发现与 Region 响应等待使用 `REQUEST_DEADLINE = 10s`，由 `timed`/队首期限包裹，超时 panic。
- TSO 使用 `RevisionRequest.deadline`，地址发现使用 `PeerAddressRequest.deadline`，拓扑使用本地 5s 期限；外层期限到期先取消 Client future 并返回对应 typed failure，不转成 Client 通信超时 panic。
- `validate` 在 `cluster_id` 不一致时 panic；header 缺失 panic；`header.error` 转 `SchedulerError`。
- 解码使用 owned `From`；编码使用 `From<&T>`。
- `get_store` 保持私有，仅供 `AddressWorker` 查询复制地址。
- `put_store` 供 bootstrap 单次调用；`register_store` 为带重试的 store 注册。

### TSO 会话

- `TsoStream` 与 `open_tso_stream` 私有在 `scheduler.rs`。
- `tso_allocate`/`tso_peek` 在同一流上请求/响应；调用方 future 被取消时，流槽位保持 `None`，下次重开。
- 业务拒绝返回 `SchedulerError`；传输/流失败 panic；调用方 deadline 到期返回 `RevisionFailure::DeadlineExceeded`；不重试。
- `tso.rs` 不出现 `SchedulerClient`、`Channel`、`Streaming` 或 `native::` I/O 类型。

### Store 心跳重试

```text
register_store:
  last = None
  for attempt in 1..=5:
    put_store -> Ok => return Ok
              -> Err(e) => last = e; if attempt < 5 { sleep 1s }
  return Err(last)

store_heartbeat:
  last = None
  for attempt in 1..=5:
    store_heartbeat -> Ok => return Ok
                     -> Err(StoreNotFound) =>
                          put_store -> Ok => return Ok
                                    -> Err(e) => last = e
                     -> Err(other) => last = other
    if attempt < 5 { sleep 1s }
  return Err(last)
```

- 一次 attempt 先执行心跳；`StoreNotFound` 时同一 attempt 内重登，重登成功即本次 attempt 成功。
- 重登失败或普通业务拒绝都会消耗该 attempt，并统一经过 1s 退避；最终错误为最后一次失败来源。
- 每次 RPC 仍受 `REQUEST_DEADLINE`。传输/超时 panic。

### Region heartbeat 会话

```rust
struct PendingRegionHeartbeat {
    region_id: u64,
    deadline: Instant,
}

pub(crate) struct RegionHeartbeatSession {
    cluster_id: u64,
    requests: mpsc::Sender<native::RegionHeartbeatRequest>,
    responses: Streaming<native::RegionHeartbeatResponse>,
    pending: VecDeque<PendingRegionHeartbeat>,
    failures: BTreeMap<u64, u32>,
}

pub(crate) enum RegionHeartbeatEvent {
    Accepted { region_id: u64 },
    Retry { region_id: u64 },
    Failed { region_id: u64, source: SchedulerError },
}

impl RegionHeartbeatSession {
    pub(crate) fn try_send(&mut self, input: RegionHeartbeat) -> bool;
    pub(crate) async fn next_event(&mut self) -> RegionHeartbeatEvent;
}
```

- 单条 bidi 流，所有 Region 共用；请求通道容量 `REGION_HEARTBEAT_BUFFER`（64）。
- `try_send`：先 `try_send` 请求；成功后才把 `PendingRegionHeartbeat { region_id, deadline: now + REQUEST_DEADLINE }` 压入 `pending` 并返回 true。请求通道满时返回 false，worker 丢弃本次样本；不得阻塞响应读取。发送通道关闭时 panic。
- `next_event`：读取一条响应，按 FIFO 弹出队首。
  - 存在在途请求时，`next_event` 只以队首的绝对 `deadline` 等待响应；超时 panic。空闲（`pending` 为空）时不受 `REQUEST_DEADLINE` 限制，但流结束仍 panic。其他任务或中间响应到达不得延长队首期限。
  - 成功且 `response.region_id` 与队首一致：清零该 Region 失败计数，返回 `Accepted`；不一致 panic。
  - 错误响应（`region_id == 0`）：按队首归属；计数 +1；未满 5 次返回 `Retry`，达到 5 次返回 `Failed`。
  - 流结束/传输失败 panic；错误集群 panic。
- worker 的 `run` 在 `pending` 非空时必须持续轮询 `next_event`；`try_send` 不等待，因此不会阻塞响应读取。
- 会话不保存心跳负载；producer 负责 1s 后从最新状态重发 `Retry` 的 Region。

## S4：Worker 合同

四个具体类型，均不实现公共 trait。

### TsoWorker

```rust
struct TsoWorker {
    client: Client,
    requests: mpsc::Receiver<RevisionRequest>,
    stop: watch::Receiver<bool>,
}

impl TsoWorker {
    fn new(client: Client, requests: mpsc::Receiver<RevisionRequest>, stop: watch::Receiver<bool>) -> Self;
    async fn run(mut self) -> Result<(), ClientRunError>;
    async fn handle(&mut self, request: RevisionRequest);
    async fn stop(&mut self);
}
```

- `run` select stop 与 requests；`handle` 调用 `tso_allocate`/`tso_peek`，通过 `oneshot` 回写，处理 reply 关闭与 stop。
- 调用方 deadline 到期返回 `RevisionFailure::DeadlineExceeded`，不得改成节点 panic；TSO 不重试。
- `stop` 关闭 receiver，未处理请求回 `RevisionFailure::Closed`。

### StoreHeartbeatWorker

```rust
struct StoreHeartbeatWorker {
    client: Client,
    store: Store,
    observations: watch::Receiver<Arc<HeartbeatState>>,
    stop: watch::Receiver<bool>,
}

impl StoreHeartbeatWorker {
    fn new(client: Client, store: Store, observations: watch::Receiver<Arc<HeartbeatState>>, stop: watch::Receiver<bool>) -> Self;
    async fn run(mut self) -> Result<(), ClientRunError>;
    async fn handle(&mut self);
    async fn stop(&mut self);
}
```

- `run` select stop、状态变化与下次到期时间；`handle` 依据 Pending/Active 调用 `register_store` 或 `store_heartbeat`。
- 失败计数与退避在 Client；worker 仅记录 degraded/recovered 日志并在最终错误时返回 `ClientRunError::StoreHeartbeat`。
- 成功后的下次到期为 `STORE_HEARTBEAT_INTERVAL`（10s）。

### RegionHeartbeatWorker

```rust
struct RegionHeartbeatWorker {
    client: Client,
    session: Option<RegionHeartbeatSession>,
    tasks: mpsc::Receiver<RegionHeartbeat>,
    retry_tx: mpsc::Sender<RegionRetry>,
    stop: watch::Receiver<bool>,
}

struct RegionRetry {
    region_id: u64,
    due: Instant,
}

impl RegionHeartbeatWorker {
    fn new(client: Client, tasks: mpsc::Receiver<RegionHeartbeat>, retry_tx: mpsc::Sender<RegionRetry>, stop: watch::Receiver<bool>) -> Self;
    async fn run(mut self) -> Result<(), ClientRunError>;
    async fn handle(&mut self, input: RegionHeartbeat);
    async fn stop(&mut self);
}
```

- `run` 在首次任务时调用 `open_region_heartbeat`，随后 select stop、tasks 与 session 响应。
- `handle` 只调用 `session.try_send`，不等待；响应由 `run` 处理为 `Accepted/Retry/Failed`。
- `Retry` 通过 `retry_tx` 发回 producer；`Failed` 返回 `ClientRunError::RegionHeartbeat`。
- `stop` 丢弃 session，关闭 receiver。

### RegionHeartbeatScheduler（producer）

```rust
struct RegionHeartbeatScheduler {
    observations: watch::Receiver<Arc<HeartbeatState>>,
    tasks: mpsc::Sender<RegionHeartbeat>,
    retries: mpsc::Receiver<RegionRetry>,
    stop: watch::Receiver<bool>,
    due: BTreeMap<u64, Instant>,
}

impl RegionHeartbeatScheduler {
    fn new(observations: watch::Receiver<Arc<HeartbeatState>>, tasks: mpsc::Sender<RegionHeartbeat>, retries: mpsc::Receiver<RegionRetry>, stop: watch::Receiver<bool>) -> Self;
    async fn run(mut self) -> Result<(), ClientRunError>;
    async fn handle(&mut self);
    async fn stop(&mut self);
}
```

- `run` select stop、observations、retries 与最近期限；`handle` 从最新 `HeartbeatState` 选择本地 Leader Region，按 `REGION_HEARTBEAT_INTERVAL` 与 retry due 发送任务。
- retry 任务使用最新心跳，不保存旧的 `RegionHeartbeat` 负载；Region 不再本地 Leader 时跳过。
- producer 不持有 `Client`，由 NodeStorage 管理；它是四个 I/O worker 之外的调度 task。

### AddressWorker

```rust
struct AddressWorker {
    client: Client,
    requests: mpsc::Receiver<PeerAddressRequest>,
    stop: watch::Receiver<bool>,
}
```

- `handle` 调用 `get_store`，按 `request.deadline` 超时映射 `PeerAddressFailure::DeadlineExceeded`，业务拒绝映射 `StoreNotFound`/`InvalidResponse`。
- `stop` 关闭 receiver，未处理请求回 `Closed`。

## S5：NodeContext、NodeStorage 与 Server

### NodeContext

```rust
pub(crate) struct NodeContext {
    pub(crate) config: Config,
    pub(crate) store_meta: StoreMeta,
    pub(crate) scheduler: SchedulerHandle,
}

pub(crate) struct SchedulerHandle {
    pub(crate) revisions: mpsc::Sender<RevisionRequest>,
    pub(crate) addresses: mpsc::Sender<PeerAddressRequest>,
}
```

- `Peer::new`、`PeerExecution::new`、`create_raft` 删除 sender 参数，从 `ctx.scheduler` 克隆。
- 测试构造通过统一 helper 创建 dummy channel；不在测试中引入真实 Scheduler。

### NodeStorage

```rust
pub(crate) struct NodeStorage {
    // 既有字段
    scheduler_workers: tokio::sync::Mutex<JoinSet<(&'static str, Result<(), ClientRunError>)>>,
    scheduler_stop: watch::Sender<bool>,
    scheduler: Client,
    store: Store,
    revision_rx: mpsc::Receiver<RevisionRequest>,
    address_rx: mpsc::Receiver<PeerAddressRequest>,
    region_tasks_tx: mpsc::Sender<RegionHeartbeat>,
    region_tasks_rx: mpsc::Receiver<RegionHeartbeat>,
    region_retry_tx: mpsc::Sender<RegionRetry>,
    region_retry_rx: mpsc::Receiver<RegionRetry>,
}
```

- `start` 先 spawn 四个 I/O worker（TSO、Store、Region、Address）与 `RegionHeartbeatScheduler`，再启动 Raft 组。
- `next_scheduler_exit` 等待 `JoinSet::join_next`，返回：

  ```rust
  enum SchedulerExit {
      Failed(ClientRunError),
      Panicked(Box<dyn Any + Send>),
  }
  ```

  `Server::run` 将 `Failed` 映射为既有 `RunFailure::ClientRun`；`Panicked` 保存 payload，进入统一停止，不得在 worker 退出点直接 `resume_unwind`。
- 新增独立方法：

  ```rust
  struct SchedulerStop {
      failure: Option<ClientRunError>,
      panic: Option<Box<dyn Any + Send>>,
  }

  impl NodeStorage {
      async fn stop_scheduler_workers(&self) -> SchedulerStop;
  }
  ```

  `stop_scheduler_workers` 先 `scheduler_stop.send_replace(true)`，再 drain worker；只返回失败与 panic，不重抛。
- 既有 `NodeStorage::stop(&self) -> Result<(), NodeRuntimeError>` 保留，继续传播 `DataTasks`/`GroupFatal`，不负责 scheduler worker drain。
- `Server::finalize_stop` 顺序：drain 外层 server workers → `node.stop_scheduler_workers()`，把 `failure` 映射为 `RunFailure::ClientRun`、`panic` 暂存 → `node.stop()` 合并既有 Node 错误 → 继续 client transport/peer listener 收尾 → 最后统一重抛暂存 panic。
- `Client::run` 删除；`ClientRunError` 仅保留 worker 级错误。

### Server

- 删除 `ready_tx/ready_rx` 与 readiness gate 循环。
- `node.start` 成功后直接 `client_socket.listen`，随后进入服务循环。
- `node.start` 的等待 select 必须同时消费 `node.next_scheduler_exit()`：worker 在 Raft 启动期间失败或 panic 时，立即设置停止、继续等待启动 future 完成资源交接，再进入统一停止；不得等到服务循环才消费。
- 服务循环同样新增 `node.next_scheduler_exit()` 分支；失败或 panic 走统一停止。
- `AssembledNode` 不再返回 `client`、`revision_tx/address_tx`、`heartbeat_rx`；`ready_rx` 删除。

## S6：readiness 删除与启动顺序

```text
assemble（Client 连接、拓扑、持久化）
→ NodeStorage 构造（持有 Client、channel、worker 状态）
→ peer listen
→ NodeStorage::start：spawn scheduler workers → stage/start Raft 组
→ client listen（不再等待 ACK）
→ 服务循环
```

- `HeartbeatState::Active` 直接包含 `BTreeMap<u64, RegionHeartbeat>`。
- `NodeStorage::observe` 删除 generation 计算与 `RegionObservation` 包装。
- 旧 readiness/代际测试删除；不得以发送成功代替 ACK 判定，因为 ACK 概念已删除。

## S7：失败与重试语义

| 情况 | 行为 |
|---|---|
| transport/流打开/流读取失败 | panic |
| unary/发现/Region 响应等待超时 | panic |
| TSO/地址/拓扑外层期限到期 | typed failure；TSO/地址不重试 |
| 错误集群响应 | panic |
| TSO 业务拒绝 | `SchedulerError` 返回调用方，不重试 |
| 地址发现业务拒绝 | 映射 `PeerAddressFailure`，不重试 |
| Store 业务拒绝 | Client 内 5 次/1s；`StoreNotFound` 先重登 |
| Region 业务拒绝 | FIFO 归属；连续 5 次 fatal；1s 后按最新状态重发 |
| Store 状态非 Up | panic |
| Worker 非预期退出 | NodeStorage 返回 `ClientRunError`，Server 统一停止 |

## S8：测试与验收

必须删除：

- readiness/观察代际/ACK 用例；
- 每 Region 一条流的假设用例；
- `Client::run` 监督用例。

必须新增或改写：

- Client 单次请求超时/传输失败 panic 用例；
- `register_store`/`store_heartbeat` 5 次退避与 `StoreNotFound` 重登用例；重登失败时最终 source 为重登错误；
- Region 单流两个 Region 交替发送与成功响应关联用例；
- Region 流空闲不超时、有在途请求时队首绝对期限到期 panic、任务到达不延长队首期限、迟到响应不配给下一请求的用例；
- 错误响应 FIFO 归属、连续 5 次失败 fatal、成功清零用例；
- 1s 后 producer 使用最新状态重发用例；
- Scheduler worker 在 `node.start` 等待期间失败/panic 时取消启动并进入统一停止的用例；
- scheduler panic payload 在资源收尾后才重抛的用例；
- 四个 worker 的 `stop` 结清 pending reply 用例；
- NodeStorage `next_scheduler_exit`/stop drain 用例；
- 删除 readiness 后 client listener 在 `node.start` 后直接开放的用例；
- `SchedulerHandle` 替换 sender 参数后的完整 workspace 编译与既有用例。

验收：

1. `cargo test --workspace` 全绿。
2. `cargo clippy -p server --all-targets` 无新增告警。
3. `grep -rn "ControlPlaneReadiness\|ObservationIdentity\|HeartbeatAck\|ClientPolicy" server/src` 无命中。
4. `grep -rn "SchedulerClient<Channel>" server/src/scheduler*` 仅命中 `scheduler.rs`。
5. `Client::run` 不存在；scheduler worker 只由 NodeStorage spawn。
6. readiness gate 删除后，scheduler 未 ACK 时 client listener 仍可接受连接。
7. `SchedulerConfig` 不再含两个心跳间隔字段；`with_heartbeat_intervals` 删除；常量周期生效。
8. `NodeStorage::stop` 不提前 `resume_unwind`；panic 由 Server 在完整收尾后统一重抛。

## S9：实施顺序

1. 重命名 `RemoteRejection` → `SchedulerError`，全局 fail-fast 校验，删除 `Envelope` 与异集群重发。
2. 删除 readiness 与代际/ACK 类型；简化 `HeartbeatState`。
3. 把 TSO 流与 store 重试移入 Client；删除 `Client::run`。
4. 建立四个 worker 与 NodeStorage 管理；迁移 sender 到 `NodeContext`。
5. 单流 Region session、FIFO 失败归属、producer 1s 重发。
6. 重写测试与验收。
7. 实现完成后同步 `request-flow.md`、`module-boundaries.md` 与 Stage 024 实然/差异。

## S10：已知风险

- 单流 Region heartbeat 在 Region 数量极大时受服务端逐条处理限制；若基准显示瓶颈，增加固定分片，不改变 Client/worker 分层。
- 删除 readiness 后，启动期客户端可能看到短暂 no-leader/NotLeader；按既有重试预算处理。
- 删除心跳间隔配置后，现有部署配置中的两个字段会被 `deny_unknown_fields` 拒绝；测试的 20ms 心跳改为生产周期，`test_scheduler_transport_failure_is_fatal` 最坏等待约一个 Store 周期，需调整超时上限。
- `NodeContext` 增加 sender 会触及约 20 处测试构造；统一 helper 控制重复。
- `SchedulerError` 重命名与 `Envelope` 删除会同步影响转换测试，需一次性迁移。
