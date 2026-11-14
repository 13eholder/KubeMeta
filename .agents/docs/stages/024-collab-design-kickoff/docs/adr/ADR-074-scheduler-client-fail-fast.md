# ADR-074：Scheduler 客户端 fail-fast 与单一错误面

## 状态

已接受；异集群响应处理、worker 归属与启动 readiness 由 [ADR-075](ADR-075-scheduler-workers-and-single-heartbeat-stream.md) 取代。

## 日期

2026-11-05

## 上下文

[ADR-072](ADR-072-scheduler-conversion-boundary.md) 把 `scheduler.proto` 的域类型与转换收敛到 `scheduler/convert.rs` 后，`scheduler::Client` 仍保留 `Error` 枚举、`is_retryable`、按调用方透传的 deadline、`ClientPolicy` 与多套重试分支。实际使用中：

- `Error::Transport`/`DeadlineExceeded` 等变体只在 Client 内部产生，调用方无法基于它们做不同决策；传输失败、超时和流结束都意味着控制面不可用。
- `connect` 需要同时接收字符串地址与 `ClientPolicy`，但唯一调用方只传 `SocketAddrV4` 和默认策略。
- unary、TSO 与 region heartbeat 各自维护 deadline 与重试状态，重复且难以保持同一失败边界。
- 转换边界已经上提信封校验，但解码仍存在不必要的负载复制。

2026-11-05 用户裁决：对外错误只保留远端业务拒绝；传输、超时、流关闭与非 Up Store 状态直接 fail-fast；deadline 收敛为单一常量；异集群响应不向上返回。

## 决定

### 错误面

删除 `scheduler::Error`、`is_retryable` 与 `Error` 的传输/超时/集群/Store 变体。`Client` 对外统一返回 `RemoteRejection`；远端业务拒绝保留 kind 与 `is_region_not_found`、`is_store_not_found`、`already_bootstrapped_region_id`、`is_already_bootstrapped` 谓词。

### 失败边界

以下情况在发现处 panic，由 `Client::run` 的 JoinSet 监督路径 `resume_unwind`，最终终止 Server：

- gRPC transport 失败、流打开/读取失败、流在响应前结束；
- unary、发现与 Region 响应等待超过 `REQUEST_DEADLINE`（10s）；
- Store 心跳响应状态非 `Up`，或状态字段无法识别。

TSO、地址发现与启动拓扑的外层期限是例外：TSO 使用 `RevisionRequest.deadline`，地址发现使用 `PeerAddressRequest.deadline`，bootstrap 拓扑使用本地 5s 期限。外层期限到期先取消 Client future，返回 `RevisionFailure::DeadlineExceeded`、`PeerAddressFailure::DeadlineExceeded` 或 `BootstrapError`，不归入 Client 的通信超时 panic。

远端业务拒绝仍作为 `RemoteRejection` 返回，由 bootstrap、discovery、TSO 与心跳 worker 各自消费。

### Client 接口

- 删除 `ClientPolicy` 与 `connect_with`；`Client::connect(endpoint: SocketAddrV4)` 直接构造惰性 channel，URI 不可失败。
- 删除 Client 方法上的 deadline 参数；unary、发现与 Region 响应等待统一使用 `REQUEST_DEADLINE = 10s`。TSO 与地址发现仍由请求携带调用方 deadline，拓扑等待使用本地 5s 期限。
- `HeartbeatConfig` 仅保留 store/region 间隔，字段私有。
- `RETRY_BACKOFF = 50ms` 仅用于异集群响应丢弃后的重发；普通路径不重试。

### 异集群响应（已由 ADR-075 取代）

本 ADR 落地时的实现对异集群响应采取丢弃：

- unary：在原始 deadline 内重新发起；
- TSO：在同一流上重发；
- region heartbeat：返回 `Discarded`，不 ACK、不重置失败计数，仅推进上报节奏。

ADR-075 改为 `validate` 对异集群响应全局 panic，并删除 `Envelope`/`Discarded`/重发；本节仅记录本 ADR 落地时的状态。

### 启动与拓扑

删除 `bootstrap.rs` 的 `CONTROL_PLANE_DEADLINE` 与全部 Client deadline 参数；`bootstrap_topology`、`join_topology`、`wait_for_stores`、`wait_for_region` 不再接收 deadline。拓扑等待在 `topology.rs` 内使用本地 `TOPOLOGY_WAIT_TIMEOUT = 5s` 包裹 `get_all_stores`/`get_region`。

`PeerAddressFailure::Unavailable` 删除；地址发现保留 `StoreNotFound`、`InvalidResponse`、`DeadlineExceeded`、`Closed`。

### 转换所有权

解码 `From<native::X>` 消费 owned 响应，直接移动 `Bytes`/`String`/`Vec`；编码保留 `From<&T>`。Region 心跳请求与 `checked_tso_*` 同样消费 owned 输入或响应。

## 考虑的替代方案

### 保留 Error 枚举并继续向上返回

优点是不改变调用方签名。拒绝原因：调用方没有可执行的恢复动作；传输失败与业务拒绝混在同一错误类型中，会让上层误以为可以重试。fail-fast 由监督路径统一处理更简单。

### 保留按调用方 deadline 与重试策略

优点是启动和心跳可以各自控制预算。拒绝原因：deadline 参数贯穿 bootstrap/topology/worker，重复且容易漂移；单一请求期限更容易解释和测试。

### 把异集群响应当作可恢复错误返回

拒绝原因：错误集群响应属于配置或路由异常，不是业务拒绝；返回给调用方只会增加无法处理的分支。

### 保留解码时的防御性复制

拒绝原因：生产方与消费方在同一仓库、同一部署；转换边界已经受信，复制没有正确性收益。

## 后果

- 采用 `REQUEST_DEADLINE` 的 unary/发现/Region 响应等待超时与任何 scheduler transport 失败都会终止节点；TSO、地址发现与拓扑的外层期限仍返回 typed failure。这是有意的 fail-fast 语义，可用性风险高于静默降级。
- `command` 与 worker 不再依赖 Client 的 deadline 参数；拓扑等待只保留本地超时。
- 测试删除连接重试、deadline、重试分类与 TSO 原始 deadline 用例；新增非 Up Store 断言用例。`cargo test --workspace` 为 403 passed / 0 failed；`clippy` 无新增告警。
- `scheduler-conversion.md` R3 的 S4/S5 对 `Error` 与重试的描述已过时，后续由本 ADR 与 ADR-075 的 SPEC 取代；活文档在实现完成时同步。
