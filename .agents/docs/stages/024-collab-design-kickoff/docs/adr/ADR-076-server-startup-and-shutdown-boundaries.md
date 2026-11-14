# ADR-076：Server 启动与关闭边界

## 状态

已接受；2026-11-06 已实现。

## 日期

2026-11-06

## 上下文

2026-11-06 用户裁定：Scheduler 在 Server 启动前已经启动，Server 运行期间 Scheduler 不崩溃；Server 不负责外部 Scheduler 进程的启停。Server 启动期间不处理关闭请求，只有启动完成后才接收关闭请求。关闭期间发现的错误就地记录，不作为 Server 关闭结果返回。

原有 `Server::run` 在 bootstrap 前、bootstrap 后和 `NodeStorage::start` 等待期间轮询关闭 Future。预先就绪的 Future 会改变启动路径，甚至绕过完整服务启动。原有 `finalize_stop` 将 drain、Raft、client task 与 peer task 的收尾错误汇总进 `StopOutcome.runtime_failure`；只有关闭期间的错误也会使 `Server::run` 返回 `RunError`。

启动阶段延后轮询关闭 Future 会影响 Tokio OS signal handler 的注册时机；入口必须保留启动期间到达的信号，避免依赖 Unix 默认行为。Tokio 1.53.1 的注册与事件保留语义见 [Tokio 任务生命周期领域知识](../../../../domain/tokio-task-lifecycle.md)。

现有控制面故障边界继续有效：[Scheduler 客户端错误裁定](ADR-074-scheduler-client-fail-fast.md)与[系统不变量](../../../../architecture/invariants.md)要求真实传输失败、超时和流结束 fail-fast；这与 Server 不拥有外部 Scheduler 的关闭流程不同。

## 决定

### Scheduler 生命周期

Scheduler 的进程生命周期属于部署拓扑前提：Scheduler 先于 Server 启动，并在 Server 运行期间保持运行。Server 不启动、停止或等待外部 Scheduler 进程；Server 仍持有并停止自己的 Scheduler 客户端 worker。Scheduler 客户端传输故障、心跳超时或流结束仍沿既有 fail-fast 边界终止节点。

### 关闭请求接受点

`Server::run` 在 bootstrap、Raft 组启动及 client listener 启动期间不 poll 关闭 Future，也不因其已就绪而取消启动。首次 poll 发生在 `ClientServer::start` 后的服务循环。启动阶段发生的真实错误仍按启动错误返回；已就绪的关闭 Future 不能覆盖启动结果。

Server 二进制在调用 `Server::run` 前同步创建 SIGINT 与 SIGTERM `Signal` 流；Future 延后到服务循环才 poll。这样启动期间到达的信号保持可观察，Server 在就绪后立即处理。

### 关闭错误处理

关闭过程中检测到的 worker drain、Scheduler client worker、Node、client task 或 peer task 错误由关闭路径的 owner 就地记录，不合并进 `Server::run` 的返回错误。关闭期间只有这些错误时，`Server::run` 返回成功；启动或运行阶段已选定的主错误仍返回 `RunError`。收尾 panic 继续暂存，并在资源收束后重抛。

## 考虑的替代方案

### 启动期间 poll 关闭 Future 并取消启动

拒绝。它使预先就绪的关闭请求影响启动顺序，也会让 bootstrap 与 Raft 启动具有多条取消语义；本 ADR 规定启动完整结束后才接受关闭。

### 将关闭错误合并进 `RunError`

拒绝。纯收尾错误会改变调用方已经请求的停止结果；owner 应记录错误并继续收束其他资源。

### 由 Server 协调 Scheduler 进程关闭

拒绝。Scheduler 是独立部署进程，Server 只负责自身的 Scheduler 客户端 worker 生命周期。

## 后果

- 即使关闭 Future 在 `Server::run` 开始时已就绪，Server 仍完成 bootstrap、Raft 启动并启动 client listener，然后在服务循环处理关闭。
- 启动失败仍作为启动错误报告，即使关闭 Future 已就绪；启动未成功时不会以关闭成功掩盖失败。
- 收尾错误由日志保留，但不会单独造成 `Server::run` 失败；主运行错误和 panic 的既有优先级保留。
- 关闭信号事件由入口提前注册的 Tokio `Signal` 流保留，Server 不在启动期间消费。

证据：[Tokio 信号注册与事件保留](../../../../domain/tokio-task-lifecycle.md)。
