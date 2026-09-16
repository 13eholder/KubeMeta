# ADR-016：Peer 邮箱模型与 Router 并发结构

## 状态

已接受。2026-09-14 设计讨论定稿；命令邮箱、Peer actor、Router 生命周期承载与 GlobalCtx 注入已实现并验收（证据见 [actor 迁移验收](../../verify/peer-actor-pipeline.md)）；2026-09-16 ADR-027 收敛回执关闭的结果确定性——send 失败为 Unavailable，send 成功后 Txn 回执关闭为 OutcomeUnknown、Range 回执关闭为 Unavailable，并新增 InvariantViolation 承载配对破坏等内部不变量。raft 消息邮箱、dispatch 循环、多 Region、流水线派发与命令超时随 raft 轮次实现；显式关闭协议已按用户指示整体移除。

## 日期

2026-09-14

## 上下文

面向 multi-raft，Peer 需要从当前的进程内同步调用演进为 actor 模型：命令经有界管道进入、select loop 串行消费、oneshot 回执返回结果。Router 承载所有 Peer 的生命周期（ADR-014 矫正后结论），其 Peer 登记表被请求路径、生命周期操作与 Peer 消息路径并发访问，需要明确的并发结构。Peer↔Peer 通信一律经 Router 转发，需要避免 Router 与 Peer 之间的所有权环。

## 决定

### 1. Peer 是 actor：每 Region 一个 task

- 每个 Peer 对应一个 `run` 函数，由 `tokio::spawn` 启动，独占 Peer 内部状态。
- select loop 消费两类输入：客户端命令邮箱（有界）、raft 消息邮箱。
- 命令以 `Proposal` 信封进入：`{ route: CommandMeta, command, reply: oneshot::Sender<Result<…, PeerError>> }`——命名沿用 raftstore 惯例（请求 + 回调）；结果经 oneshot 回执恰好返回一次。
- `CommandMeta { cluster_id, member_id, region_id }` 由 RequestHeader 在 Service 协议边界转换而来，与业务命令并列传入 Router；RangeCommand/TxnCommand 等业务命令保持纯 MVCC 语义，不携带 header。Router 以 `route.region_id` 查表路由；Peer 执行前校验 `route.region_id` 等于本组 ID，不等即过期路由错误（落实 ADR-013 第 3 节）。
- 过渡期串行处理：loop 内联 await 命令执行完成后再取下一条，与现有 Mutex 串行语义逐点等价；流水线派发（登记提案、完成时回执）留给后续 raft 轮次。

### 2. raft 消息进 select loop 校验，共识归 openraft

- 入站 raft 消息（vote/append/snapshot）经 Router 路由到目标 Peer 的 raft 邮箱，在 select loop 内完成校验后交给 raft handle。
- 校验范围仅限身份与归属：是否发给本 Region、本副本、本集群。term、日志一致性等共识逻辑由 openraft 负责，loop 不重复校验，不产生第二个语义来源。
- 活性规则：loop 内任何业务等待必须有界。串行 loop 等待无法提交的提案时，积压的 vote/append 消息会延误选举；读屏障超时返回 `Unavailable`。写请求进入 OpenRaft admission 后的超时或回执通道关闭返回 `OutcomeUnknown`，由 Service 映射为 gRPC `DeadlineExceeded`，明确表示操作可能已提交。
- 响应在 apply 时刻产生，随共识 response 通道回到等待者；业务校验失败在 loop 内直接回执，不占用日志条目。

### 3. Router 并发结构

- `peers: RwLock<HashMap<RegionId, PeerState>>`，std 锁，读多写少；不引入 dashmap。
- `PeerState = { cmd_sender: mpsc::Sender<Proposal> }`：邮箱是 Peer 的唯一命令入口；不存 `Arc<Peer>`（避免绕过邮箱的第二套并发语义），不存 `JoinHandle`（无 drain 协议后没有 await 对象，spawn 即 detach，actor 随发送端释放退出）。
- Proposal 的构造归 Router：Service 转换产物 `(CommandMeta, Command)` 以参数形式经 NodeStorage 传入 Router，Router 查表后连同新建 oneshot 组装 Proposal 投入邮箱并 await 回执。聚合只发生在异步边界（邮箱、未来的网络转发）——队列使收发时间解耦，条目必须自包含；同步调用链上参数不会分离，不过早聚合。oneshot 与邮箱机制不泄漏给 Service，Service 只面对普通 async 签名。

### 4. 消息分级：命令不可丢弃，raft 消息可丢弃

- 命令邮箱：有界，`send().await` 传导背压；请求绝不静默丢弃。
- raft 消息邮箱：`try_send`，满即丢弃视为网络丢包——raft 协议自身重试，与 openraft Network 语义一致。
- actor 循环内绝不 await 另一个 Peer 的邮箱，防止背压形成 ABBA 死锁。

### 5. Peer 不持 Router：共享能力经 GlobalCtx 注入

- 共享能力不逐个注入 Peer，而是聚合为 NodeStorage 持有的 `GlobalCtx`，Peer 构造时整体获得；后续新增共享设施（存储句柄、快照、网络、Watch 等）加入 GlobalCtx，Peer 的获取方式不变。
- 当前 GlobalCtx 保存权威的节点级 `cluster_id/member_id` 与 `router_sender: mpsc::Sender<PeerMessage>`。Peer 只保存本组 `region_id`，构造响应时从 GlobalCtx 读取节点身份；出站消息经 sender 进入未来的 Router dispatch 循环。
- GlobalCtx 只持有不可变节点数据与窄句柄，不持 `Arc<Router>` 或 `Arc<NodeStorage>`：不存在 Router→Peer→Router 的所有权环，Peer 也无法经 GlobalCtx 触达子系统本体。

### 6. 生命周期归 Router：无显式关闭协议

- 创建：锁外构造 Peer 与通道，spawn run，写锁内 insert PeerState。
- 2026-09-14 用户指示移除全部显式关闭功能：不存在 begin_shutdown/shutdown/drain/join；Router 持有 cmd_sender 即生命周期锚点，Router 被 drop 或进程退出时发送端释放，actor 排空邮箱后退出。
- task 死亡检测是惰性的：send 遇通道关闭即映射 `PeerError::Unavailable`，不另设监督循环。

## 考虑的替代方案

- **PeerState 同时持有 Arc<Peer> 与 cmd_sender**：不采用；直连路径绕过邮箱串行化，形成两套并发语义。
- **Peer 持 Weak<Router>**：不采用；向 Peer 暴露整个 Router，且仍需管理升级失败语义。出站管道使 Peer 完全不知道 Router 存在。
- **raft 消息经 openraft Network 直达 raft handle、不进 select loop**：不采用；按讨论结论，入站 raft 消息先在 loop 内完成身份校验。
- **流水线派发（loop 不阻塞，完成时回执）**：推迟；过渡期串行与现有语义等价，流水线在 raft 接入轮次演进，切换不改变外部语义。
- **dashmap 分片锁**：不采用；Region 数量级不需要，std RwLock 足够。
- **Service 边界直接构造 Proposal 一路透传**：不采用；Service 被迫创建 oneshot 并感知邮箱机制，泄漏 actor 实现，违反 ADR-014 的 Service 边界。
- **逐个能力作为构造参数注入 Peer**：不采用；共享设施增多会导致 Peer 构造签名反复变动，GlobalCtx 聚合后 Peer 的获取方式稳定。

## 后果

- 现有同步 Peer（Mutex + 直接调用）到 actor 模型的迁移按本 ADR 执行；迁移期间 Router/NodeStorage 的过渡形态允许与设计暂不一致，差异记录于 Stage。
- `PeerError::Unavailable` 表示可确定未进入 Raft admission 的拒绝或读路径不可用；`PeerError::OutcomeUnknown` 表示写请求已进入 admission 后等待超时或回执丢失。两者分别映射 gRPC `Unavailable` 与 `DeadlineExceeded`，落实 ADR-013 的结果确定性区分。
- 命令邮箱容量、提案等待超时为实现期参数，以具体规格为准，不在本 ADR 固定数值。
- Watch 承接 apply 已应用变更的路径（ADR-014）在 actor 模型下由 apply 回调经出站管道上送，具体接口在 Watch 实现轮次确定。
