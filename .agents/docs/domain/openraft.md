# OpenRaft 0.9.25：调用、取消与存储边界

**最后核实**：2026-12-10

## 适用范围与证据身份

- **依赖基线**：本仓库 `Cargo.toml` 固定 `openraft = "=0.9.25"`，启用 `storage-v2`、`serde`；当前 `TypeConfig` 使用 `TokioRuntime` 与宏默认的 `OneshotResponder`。更换 runtime/responder 时不能直接沿用取消与回执结论。
- **发布包 SHA-256**：`a97014fb78acb77be3a40ac2da305f6dd3a6b243f3a908ace87d29b3972eaafd`，与 `Cargo.lock` 一致。
- **上游源码 commit**：`8815cdba2826f74e848acef361ad03f93bb1c3f8`，来自发布包 `.cargo_vcs_info.json`，仓库内路径为 `openraft/`。
- **核实方法**：按主题只读固定版本 trait、API 与调用链，并核对发布包摘要；快照传输源码与该发布包同文件逐字一致。源码事实、项目消费与运行观察分别记录，运行结论必须带具体场景。
- **权威边界**：下文按适用版本维护上游事实，项目行为由架构、Spec 与接口合同裁定。条件匹配时消费已核实事实；越界、升级、反例或来源冲突时重新调查并报告影响与待裁决项。

## 按任务读取

| 当前问题 | 读取章节 |
|---|---|
| 提案何时算入队、成功回执意味着什么 | K1、K2 |
| 请求取消、超时、容量控制 | K1–K3 |
| 线性读与应用视图 | K4 |
| 日志存储、apply、持久化回调、并发访问 | K5 |
| 启动、恢复与快照触发 | K6、K7 |
| 单 voter 与网络适配 | K8 |
| D/R、序列化、快照载体 | K9 |
| 单 voter 就绪、关闭与状态机退出 | K10、K11 |
| metrics 借用与异步等待的死锁边界 | K13 |
| 多节点快照传输与文件资源退出 | K10、K14 |
| Node 属性、地址解析与连接复用 | K15 |
| 初始化判定与成员变更中间态 | K16 |

只读本次任务对应章节及其证据；不要求每次全量阅读本文或重新通读依赖源码。

## K1：admission 不等于 leader 接受、提交或应用

**已核实事实**：`Raft::client_write_ff` 创建 responder 后，通过 `RaftInner::send_msg` 将 `ClientWriteRequest` 送入 API 通道并返回 receiver；成功只代表队列接收消息。`send_msg` 的成功发送路径调用同步 `tx_api.send`，不等待提案结果；发送失败时才异步取得 core 停止原因。core 后续才执行 `write_entry` 和 leader 检查。

**条件与不保证**：`client_write_ff` 没有请求级 deadline。文档中的“admission 超时”如果来自项目 `timeout_at`，属于调用方策略；不能归为库原生超时，也不能把拿到 receiver 当作成功写入。

**证据**：S1 `Raft::client_write_ff`（674–680）；S2 `RaftInner::send_msg`（64–72）；S3 `RaftCore::write_entry`（488–508）及 `ClientWriteRequest` 消费分支（1176–1178）。

## K2：回执要区分外层丢失、内层拒绝与成功

**已核实事实**：默认 `OneshotResponder` 的 receiver 外层表示通道接收成功/失败，内层 `ClientWriteResult` 才表示 `ClientWriteResponse` 或 `ClientWriteError`。`Raft::client_write` 相当于先 `client_write_ff` 再等待回执：外层丢失经 `recv_msg` 转为 `Fatal`，内层错误转为 `RaftError::APIError`；成功响应来自应用状态机后的回执流程，携带应用结果 `R`。

**内层错误产生路径复核（2026-09-23，固定版本与 feature 不变；只读逐函数追踪，未运行故障实验）**：`ClientWriteError` 仅定义 `ForwardToLeader`、`ChangeMembershipError` 两类。普通 `client_write_ff` 生成的 `ClientWriteRequest` 经 core 消费后调用 `write_entry`；若 `get_leader_handler_or_reject` 判断本机不是有效 Leader，它在追加前通过 responder 发送 `ForwardToLeader`。若已经追加、尚在 `client_resp_channels` 等待应用结果的日志被 `DeleteConflictLog` 截断，core 在 truncate 成功后也会发送同一 `ForwardToLeader`；该命令由 follower 接收冲突日志的路径产生。`ChangeMembershipError` 只在独立的 `ChangeMembership` 消息处理分支产生，普通 `ClientWriteRequest` 不走此分支。普通写入的成功回执则在 `handle_apply_result` 中发送。源码证据：S17 `ClientWriteError` 枚举，S3 `ClientWriteRequest` 分支、`write_entry`、`change_membership`、`DeleteConflictLog`、`handle_apply_result`，S18 `get_leader_handler_or_reject`，S19 `FollowingHandler::truncate_logs`。

**条件与不保证**：

- 外层丢失、调用方超时不证明写入未发生；官方 `client_write` 文档明确警告“提交后、响应前崩溃”会使重试重复执行，应用需自行处理去重/重试语义。
- `ForwardToLeader` 不等于“从未追加日志”：既可能来自非 leader 的入站拒绝，也可能来自冲突日志删除后的 callback 通知。不能将所有错误、所有重试历史统一解释为未执行或 exactly-once。
- 普通 ClientWriteRequest 不走 ChangeMembership 消息分支；ForwardToLeader 既有追加前拒绝，也有冲突截断后的回执来源。该次拒绝与外层丢失、调用方超时、整个逻辑请求的重试历史必须分别跟踪，不能用变体名代替结果确定性分析。项目的分类与重放规则由错误合同维护。

**证据**：S1 `Raft::client_write` 及其重试警告（632–665）；S2 `recv_msg`（74–91）；S3 应用后响应（772–805）、`DeleteConflictLog`（1663–1683）；S4 `OneshotResponder::from_app_data/send`（31–50）。

## K3：克隆共享 core；无界通道不提供背压；取消不撤队

**已核实事实**：`Raft` 的 Clone 复制 `Arc<RaftInner>`，不会新建另一套 core；`Raft::new` 使用 `mpsc::unbounded_channel` 建立 API 通道。core 消费写请求不以 receiver 是否存活为前置检查；默认 responder 向已关闭 receiver 发送失败只记录日志，不撤销 entry。读屏障的 `call_core` 也是先发消息再等待，取消调用方不能据此推断 core/网络工作已经结束。

**条件与不保证**：

- “取消不撤销”针对已经发送的工作，不声称尚未 poll/尚未入队的 future 也会执行。
- 通道无界不等于应用可以无限提交；限制在途工作是应用责任。
- 释放调用方资源与终结 raft 侧工作不是同一事件。不能因 RPC 超时或取消就推断在途容量已经归还。

**项目消费**：当前项目在 `peer.rs` 准入处用 `Semaphore` permit 限制并发，并在请求期限内直接 `timeout_at` / `sleep_until` 等待 `oneshot` 回执；这是项目策略，不是 OpenRaft 自动提供的机制。

**证据**：S1 `Raft`（199–205）、`Raft::new`（241–243）；S2 `call_core`（96–123）；S3 请求消费（1176–1178）；S4 `OneshotResponder::send`（42–50）。

## K4：线性读需要 leader 确认与应用水位，应用视图发布仍由应用负责

**已核实事实**：`get_read_log_id` 返回 `(read_log_id, applied)`，只是取得读屏障所需水位；`ensure_linearizable` 进一步在 `applied` 落后时调用 `wait(None).applied_index_at_least`，等待状态机应用进度追上，再返回原 `read_log_id`。它不扫描业务数据，也不发布应用自建的 ArcSwap 视图。

**条件与不保证**：不能仅调用 `get_read_log_id` 就开始线性读；`ensure_linearizable` 不接受请求 deadline，调用方的等待期限是另一层策略。返回值是水位，不是业务快照句柄；应用必须使对外可读视图与已报告的 apply 进度一致，不能先报告 apply 完成再异步发布旧读视图。

**项目消费**：当前 raft 层在 apply 返回前发布完整 `AppliedView`，Peer 在屏障后加载视图并检查其水位；不由 service 另拼 MVCC 数据和 Raft 元数据。

**证据**：S1 `ensure_linearizable/get_read_log_id`（548–629）；S5 `RaftStateMachine::apply`。应用行为与来源见末尾项目对照。

## K5：storage-v2 明确持久化与并发边界，不保证所有存储操作同协程

**已核实事实**：

- `RaftLogStorage` 要求日志连续、不能有洞；vote 与 log 的 write-IO 均须有序，后一次写不能先于前一次完成。
- `save_vote` 成功返回前必须持久化。`append` 成功返回时日志必须可被 reader 读到；`LogFlushed::log_io_completed(Ok(()))` 报告成功前必须已经落盘，失败通过 `Err(io::Error)` 通知，不提供落盘保证。callback 可以在 `append` 返回前或后发生，不能把“可读”“完成通知”与“持久化成功”混为一谈。
- `RaftStateMachine::apply` 按日志更新 last-applied、业务状态及 membership，并返回应用结果。是否持久化状态机及是否保存 committed 共同影响恢复保证；仅实现方法签名不构成持久性证明。
- log reader 被多个复制任务使用；状态机 worker 串行处理其命令，但 snapshot builder 可在独立任务中执行。不能从单个 worker 或 `&mut self` 推导整个共享存储都没有并发访问。
- **错误双出口复核（2026-09-23，只读源码与 anyerror 0.1.13 文档）**：`LogFlushed::log_io_completed` 消费 `Result<(), io::Error>`，而 `RaftLogStorage::append` 返回 `Result<(), StorageError>`。`StorageIOError::write_logs(&error)` 通过 `AnyError` 生成可克隆的存储错误，保存错误类型名/文本等可序列化诊断，不是持有原始 `LogStoreError` 的可 downcast source 链；`StorageError` 本身实现 `Clone`。需要给两个出口同一失败上下文时，可先从原始错误构造一次 `StorageError`，再将其克隆体置入 `io::Error::other` 发送回调，原体作为 append 返回值；此法保留 OpenRaft 的 `Logs/Write` 分类，不能宣称保留了原始 DB 错误对象。来源：S20 `StorageError/StorageIOError`、S13 回调签名、S21 `AnyError` 文档。

**条件与不保证**：上述为应用存储适配器必须满足的契约，不是任意 RocksDB 调用方式自动获得的保证。旧 `RaftStorage` trait 中的调用线程描述不能无条件推广到 `storage-v2` 的 reader、snapshot builder 或多个 Raft group；“因此可同步阻塞 runtime worker”也是项目权衡，不是上游性能承诺。

**证据**：S5 `RaftLogStorage`（45–143）、`RaftStateMachine`（153–256）；S6 `Worker` 命令循环（75–126）与快照构建任务（177–191）；S13 `LogFlushed::log_io_completed`（32–46）及 S3 `RaftCore::append_to_log`（709–730）。

## K6：Raft::new 读取持久状态，状态机适配器先恢复快照状态

**已核实事实**：`Raft::new` 取得 log store/state machine 所有权，先调用 `StorageHelper::get_initial_state` 再启动状态机 worker。`get_initial_state` 先读取 `applied_state`，再按 committed 重放其后的日志，之后调用 `get_current_snapshot`；若没有快照但已 purge 日志，则尝试从当前状态机构建快照。

**条件与不保证**：OpenRaft 的启动 helper 不会先调用 `get_current_snapshot` 并替应用恢复 MVCC。适配器必须在 `applied_state` 返回前恢复持久快照中的业务状态、last-applied 与 membership，否则日志重放位置不正确。当前 KubeMeta 从同一 Store 保留的快照文件恢复状态，再由 OpenRaft 重放快照之后的已提交日志；快照格式和文件损坏按启动/存储错误传播。

**证据**：S1 `Raft::new`（230–270）；S7 `StorageHelper::get_initial_state`（65–170，含 `applied_state`、重放与 `get_current_snapshot` 顺序）。

## K7：默认快照阈值为日志数量；Never 不是禁用全部快照路径

**已核实事实**：默认策略为 `LogsSinceLast(5000)`，条件比较 committed 的 next-index 与上次快照的 next-index 加阈值；不是“5000 个业务 key”或“5000 个成功业务事务”。`SnapshotPolicy::Never` 使该自动策略判断为 false，应用仍可手动触发快照。

**条件与不保证**：Never 只改变自动策略判断，启动仍查询 current snapshot，接收/安装路径仍可能可达；空目录前提、远端成员与手动触发方式变化时，须重新核对调用路径。

**证据**：S8 `SnapshotPolicy::should_snapshot`（27–47）、`Config::snapshot_policy` 默认值（165–171）；启动分支见 S7。

## K8：初始化输入、成员成形与 readiness

**已核实事实**：initialize 用于 pristine 节点，消费 IntoNodes 后写初始 membership 并推动选举；回执不是任意集群的 readiness 证明。BTreeSet 的 IntoNodes 实现给每个 ID 填入 Node::default，BTreeMap 则原样保留节点描述。需要真实地址/Store 身份时必须传完整节点映射。

add_learner(id, node, false) 在建立复制后返回，不等待追平；blocking=true 才等待库的追平条件。add_learner 与 change_membership 返回相同的 RaftError<ClientWriteError<NodeId, Node>>；应用若分别保留操作上下文，不能为同一来源类型重复派生 From。ReplaceAllVoters 基于已知节点调整 voter，最终 uniform membership 与应用进度仍须由调用方确认。

**条件与不保证**：单 voter 可以不发远端投票/读屏障 heartbeat；包含远端成员/learner 时必须有实际传输。metrics 的 effective membership 可能领先于已应用成员，join readiness 应核对最终成员的完整 LogId 已应用，不能只要求 last_applied 存在。

**证据**：S1 initialize 与入站 API；S9/S10 网络 trait；S22 change_membership/add_learner；S23 IntoNodes；S3 的 metrics 更新使用 membership_state.effective。

## K9：D/R 与 serde 约束不指定磁盘编码

**已核实事实**：`RaftTypeConfig::D` 与 `R` 分别约束为 `AppData`、`AppDataResponse`；开启 `serde` 后 `OptionalSerde` 引入 `Serialize + Deserialize` 要求。OpenRaft 不因此替应用选择 bincode 磁盘布局。未启用 `generic-snapshot-data` 时，`SnapshotData` 要求 `AsyncRead + AsyncWrite + AsyncSeek` 等能力，不要求把整个快照放进内存。

**条件与不保证**：命令/结果的业务形状、编码方式与快照文件载体由应用选择；切换 serde、snapshot feature 或编码格式时分别核对类型约束与持久格式。SnapshotMeta 已携带应用位置与成员，应用 payload 若再存一份会形成双源。

**证据**：S11 `OptionalSerde/AppData/AppDataResponse`（128–200）；S12 `RaftTypeConfig`（49–106）；默认 responder 选择见 S1 `declare_raft_types!`（123–174）。

## K10：shutdown 不等于全任务排空或状态机 worker join

**核实基线**：2026-09-22，固定发布包 commit `8815cdba2826f74e848acef361ad03f93bb1c3f8`，storage-v2/serde、TokioRuntime、默认 responder。方法：只读核对 Raft::shutdown、RaftInner::join_core_task、sm::Worker、TickHandle；不是运行实验。

**已核实事实**：

- `Raft::shutdown` 取一次关闭 sender，等待 core task，然后关闭并等待取得的 tick JoinHandle；不等待 SM worker handle，也不排空 API/notify 队列。
- core 主循环优先响应 shutdown；已 admission 到 API channel 的请求不因此保证提交。项目须先关闭业务准入并等待客户端服务任务收束，再关闭 Raft，不能把调用方取消视为排空。
- core 持有 SM handle 的强 command sender；core 结束后 sender drop，SM worker 收到已排队命令后才观察通道关闭并退出。其 JoinHandle 被丢弃而非 await，因此 shutdown 返回后仍可能有 SM 工作。
- 在单 voter、Never、无远端成员的条件下，没有远端 vote/replication 或自动 snapshot builder；self-quorum 读屏障不创建远端等待任务。多节点配置必须单独追踪相应任务与传输生命周期。
- StateMachine 自身持有的 drop 通知可以观察该对象/资源释放；ViewReader 或 Peer clone 的 drop 不能替代。即使有通知，也不能将其写成 OpenRaft worker JoinHandle 已 join。
- 当前 shutdown 丢弃 core join 结果与 tick JoinError，返回 Ok 不证明没有 core fatal/panic。metrics.running_state 可观察正常收尾路径的 core fatal，主动关闭的 Stopped 是预期结果；panic 未执行 metrics 收尾时不能靠该字段获得完整错误。

**条件与不保证**：上述是库边界，不批准项目降低既定关闭承诺，也不替代项目自身的业务准入关闭与服务任务收束。并发调用时 tick handle 只被一个调用取走，其他调用不能各自据此证明已等待同一次 tick join；项目若承诺每次 shutdown 返回均已收束，应串行化自身关闭。DB 由 SharedStorage/RaftLogStore 的 Arc 所有权决定，NodeStorage::stop(&self) 不释放仍由节点持有的 DB。


**关闭后只读探测（2026-09-22 补核实）**：`join_core_task` 在返回前把结果放入私有 CoreState::Done；此时 API receiver 已关闭。随后调用 `Raft::is_initialized()` 会经发送失败路径取得该停止原因，因而可区分预期 `Fatal::Stopped` 与 `Panicked/StorageError` 等可观察 core fatal，而不追加业务命令。这个探测只用于 shutdown 已返回之后，不证明收到全部 SM/tick 错误；SM 退出通知也不分类正常/异常。来源：S1 `is_initialized`、S2 `send_msg/get_core_stopped_error/join_core_task`，经独立源码审阅核对。
**证据**：S1 `shutdown`（892–909）、S2 `join_core_task`（225–249）、S3 `main`（223–252）、主循环（917–960）及 self-quorum（293–313）、S6 `spawn/worker_loop`（43–126）、S14 `Handle`、S15 `TickHandle::shutdown`（126–148）。

## K11：new 失败的 tick 取消与单 voter 就绪

**已核实事实**：`Raft::new` 先 spawn tick，再读取 StorageHelper 初始状态，成功后创建 SM worker/core。初始读取失败时尚无 Raft 返回给调用方，局部 TickHandle Drop 只发取消信号；enable_tick=false 仅关闭 tick 消息发送，不避免创建 task。当前 API 无法让调用方等待这一失败路径的 tick JoinHandle。

单 voter 的 initialize 回执不等于 Leader：仍须处理持久化 vote 后的本地 VoteResponse。可等待 Leader/current_leader，再执行 ensure_linearizable 等应用水位；失败须传播并收尾。初始化成功后调用方持有 Raft，可以显式 shutdown；Raft::new 自身失败则只有库内部 Drop 取消保证。

**条件与不保证**：OpenRaft 不保证任意 new 失败返回时所有内部任务已经实际退出；也不以最后一个 Raft clone 的 Drop 代替显式等待。涉及该保证的项目规格须先解决差异，不得让实现 agent 猜测。

**证据**：S1 `new`（230–327）、`initialize`（690–729）、S3 本地 SaveVote 回执（1635–1663）、S15 Drop/spawn（41–79）、S16 `Wait::state/current_leader`；其余恢复边界见 K6。

## K12：Raft 错误编码与快照传输

**已核实事实**：serde feature 下 Fatal 可序列化；Infallible 同样带 serde derive，但它是空枚举，APIError(Infallible) 没有可构造值。vote/append 的应用线格式可以只编码实际可发生的 Fatal，再在消费侧重建 RaftError::Fatal；install_snapshot 的 InstallSnapshotError 则有真实 SnapshotMismatch，必须保留该 API 错误。

默认 SnapshotTransport 按 RPCOption 的 chunk size 从文件读取，携带 offset/done；发送侧收到远端 SnapshotMismatch 后将 offset 重置为0，接收侧在不同 snapshot_id 且 offset 非0时返回 SnapshotMismatch。外层 hard TTL 到期会退出当前发送，不在同一截止时间内无限叠加 RPC；远端 Fatal 直接传播。应用仍负责持久化、临时文件清理和安装原子发布。

RPCOption 的 hard_ttl 通过方法读取，超时会使进行中的 RPC future 被丢弃；这不证明远端工作被撤销。PayloadTooLarge 会使 append 复制立即按 hint 重试，hint 必须能实际缩小可拆分批次；不可拆分边界的处理由应用受信前提与错误合同决定。

**条件与不保证**：上述快照传输针对未启用 generic-snapshot-data 的默认路径；它不验证应用快照的逻辑数据，也不使应用状态机自动具备恢复能力。错误可序列化与具体应用选择的线格式是两类事实。

**证据**：S17 Fatal/Infallible/InstallSnapshotError/PayloadTooLarge；S24 SnapshotTransport::send_snapshot/receive_snapshot；S25 RPCOption；S26 append 复制错误分支。

## K13：metrics 的 watch 借用必须在异步等待前释放

**核实基线**：2026-10-18，OpenRaft 0.9.25 / TokioRuntime，Tokio 1.53.1；核对 Tokio 官方 `watch::Ref` 文档和项目真实快照调用表达式。

**已核实事实**：`watch::Ref` 持有共享值读锁，长时间借用会阻塞发送方写入；在允许非 Send future 的运行环境中跨 `.await` 持有该借用可能死锁。读取 metrics 的字段用于异步请求时，先在独立语句复制所需值，结束借用后再等待请求，不能把 `borrow()` 临时值嵌进包含 `.await` 的完整表达式。

**条件与不保证**：默认 current-thread Tokio 测试中，同一线程上的发布方若同步等待写锁，网络任务和 timeout 均可能停止推进；增加超时不能解除锁循环。该机制说明可成立的死锁路径，具体挂起的实际栈仍需现场证据。

**证据**：[Tokio 1.53.1 `watch::Ref`](https://docs.rs/tokio/1.53.1/tokio/sync/watch/struct.Ref.html) 明确说明读锁、生产方阻塞与跨 await 死锁风险；方法为官方版本文档核对及表达式生命周期审阅。

## K14：快照文件可能独立于状态机与日志 reader 存活

**核实基线**：2026-10-21，OpenRaft 0.9.25、storage-v2/serde、TokioRuntime、默认分块快照传输。方法：只读核对 S1、S2、S24、S26 的持有关系及关闭路径。

**已核实事实**：

- 入站 `Raft::install_snapshot` 通过 `RaftInner::snapshot` 保存 `Streaming<C>`。`Streaming` 独占 `Box<C::SnapshotData>`；收到 `done=false` 的分块并返回响应后，文件仍保留在该状态中。`Raft::shutdown` 不清空这一字段。
- 出站 `ReplicationCore::stream_snapshot` 启动独立的 `send_snapshot` 任务，捕获 snapshot、网络句柄和取消 receiver。该任务不持 log reader；复制主任务退出和日志 reader 释放，不能替代 snapshot 文件的释放证据。
- 出站取消是通知；它不能被描述为发送任务已经结束。状态机退出、SnapshotBuilder 结束和日志对象释放也不能单独证明所有快照文件已经释放。

**条件与不保证**：需要等待文件释放时，应跟踪实际 `SnapshotData` 载体；项目使用的载体是 `SnapshotFile`。停止入站并等待 handler 退出后，仍需释放保存入站 streaming 的 Raft 强引用，再等待文件完成通知。若等待方自己保留该强引用，可能构成自等待。资源释放通知不提供私有 sender 任务的 Join 结果。

**证据**：S1 `install_snapshot`（485–523）、`shutdown`（890–908）；S2 `RaftInner::snapshot`；S24 `receive_snapshot`、`Streaming`（297–390）；S26 `stream_snapshot`、`send_snapshot`（725–812）。[Tokio 任务结束边界](tokio-task-lifecycle.md)另行记录取消与阻塞工作事实。

## K15：Node 属于成员数据，NetworkFactory 创建可惰性连接的客户端

**核实基线**：OpenRaft 0.9.25，固定 commit `8815cdba2826f74e848acef361ad03f93bb1c3f8`，启用 `serde`；2026-10-31 只读核对固定发布包源码。

**已核实事实**：

- `NodeEssential` 要求 `Eq`、`PartialEq`、`Debug`、`Clone`、`Default`、线程与生命周期约束；启用 `serde` 时 `Node` 还要求序列化与反序列化。节点属性可以只包含身份，地址不是 trait 必需字段。
- `Membership` 保存 `BTreeMap<NodeId, Node>` 并随 serde 序列化，写入 membership 的 Node 属性会进入使用该成员值的日志与快照编码；运行地址若放在 Node 中，就会随成员数据传播。
- `RaftNetworkFactory::new_client` 没有 `RPCOption`，契约要求创建客户端而不是建立连接；真实连接可在发送 RPC 时惰性取得。
- core 在线性读 heartbeat、replication、snapshot 和 vote 路径分别调用 `new_client`，同一 target 的 Network 实例会重复创建。只在单个 Network 内保存连接，不能保证这些路径共享一次地址解析或一个 Channel。
- core 的 heartbeat/vote 与 replication 的 append 在 Network RPC future 外再包一层 runtime timeout；外层超时可以先丢弃适配器 future，适配器的内层 Timeout 分支及正常返回后的收尾不保证执行。连接 attempt 的应用侧失效若必须发生，应具备取消安全的同步收尾；future 被丢弃也不证明远端动作撤销。

**适用条件与边界**：连接共享、地址刷新和过期连接失效属于应用网络适配器的责任。成功创建 Network 不表示地址可用；应用应在实际 RPC 的期限内完成地址解析和发送。使用不同库版本或 runtime 时重新核对工厂调用点。

**证据**：S27 `NodeEssential/Node`（60–83）；S30 `Membership`（22–37）；S9 `RaftNetworkFactory::new_client`（23–32）；S3 heartbeat（330–365）、replication/snapshot（811–821）、vote（1063–1100）；S26 `send_log_entries` 外层 timeout（455–469）。

## K16：已初始化不等于目标 membership 已形成

**核实基线**：OpenRaft 0.9.25，固定 commit 与 feature 同上；2026-10-31 只读核对初始化与成员变更源码，未运行中断实验。

**已核实事实**：

- `RaftState::is_initialized` 在存在任意日志或非默认 vote 时返回 true。它不检查目标 voter 集合、成员属性或 membership 是否已经 apply；仅有 vote 也会阻止再次 `initialize`。
- `change_membership` 先提交 joint 配置，若结果仍是 joint，再发起提交 uniform 配置的第二次调用。第一次提交完成而第二次尚未完成是可表示的成员中间态。
- `ChangeHandler::ensure_committed` 在 effective 与 committed membership 的 LogId 不一致时返回类型化 `InProgress`。当前成员变更尚未提交，不能被解释为目标配置已经完成。
- `add_learner` 对已经是 voter 或 learner 的节点仍会再次添加。恢复成形流程若重复添加所有成员，会制造额外成员操作。

**适用条件与边界**：启动方需要分别判断 pristine、已有 Raft 状态及目标成员已应用。部分成形的继续执行仍受当前 leader、日志提交、法定人数与真实复制进度约束；不能清除 vote 或日志来重新初始化，也不能以捕获 `NotAllowed/InProgress` 作为启动成功。具体目标拓扑与启动行动由项目架构合同裁定。

**证据**：S28 `RaftState::is_initialized`（221–234）；S22 `change_membership`（49–105）、`add_learner` 文档（108–123）；S29 `ChangeHandler::apply/ensure_committed`（36–63）；S30 `Membership::next_coherent/change`（279–329）。

## 固定版本源码证据

下列路径均相对发布包根目录；链接固定到上述 commit，不依赖当前主分支或易漂移的行号。章节中的行号只作辅助，核实时以符号为准。

| 编号 | 路径与源码链接 |
|---|---|
| S1 | [src/raft/mod.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/raft/mod.rs) |
| S2 | [src/raft/raft_inner.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/raft/raft_inner.rs) |
| S3 | [src/core/raft_core.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/core/raft_core.rs) |
| S4 | [src/raft/responder/impls.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/raft/responder/impls.rs) |
| S5 | [src/storage/v2.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/storage/v2.rs) |
| S6 | [src/core/sm/worker.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/core/sm/worker.rs) |
| S7 | [src/storage/helper.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/storage/helper.rs) |
| S8 | [src/config/config.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/config/config.rs) |
| S9 | [src/network/factory.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/network/factory.rs) |
| S10 | [src/network/network.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/network/network.rs) |
| S11 | [src/lib.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/lib.rs) |
| S12 | [src/type_config.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/type_config.rs) |
| S13 | [src/storage/callback.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/storage/callback.rs) |
| S14 | [src/core/sm/handle.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/core/sm/handle.rs) |
| S15 | [src/core/tick.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/core/tick.rs) |
| S16 | [src/metrics/wait.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/metrics/wait.rs) |
| S17 | [src/error.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/error.rs) |
| S18 | [src/engine/engine_impl.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/engine/engine_impl.rs) |
| S19 | [src/engine/handler/following_handler/mod.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/engine/handler/following_handler/mod.rs) |
| S20 | [src/storage_error.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/storage_error.rs) |
| S21 | [anyerror 0.1.13 AnyError](https://docs.rs/anyerror/0.1.13/anyerror/struct.AnyError.html) |
| S22 | [src/raft/impl_raft_blocking_write.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/raft/impl_raft_blocking_write.rs) |
| S23 | [src/membership/into_nodes.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/membership/into_nodes.rs) |
| S24 | [src/network/snapshot_transport.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/network/snapshot_transport.rs) |
| S25 | [src/network/rpc_option.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/network/rpc_option.rs) |
| S26 | [src/replication/mod.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/replication/mod.rs) |
| S27 | [src/node.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/node.rs) |
| S28 | [src/raft_state/mod.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/raft_state/mod.rs) |
| S29 | [src/raft_state/membership_state/change_handler.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/raft_state/membership_state/change_handler.rs) |
| S30 | [src/membership/membership.rs](https://github.com/databendlabs/openraft/blob/8815cdba2826f74e848acef361ad03f93bb1c3f8/openraft/src/membership/membership.rs) |

## 项目对照与重新核实条件

- 项目配置、网络与状态机接线见 [`server/src/raft.rs`](../../../server/src/raft.rs)，请求准入与回执等待见 [`server/src/peer.rs`](../../../server/src/peer.rs)，启动编排与持久身份/快照恢复见 [`server/src/node.rs`](../../../server/src/node.rs)；部署前提与身份/发布不变量由[系统不变量](../architecture/invariants.md)维护。
- 当前行为入口：[请求生命周期](../architecture/request-flow.md)。项目的 `Semaphore` 准入、按请求期限直接 `timeout_at` / `sleep_until` 等待 `oneshot` 回执、完整 `AppliedView` 发布及同 Store 持久身份与快照/日志重启恢复策略，与 OpenRaft 库原生事实分开维护。
- 升级 OpenRaft、改变 feature/runtime/responder、调整成员变更或快照/恢复机制、改变存储执行方式时，只重新核实受影响条目并更新本文；不因一个条目失效而重读整个库。
- 跨节点故障恢复、任意错误安全重试、全局 exactly-once 与性能上界需要各自的适用条件和运行证据；超出已列条件时重新核实，不以缓存补猜。
