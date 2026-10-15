# OpenRaft 0.9.25：调用、取消与存储边界

## 适用范围与证据身份

- **核实日期**：2026-09-22。
- **依赖基线**：本仓库 `Cargo.toml` 固定 `openraft = "=0.9.25"`，启用 `storage-v2`、`serde`；当前 `TypeConfig` 使用 `TokioRuntime` 与宏默认的 `OneshotResponder`。更换 runtime/responder 时不能直接沿用取消与回执结论。
- **发布包 SHA-256**：`a97014fb78acb77be3a40ac2da305f6dd3a6b243f3a908ace87d29b3972eaafd`，与 `Cargo.lock` 一致。
- **上游源码 commit**：`8815cdba2826f74e848acef361ad03f93bb1c3f8`，来自发布包 `.cargo_vcs_info.json`，仓库内路径为 `openraft/`。
- **核实方法**：重读相关 trait、API 和调用链；校验缓存 crate 摘要，并逐字比对本机 240 个 `src/` 文件与该发布包一致。本文为源码核实，不新增运行实验，不将历史测试或文章观点冒充本次实验。
- **权威边界**：下文“已核实事实”描述此版本上游；“项目消费”仅帮助理解已有设计，不批准新架构，也不替代项目 Spec/ADR。适用版本与条件匹配时可直接消费，只有越界、升级、反例或来源冲突时才重新调查。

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
- 本项目当前只有单 voter，不开放入站 Raft 复制接口，普通 KV Txn 不发送成员变更消息；据当前调用路径，内层错误预期只来自提交前的 Leader 拒绝。此结论以当前拓扑及调用面为条件，不可从 `ForwardToLeader` 变体名推广到多节点或任意重试历史，也不证明已取得 receiver 的请求一定未执行。本文不改变 KubeMeta 既有 `Unavailable` / `OutcomeUnknown` 分类；新增错误分支或跨 leader 重试策略需重新核实。

**证据**：S1 `Raft::client_write` 及其重试警告（632–665）；S2 `recv_msg`（74–91）；S3 应用后响应（772–805）、`DeleteConflictLog`（1663–1683）；S4 `OneshotResponder::from_app_data/send`（31–50）。

## K3：克隆共享 core；无界通道不提供背压；取消不撤队

**已核实事实**：`Raft` 的 Clone 复制 `Arc<RaftInner>`，不会新建另一套 core；`Raft::new` 使用 `mpsc::unbounded_channel` 建立 API 通道。core 消费写请求不以 receiver 是否存活为前置检查；默认 responder 向已关闭 receiver 发送失败只记录日志，不撤销 entry。读屏障的 `call_core` 也是先发消息再等待，取消调用方不能据此推断 core/网络工作已经结束。

**条件与不保证**：

- “取消不撤销”针对已经发送的工作，不声称尚未 poll/尚未入队的 future 也会执行。
- 通道无界不等于应用可以无限提交；限制在途工作是应用责任。
- 释放调用方资源与终结 raft 侧工作不是同一事件。不能因 RPC 超时或取消就推断在途容量已经归还。

**项目消费**：当前项目用 permit 和独立完成任务维持 raft 侧在途容量；这是项目策略，不是 OpenRaft 自动提供的机制。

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

## K6：Raft::new 会读取持久状态；fresh-start 是项目限制

**已核实事实**：`Raft::new` 取得 log store/state machine 所有权，先调用 `StorageHelper::get_initial_state` 再启动状态机 worker。初始状态加载涉及 vote、committed、日志边界、applied/membership；applied 落后于已知 committed 时重放已提交日志。此流程还会调用 `get_current_snapshot`；没有现成快照但日志已被 purge 时可能构建快照。

**条件与不保证**：启动调用快照接口不以“本轮是否主动触发 snapshot”为唯一条件。OpenRaft 支持恢复流程，不等于本项目的适配器已经完整支持它；当前 KubeMeta 的空目录前提、无恢复承诺来自项目设计，不能写成库只支持空目录。

**证据**：S1 `Raft::new`（230–270）；S7 `StorageHelper::get_initial_state`（65–170，含重放和快照分支）。

## K7：默认快照阈值为日志数量；Never 不是禁用全部快照路径

**已核实事实**：默认策略为 `LogsSinceLast(5000)`，条件比较 committed 的 next-index 与上次快照的 next-index 加阈值；不是“5000 个业务 key”或“5000 个成功业务事务”。`SnapshotPolicy::Never` 使该自动策略判断为 false，应用仍可手动触发快照。

**条件与不保证**：`Never` 不等于启动不查询快照，也不能屏蔽 K6 的恢复分支或替代快照接收/安装能力。当前项目的 `Never` 必须结合空目录、单节点及不调用未实现接口等前提理解；改变任一前提时重新检查可达路径。

**证据**：S8 `SnapshotPolicy::should_snapshot`（27–47）、`Config::snapshot_policy` 默认值（165–171）；启动分支见 S7。

## K8：单 voter 减少远端通信，但不是通用网络与就绪保证

**已核实事实**：`initialize` 用于 pristine 节点，以初始 membership 启动集群并推动选举；它不是反复重启时清空/覆盖存储的接口。投票 RPC 排除 self；线性读检查以 self 的确认开始，单 voter 可以不向远端发 heartbeat。网络调用通过 `RaftNetworkFactory/RaftNetwork` 适配，入站通过 Raft 的 append/vote/snapshot API 进入库，不要求应用另建 Raft 消息泵。

**条件与不保证**：结论只覆盖已核实的单 voter 路径，不推广为包含远端成员/learner 的网络零调用或集群可用性承诺；不能把 `initialize` 返回当成任意集群的 readiness 证明。多节点传输、重试、身份校验仍需另行设计与核实。

**证据**：S1 `initialize`（690–729）及入站 API；S3 leader 检查（284–332）、投票排除 self（1058–1065）；S9 `RaftNetworkFactory` / S10 `RaftNetwork`。

## K9：D/R 与 serde 约束不指定磁盘编码

**已核实事实**：`RaftTypeConfig::D` 与 `R` 分别约束为 `AppData`、`AppDataResponse`；开启 `serde` 后 `OptionalSerde` 引入 `Serialize + Deserialize` 要求。OpenRaft 不因此替应用选择 bincode 磁盘布局。未启用 `generic-snapshot-data` 时，`SnapshotData` 要求 `AsyncRead + AsyncWrite + AsyncSeek` 等能力，不要求把整个快照放进内存。

**条件与不保证**：`D` 只包含写命令、`R` 的业务枚举形状、bincode 编码及 `SnapshotData = tokio::fs::File` 都是本项目选择；切换 serde、snapshot feature 或编码格式需分别复核类型约束与持久数据兼容性。

**证据**：S11 `OptionalSerde/AppData/AppDataResponse`（128–200）；S12 `RaftTypeConfig`（49–106）；默认 responder 选择见 S1 `declare_raft_types!`（123–174）。

## K10：shutdown 不等于全任务排空或状态机 worker join

**核实基线**：2026-09-22，固定发布包 commit `8815cdba2826f74e848acef361ad03f93bb1c3f8`，storage-v2/serde、TokioRuntime、默认 responder。方法：只读核对 Raft::shutdown、RaftInner::join_core_task、sm::Worker、TickHandle；不是运行实验。

**已核实事实**：

- `Raft::shutdown` 取一次关闭 sender，等待 core task，然后关闭并等待取得的 tick JoinHandle；不等待 SM worker handle，也不排空 API/notify 队列。
- core 主循环优先响应 shutdown；已 admission 到 API channel 的请求不因此保证提交。项目须先停止派发/admission，等待自己的完成任务终结，再关闭 Raft，不能把调用方取消视为排空。
- core 持有 SM handle 的强 command sender；core 结束后 sender drop，SM worker 收到已排队命令后才观察通道关闭并退出。其 JoinHandle 被丢弃而非 await，因此 shutdown 返回后仍可能有 SM 工作。
- 当前单 voter、Never、无远端成员时，没有远端 vote/replication 或自动 snapshot builder；self-quorum 读屏障不创建远端等待任务。不能将多节点子任务泛化为当前必然存在。
- StateMachine 自身持有的 drop 通知可以观察该对象/资源释放；ViewReader 或 Peer clone 的 drop 不能替代。即使有通知，也不能将其写成 OpenRaft worker JoinHandle 已 join。
- 当前 shutdown 丢弃 core join 结果与 tick JoinError，返回 Ok 不证明没有 core fatal/panic。metrics.running_state 可观察正常收尾路径的 core fatal，主动关闭的 Stopped 是预期结果；panic 未执行 metrics 收尾时不能靠该字段获得完整错误。

**条件与不保证**：上述是库边界，不批准项目降低既定关闭承诺，也不替代项目完成任务追踪。并发调用时 tick handle 只被一个调用取走，其他调用不能各自据此证明已等待同一次 tick join；项目若承诺每次 shutdown 返回均已收束，应串行化自身关闭。DB 由 SharedStorage/RaftLogStore 的 Arc 所有权决定，NodeStorage::shutdown(&self) 不释放仍由节点持有的 DB。


**关闭后只读探测（2026-09-22 补核实）**：`join_core_task` 在返回前把结果放入私有 CoreState::Done；此时 API receiver 已关闭。随后调用 `Raft::is_initialized()` 会经发送失败路径取得该停止原因，因而可区分预期 `Fatal::Stopped` 与 `Panicked/StorageError` 等可观察 core fatal，而不追加业务命令。这个探测只用于 shutdown 已返回之后，不证明收到全部 SM/tick 错误；SM 退出通知也不分类正常/异常。来源：S1 `is_initialized`、S2 `send_msg/get_core_stopped_error/join_core_task`，经独立源码审阅核对。
**证据**：S1 `shutdown`（892–909）、S2 `join_core_task`（225–249）、S3 `main`（223–252）、主循环（917–960）及 self-quorum（293–313）、S6 `spawn/worker_loop`（43–126）、S14 `Handle`、S15 `TickHandle::shutdown`（126–148）。

## K11：new 失败的 tick 取消与单 voter 就绪

**已核实事实**：`Raft::new` 先 spawn tick，再读取 StorageHelper 初始状态，成功后创建 SM worker/core。初始读取失败时尚无 Raft 返回给调用方，局部 TickHandle Drop 只发取消信号；enable_tick=false 仅关闭 tick 消息发送，不避免创建 task。当前 API 无法让调用方等待这一失败路径的 tick JoinHandle。

单 voter 的 initialize 回执不等于 Leader：仍须处理持久化 vote 后的本地 VoteResponse。可等待 Leader/current_leader，再执行 ensure_linearizable 等应用水位；失败须传播并收尾。初始化成功后调用方持有 Raft，可以显式 shutdown；Raft::new 自身失败则只有库内部 Drop 取消保证。

**条件与不保证**：不承诺任意 new 失败返回时所有内部任务已经实际退出；也不以最后一个 Raft clone 的 Drop 代替显式等待。涉及该保证的项目规格须先解决差异，不得让实现 agent 猜测。

**证据**：S1 `new`（230–327）、`initialize`（690–729）、S3 本地 SaveVote 回执（1635–1663）、S15 Drop/spawn（41–79）、S16 `Wait::state/current_leader`；其余恢复边界见 K6。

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

## 项目对照与重新核实条件

- 当前类型配置、单组 Raft 构造与 `SnapshotPolicy::Never` 设置见 [`server/src/raft.rs`](../../../server/src/raft.rs)，节点级 bootstrap 编排见 [`server/src/bootstrap.rs`](../../../server/src/bootstrap.rs)（原 node/bootstrap.rs 经两轮迁移：2026-10-07 迁至 node 根，2026-10-16 起为顶层 bootstrap 模块）；本文不扩展当前功能边界。
- 既有设计来源：[ADR-030](../stages/005-single-node-raft-flow/docs/adr/ADR-030-async-flow-shape-and-router-registry.md)、[ADR-026](../stages/004-openraft-integration/docs/adr/ADR-026-state-machine-assembly.md)、[ADR-025](../stages/004-openraft-integration/docs/adr/ADR-025-fresh-start-config-assembly.md)。这些记录项目当时的选择，不作为上游事实的唯一证明。
- 当前行为入口：[请求生命周期](../architecture/request-flow.md)。项目的 permit、完成任务、完整视图发布及 fresh-start 限制与库事实分开维护。
- 升级 OpenRaft、改变 feature/runtime/responder、引入多节点/learner、实现快照或恢复、改变存储执行方式时，只重新核实受影响条目并更新本文；不因一个条目失效而重读整个库。
- 本文不证明跨节点故障恢复、任意错误安全重试、全局 exactly-once 或性能上界；超出已列条件的结论应标为待核实，不以缓存补猜。
