# ADR-030：异步调用流程形状与 Router 注册表化重构

## 状态

已接受。2026-09-16 用户指令执行即批准，实现完成并通过全部门禁（fmt/check/test/clippy -D warnings/release smoke 与 gate 形状单测），AdversarialReviewer 两轮设计审查与实现终审均已关闭，证据见 [VERIFY](../../verify/VERIFY.md)。

原提议基于 tinykv 异步数据流对标分析提交，经用户六项裁定与两轮对抗性审查定稿。四项阻塞发现全部采纳：**Txn/Range 统一由不可取消的完成任务持有 permit 至 raft 侧终结**（ff→spawn 间不得 await；屏障首次 poll 前 spawn）；**装配顺序计数器先行**；**admission 后错误保留原生拒绝层三分支**；**fresh-start/零身份改述为操作者前置条件**。非阻塞建议全部采纳：closed 解析统一、文件清单补全、tinykv 措辞与既有测试数量（3 个）修正、流水线证明改为 crate 内模块单测 + 受控完成 gate、时延比例降为非门禁观测。

2026-09-18 用户裁定三轮修订：

1. **Region 显式契约**：接入客户端确定为自行实现的原生客户端（替换 k8s 内的 etcd 客户端库），region 由请求头显式指定；Router 删 `0` 号解析，收敛纯精确匹配。
2. **CommandMeta 字段保留**：`cluster_id`/`member_id` 不删，随根头透传（请求侧当前恒为零，身份校验语义随多成员 Stage 启用）。
3. **请求头零校验**：`command_meta` 是 `take(header)` 纯转换；region 缺失/0/未注册统一经精确匹配 miss → `Unavailable`；未读字段不执法；`InvalidArgument` 收敛为纯业务形状，`TxnCommand::try_from` 是唯一请求校验点。

第 1、3 条详见 §3；三轮差异记录见 [STAGE 差异表](../../STAGE.md)。本文取代 ADR-016 邮箱模型主体、ADR-019 的 D 双变体、ADR-028 §7 出站管道保留要求、ADR-015 的 region_id 配置字段（细目见「后果」）。

## 日期

2026-09-16（修订 2026-09-18）

## 上下文

### 阶段与前提

Stage 005 的目标是冻结单节点 Raft 的接口与端到端调用流程（启动、提案、读取、状态应用），明确不做多节点、成员变更、多 Region 调度与性能优化。项目既定前提：raft 算法与事件循环都交给 openraft。引入 tinykv 作参考，取其**异步数据流的形状**，而非功能清单。

tinykv 异步数据流的三个本质（对标结论，引用为其源码）：

1. **propose 与回执解耦**：propose 只登记回调（`proposal{index, term, cb}`，`kv/raftstore/peer.go:59-64`、`peer_msg_handler.go:524-530`），不在提议处等待；apply 时按 `(index, term)` 对账完成回调（`peer_msg_handler.go:368-385`）。
2. **批量推进**：raft worker 每轮截取当时积压的消息一次处理（`raft_worker.go:44-47`，是当时的 backlog 快照而非持续 drain 到空），按 region 分组 HandleMsg，再逐 peer 走一次 Ready；apply 逐条执行，每条各自提交一个 KV WriteBatch——`AppliedIndex` 与该条业务数据同批原子落盘（`peer_msg_handler.go:67-85`）。
3. **读与共识循环分离**：申请快照经 raft，数据扫描在调用方执行（`kv/storage/raft_storage/raft_server.go:140-170`）。

### openraft 已内建对应物（v0.9.25 源码核实）

- `Raft::client_write_ff`（`openraft/src/raft/mod.rs:674`）把提案送入内部通道后立即返回 `ResponderReceiverOf`——**成功仅表示 API 队列 admission，不代表 leader 已接受**；core 消费时不检查 receiver 是否存活（`core/raft_core.rs:1176-1177`），消费侧仍可明确拒绝（`core/raft_core.rs:488-495`）。receiver 为 openraft 自有 oneshot（`raft/responder/impls.rs:34-39`）：外层是接收成败，内层 `ClientWriteResult` 是 `Ok(Err(ClientWriteError))`（确定拒绝）或 `Ok(Ok(response))`。`Raft::client_write` = `client_write_ff` + await（`mod.rs:651-655`）。
- 入站 raft RPC 有直达入口：`Raft::append_entries`（`mod.rs:401`）、`Raft::vote`（`mod.rs:416`）、`Raft::install_snapshot`（`mod.rs:485`），由网络服务层直接调用，无需外部消息泵转发；网络边界仍须自带身份校验，本阶段不实现。
- `Raft::ensure_linearizable`（`mod.rs:572`）完成读屏障；读屏障请求同样经由内部 API 队列（`mod.rs:623-631`）。
- 内部 API 通道是 `mpsc::unbounded_channel`（`mod.rs:242`）：admission 定序在 openraft core，但**不自带背压**。
- `Raft<C>` 为 `#[derive(Clone)]`，内部 `Arc<RaftInner>`（`mod.rs:200-205`）——clone 共享同一内核。

### 现状与缺陷

- Peer actor 串行循环逐条处理，每条 Txn 内联 await admission 再 await 回执（`server/src/peer.rs:78-91、115-134`）——actor 同时等待的命令至多一个；超时后继续取下一条而已 admission 的提案仍挂在 openraft 内，故现状的未完成提案数并不恒为 1，**真正的缺陷是等待阻塞了后续命令的 admission**（`client_write_ff` 的流水线被退化）。
- 读屏障与视图扫描同样发生在 actor 循环内（`peer.rs:137-157`）：单个大读期间后续命令无法进入 admission，与 ADR-023 发布视图支持并发读者的设计意图矛盾。
- Router 上存在无契约的伪管道：`enum PeerMessage {}` 零变体（`router.rs:14`）、`outbound_rx` 从未被消费（`router.rs:25`、`node.rs:62`）、`GlobalCtx.router_sender` 挂 dead_code（`node.rs:23-24`）。openraft 的拉取式网络不需要它。
- `submit` 的 region 解析是单 Region 特化：迭代器取首项并检查第二项判断唯一性（结果与迭代顺序无关，但形状挡住多 Region）。
- `D = PeerCommand` 含 `Range` 变体，apply 以 panic 防御「Range 不得进日志」（`command.rs:31-35`、`raft/state_machine.rs:133-135`）——用运行时纪律代替类型约束。

## 决定

### 1. 提案流水线：等待归请求任务，定序归 openraft

命令执行形状固定为：请求任务内 `client_write_ff`（admission）→ 持有 receiver → 等待回执。**任何串行循环不得 await 回执。** 并发模型：tonic 为每个 RPC 分派独立任务，并发 RPC 即并发在途提案；admission 定序与共识归 openraft 内部 core；MVCC 唯一写者仍是 SM worker（ADR-023 不变）。

admission 后回执错误保持**三分支**（对齐现状 `peer.rs:123-128` 与 ADR-026/027）：

1. deadline 超时或 receiver 外层接收失败（结果丢失）→ `OutcomeUnknown`（可能已提交）；
2. `Ok(Err(ClientWriteError))`（openraft 原生确定拒绝）→ `Unavailable`（确定未在本 leader 提交，可重试/重定向）；
3. `Ok(Ok(response))` → 成功。

删除的只是自建 oneshot 层；openraft 原生 receiver 自带的外层丢失语义必须保留，不得因「oneshot 删除」而误删。admission 前（含 permit 等待）失败仍为 `Unavailable`（发送路径无挂起，`raft_inner.rs:64-72`，失败可确定未入队）。

### 2. Peer 从 actor 退化为可 Clone 的 Region 执行句柄，删除命令邮箱；permit 生命周期按命令分型

- 删除 `run` 循环、`Proposal` 信封、`PROPOSAL_MAILBOX_CAPACITY` 邮箱与 `PeerParams` 包装。Peer 收敛为 `{ region_id, ctx: Arc<GlobalCtx>, raft: Raft, view_reader: ViewReader, permits: Arc<Semaphore> }` 的执行句柄，构造直接串参数，方法为普通 async fn。
- Peer 实现 `Clone`：`Raft` 内部为 `Arc<RaftInner>`，`ViewReader`/`GlobalCtx`/`Semaphore` 经 Arc 共享——句柄复制即取用，无第二份状态。
- **permit 覆盖 Txn 与 Range，raft 侧工作统一由不可取消的完成任务持有 permit 至其终结**：读屏障同样经由无界内部通道（`mod.rs:623-631` → `raft_inner.rs:98-115` 先 send 后 await），取消发生在已入队未消费窗口时 rx drop 不撤队（`core/raft_core.rs:1173-1174` 无 closed 检查）——Range 与 Txn 同样存在残留窗口。
  - **Txn**：`client_write_ff` 成功返回 receiver 后**不得再插入任何 await**，立即把 permit 与 receiver 移入 `tokio::spawn` 的完成任务；请求任务只等待转交结果（同一 deadline 三分支错误）。完成任务持有 permit 直至回执终结。
  - **Range**：完成任务在**首次 poll 屏障之前**即 spawn，内联执行 `ensure_linearizable`（不受请求 deadline 约束）并持有 permit 至屏障终结，随后把 permit 与屏障结果转交请求任务做同步扫描；扫描期取消则 permit 随请求释放（扫描无 raft 残留），转交时接收者已消失则完成任务 drop 即释放。
  - 由此 openraft 内部未完成消息（提案与屏障）数 ≤ 容量——闭合「无界通道 + 反复提交-取消复用 permit」的漏洞。若 openraft 异常且永不 resolve，permit 不释放、存储以 `Unavailable` 表现——fail-stop 可接受。
- 修正「读不阻塞写」的表述：读不再被单个串行 actor 阻塞，但读与写共享 permit 容量，读风暴仍可使写等待（这是有界性的代价，不是缺陷）。
- 本 ADR 取代 ADR-016 §1（actor 与邮箱）、§3（`PeerState.cmd_sender`）、§4（邮箱分级）；其错误分层语义保留并由 §1 三分支显式延续。

### 3. Router 收敛为 Region 注册表 + 直接派发，删除伪出站管道

- 删除 `PeerMessage`、`outbound_rx`、`GlobalCtx.router_sender`。openraft 网络是拉取式：出站 RPC 由 `RaftNetworkFactory` 主动发起，入站 RPC 由网络服务层直接调用 `Raft::append_entries/vote`，不经 Router 转发。**本条显式取代 ADR-028 §7 对 router_sender/outbound 的保留要求与 ADR-016 §2 的入站消息泵要求**（阶段间设计演进，不回改封版历史文档）。
- Router 持 `RwLock<HashMap<u64, PeerState>>`，`PeerState = { peer: Peer, closed: bool }`：dispatch 在读锁内校验 `!closed` 后 clone peer、锁外调用；`closed` 表示逻辑关闭——不再接受新派发（`Unavailable`），在途命令允许完成。closed 检查与置位都在 map 锁内互斥，无需独立原子；本阶段无关闭调用方（单 Region 存活至进程退出），关闭写入方随多 Region 生命周期轮引入。
- 路由解析规则（2026-09-18 修订，同日两轮）：精确匹配 `region_id`，未命中 `Unavailable`，无任何通配解析。接入客户端为自行实现的原生客户端（替换 k8s 内的 etcd 客户端库），Region 由请求头显式指定——服务端对请求头**零校验**：`command_meta` 是 `take(header)` 的纯转换，region 缺失或 `0` 随精确匹配自然 miss，与未注册 Region 统一为 `Unavailable`（可重试语义，原生客户端按此编排重试）；根 header 的 `cluster_id`/`member_id` 与嵌套操作头未读即忽略，身份校验语义随多成员 Stage 启用。`InvalidArgument` 语义面收敛为纯业务形状，`TxnCommand::try_from` 是唯一请求校验点。多 Region 的 key→region 索引与 RegionMeta 缓存是后续 Stage 的路由设计，本 ADR 不预留空数据结构。
- ADR-014「Router 承载所有 Peer 生命周期」不变：生命周期即句柄的登记与移除。

### 4. 读路径两段分离

读屏障（`ensure_linearizable`）由完成任务执行、发布视图读取在请求任务内执行（见决定 2），两者都不进任何串行点；同步 O(N) 扫描仍占用 runtime worker（ADR-025 §6 同类已接受代价），本阶段不以性能猜测否决、也不宣称它绝不延迟其他任务。发布视图不滞后于读屏障的不变量（`peer.rs:144-147`）保持 fail-fast。

### 5. D/R 类型收敛与更名

`PeerCommand` 更名并收敛为 `RaftCommand { Txn(TxnCommand) }`（仅写命令，Range 不可表示），apply 结果类型更名 `RaftOutcome { Txn(TxnOutcome), None }` 并删除 Range panic 臂；读取命令不进入 `TypeConfig` 的 D/R 类型面。Txn 条件失败分支的回读结果属于 `TxnResult`，随 Txn 保留。取代 ADR-019 中 D 含双变体、靠提案前分流的部分。

### 6. 有界等待时长进 Config

`COMMAND_TIMEOUT`（3s，`peer.rs:14`）从常量移入节点配置；permit 等待、admission、回执等待三段共享同一期限。同步扫描的完成时间不构成可抢占的硬 deadline（扫描不可中断，期限只约束等待段）。

### 7. 结果形状：outcome 携带 raft_term，节点身份由 Store 提供

删除 `Served<T>` 与 `ResponseContext`：静态身份（cluster/member/region）不属于每次调用的返回值。`TxnOutcome`/`RangeOutcome` 增加 `raft_term` 字段（`command/result.rs` 定义）——写路径由 raft 层 apply 时以 `entry.log_id.leader_id.term` 补填（与现状取 `response.log_id` 同源等价），读路径由 `AppliedView` 以 `last_applied` term 补填（与现状同视图同源）；mvcc 返回不含 term 的自有结果（MvccApplied/MvccRead），outcome 由 raft 层组装。`NodeStorage` 提供 `StoreIdentity`，Service 在构造时缓存一次，`response_header` 以 (identity, revision, raft_term) 组装——消费链含 `service/kv.rs` 的 Txn 顶层与嵌套 Put/Delete/Range 响应头，一并迁移。Peer/Router/NodeStorage 的方法返回裸 outcome。

### 8. Region 身份由 Node 分配，不进配置

`region_id` 绑定于 Peer，不属于部署配置：从 `NodeConfig` 移除（部分取代 ADR-015 的身份七字段）。**装配顺序**：`NodeStorage::new` 内先建局部计数器（初值 1）取首号，以同一号创建 log_store、build_raft、GlobalCtx、Router 与 identity，最后把已推进的计数器移入 NodeStorage；后续分配再用 `&self` 方法（`alloc_region_id`）。首个 Region = 1，与既有测试断言一致。节点局部计数器不宣称全局唯一或重启稳定；分裂新 Region 取号策略（计数器或调度器）由多 Region 轮裁定；`StoreIdentity.region_id` 现为「本节点唯一业务 Region」的分配记录，多 Region 后 header 的 region 归属随路由解析重定义。

## 考虑的替代方案

- **保留 actor，仅把回执等待 spawn 出去**：不采用。actor 退化为 admission 转发层，与直接调用 `client_write_ff` 等价，却多出邮箱、Proposal 信封与回执关闭语义三套机构。
- **PeerState 持 `Arc<Peer>`（无邮箱版）**：不采用。`Raft` 内部即 `Arc`，再包一层 `Arc<Peer>` 徒增间接；Peer 直接 `Clone` 值语义即句柄复制。
- **permit 统一随请求任务释放（本 ADR 初版方案）**：不采用。admission 后取消/超时释放 permit 而提案继续，反复提交-取消可复用容量留下无界积压（审查发现）；有界承诺因此为假。
- **屏障在请求任务内 await 后再转交 permit**：不采用。首次 poll 已发生，取消窗口内屏障消息已入队而 permit 可被释放（审查反例，`raft_inner.rs:98-115`）。
- **保留出站管道等待未来 raft 消息**：不采用。openraft 入站/出站路径均不经外部泵（源码核实）；无消费者的通道是被误用即阻塞的占位。
- **无界并发 admission**：不采用。openraft 内部通道无界，必须有信号量闭合。
- **立即实现读屏障水位共享（多读合并屏障）**：推迟。合并属性能优化，待有并发读负载证据再做。
- **超时与信号量容量写死在代码**：不采用，均为部署参数，进 Config。

## 后果

- 后续命令不再被前一命令的等待阻塞 admission；读不再被串行 actor 阻塞（与写共享容量）；Proposal/自建 oneshot/Served/ResponseContext/PeerMessage/outbound 管道全部删除；Txn/Range 各经一个有界完成任务持有 permit 至 raft 侧终结（完成任务数 ≤ permit 容量）。
- 需要迁移：`peer.rs`（actor → 可 Clone 句柄 + 统一完成任务 permit + 三分支错误）、`router.rs`（注册表直呼）、`node.rs`（装配顺序：计数器先行；StoreIdentity）、`command.rs` + `command/result.rs`（`RaftCommand`/`RaftOutcome`、outcome 增 `raft_term`）、`mvcc/state_machine.rs` 与 `mvcc/view.rs`（返回不含 term 的 `MvccApplied`/`MvccRead`，outcome 由 raft 层组装）、`raft/state_machine.rs`（apply 与 `AppliedView::range` 组装并补填 term）、`service.rs` + `service/kv.rs`（command_meta 纯转换、三参 response_header 与全部响应头组装点）、`config.rs`（超时与容量字段、删 region_id）；`router.rs` 测试支撑与相关单元测试随接口重写。
- 错误面：admission 后保持三分支（超时/丢失 → `OutcomeUnknown`；原生确定拒绝 → `Unavailable`）；删除的仅是旧 Proposal/Router 层自建回执通道及其关闭语义，openraft 原生外层丢失语义保留，完成任务的结果转交通道是新机制不受此限。
- 验收证据（经两轮审查修订）：流水线形状证明位于 **crate 内模块单测**（cfg(test) 可用、经 test_support 装配真实 Raft），用**受控完成 gate**——gate 只阻塞 A 的结果向请求任务交付（不伪造共识），A 到达 gate 通知测试、测试启动 B、观察到 B 的 admission 事件后释放 A gate，最后 await 两请求真实成功；watchdog 仅作死锁保险不作延迟门槛；gate 必须挡住 A 请求返回而非仅延迟计数，才能与串行 actor 区分。集成测试只测业务：16 并发条件写全部成功、revision 唯一；混合读写先 await 写成功再断言读回（重叠读允许旧值）；时延比例（`T_并发/T_串行`）为非门禁观测数据。既有集成测试为 3 个（`tests/server.rs:121,169,308`），`Config::new` 调用点一行适配 region_id 参数移除，语义断言零变化。
- 启动前置条件（经审查修订）：pristine `data_dir` 与合法身份由唯一维护者保证（ADR-028）；违反时不承诺友好检测——非空目录上的启动可能以 openraft initialize 失败 panic 收场，spec 不得将其表述为既有门禁。
- 维持不改：同步 RocksDB I/O 仍在 async 上下文执行（ADR-025 §6 决策继续有效）；多节点网络轮引入真实 RPC 后必须重估。本 ADR 不涉及 watch/lease/compact、快照、恢复与多 Region。
- 取代关系：ADR-016 邮箱模型主体与 §2 入站消息泵要求；ADR-019 的 D 双变体设计；ADR-028 §7 的出站管道保留要求；ADR-015 的 region_id 配置字段。ADR-014、ADR-023、ADR-025、ADR-027 不受影响。
