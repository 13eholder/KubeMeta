# 请求生命周期：从 gRPC 到 MVCC

**最后核实**：2026-10-17

## 启动装配顺序

构造与资源添加分离；client 端点绑定、Scheduler 控制面装配、存储启动、心跳监督与对外服务由顶层 `bootstrap`/`server` 模块编排：

节点实现按职责拆分：`node.rs` 保留 `NodeStorage` 与根出口（含协议无关的只读 `HeartbeatSnapshot`），`node/global_ctx.rs` 管理共享上下文和 Region 描述，`node/router.rs` 管理内部登记和派发；Router 是 node 内部实现，不对其他顶层模块开放。启动编排自身分三层：`bootstrap.rs` 持有总体顺序与唯一 `BootstrapError`，`bootstrap/node.rs` 执行目录、共享存储与并发启动协调，`bootstrap/region.rs` 执行单 Region 的 create → start → add。Scheduler 控制面与心跳 RPC 由顶层 `scheduler` 模块承载（只依赖 proto/tonic 与自有 DTO）。冷启动入口（devstart）为每次部署创建专用临时目录与新的非零 cluster_id，先启动 Scheduler 并以真实 GetMembers 建立 readiness barrier，再启动 Server；收到退出或子进程失败后终止并等待双方，再清理自身目录。

```text
main：Config::load（生产唯一解析点）→ start(config)
→ 网络配置校验：peer_url 端口 0、scheduler_endpoint/client_url/peer_url 非 http scheme（含 https）
  → BootstrapError::Network
→ TcpSocket::bind(client_listen_address)：只 bind 不 listen，先于任何 Scheduler 副作用
  （端口冲突不消耗元数据与目录；client_url 端口也为 0 时以实际绑定端口替换，否则保持独立通告值）
→ Scheduler 控制面（经 scheduler 模块；共享统一总预算 10 秒、单次 RPC deadline 2 秒、50ms 起步退避）：
   GetMembers（取 cluster_id）→ AllocId(store_id) → PutStore（client_url 按 advertise 规则、peer_url）
   → AllocId(region_id、peer_id) → Bootstrap
   可重试结果：连接拒绝、Unavailable、等待响应超时/DeadlineExceeded、响应前 EOF/reset（按结果未知处理）；
   GetMembers 与 AllocId 的超时重试按新申请处理（允许 ID 跳号）；
   PutStore 与 Bootstrap 复用同一完整请求与已保存的三类 ID，不重新 AllocId，Bootstrap 共 3 次尝试且全部在预算内
→ 构造完整 StoreMeta（动态 cluster_id/store_id、Region 描述含 peer_id、范围 [/registry/, /registry0)、epoch (1,1)）
→ bootstrap_node(config, store_meta, tso)：tso 为发现成功后由控制面 Client 派生的 TSO 窄句柄
   （复用已绑定 Channel/cluster_id/重试策略；原 Client 仍交给 Server 心跳使用）
   创建数据/快照目录 → SharedStorage::open（每节点一次）
   → 移入 Arc<GlobalCtx>（config + store_meta，共享后不可变）→ NodeStorage::new（空 Router，私有持有 tso）
   为每个已描述 Region 先提交独立 Tokio task（提交前记录该组固定 10 秒 deadline），全部提交后按完成顺序观察：
     task 内 bootstrap_region 显式编排（创建与启动共用原组 deadline）：
       ├─ node.create_peer(region_id)（只创建；peer_id 取自 Region 描述）
       │  ├─ raft::create_raft(peer_id, region_id, &storage)（内部构造 LogStore/StateMachine/reader/固定配置/NetworkFactory
       │  │  → Raft::new，返回封装同源 Raft/reader 的 RaftGroup）
       │  └─ Peer::new(peer_id, region_id, ctx, raft_group, tso)（不初始化单 voter；构造时核对三方身份一致；
       │     NodeStorage 在 create_peer 时按 Region 克隆注入 tso，句柄不进 GlobalCtx）
       ├─ peer.start() → raft::start_single_voter(&group, peer_id)
       │  （以 peer_id 初始化唯一 voter → wait leader → ensure_linearizable；成功返回前复核三方身份一致）
       └─ add_peer 经 Router::register 登记（start 成功后，登记前检查期限并复核三方身份一致）
   全部组成功才返回 Arc<NodeStorage>
→ bootstrap 组装 Server（持有已 bind 未 listen 的 socket 与 local_addr、Arc<NodeStorage>、scheduler 客户端、心跳配置）
→ serve：启动 Store/Region 两个心跳任务（JoinSet），首次 RegionHeartbeat ACK 校验通过后 socket.listen
   → 注册原生 `kubemeta.Kv` 一个 gRPC service（Range/CompareAndMutate）
   → select! gRPC、外部 shutdown 与心跳任务完成；退出信号触发优雅结束
```

首次 RegionHeartbeat ACK 之前 client 端口未 listen，连接被拒绝；listen 之后才对外服务 KV。独立 peer_url 只登记、不监听、不发 Raft 网络 RPC。bootstrap 或装配失败时 socket 随句柄释放，连接关闭。

目录、DB 和 Raft 等运行操作失败直接返回错误，已创建资源随句柄释放，不做回收等待与关闭收束。`StoreMeta::add_region` 的重复/非法/重叠描述、`Router::register` 的重复登记、`NodeStorage::create_peer` 收到未描述 Region 与 peer_id 三方错配均按[系统不变量](invariants.md) fail-fast。启动路径真实失败统一归唯一 `BootstrapError`：client bind 归 `BindClient { address, source }`，目录创建归 `PrepareDirectory { path, source }`，DB 打开归 `RocksDb`，网络配置拒绝归 `Network`，Scheduler 控制面失败归 `Scheduler { operation, source }`（发现、发号、注册、Bootstrap 请求失败与响应协议错误，保留 operation 与来源）；`create_peer` 传递配置校验/Raft::new 的 `RaftStartError`，独立 `Peer::start` 传递 initialize/Leader 等待/线性读的 `RaftStartError`；`bootstrap_region` 将创建和启动两步的失败统一组合为 `Region { region_id, source }`，本地单组 deadline 到期返回 `RegionTimeout { region_id }`。Scheduler 返回已有 Bootstrap 记录属不变量破坏，直接 panic!，不产生错误变体。CLI 立即终止并输出可得来源链。

每组 10 秒期限覆盖该 task 的排队等待与组内构造、启动、初始化、就绪、登记全程，不按阶段重置，不计入之前的网络配置校验、client 端点绑定、Scheduler 控制面与节点级目录/DB 准备；到期判定在 task 内完成（迟到返回的 Ok 判为超时，协调者晚收集不误报）。观察到首个普通失败或超时后，先对其余启动 task 请求取消，随即返回该失败：不等待取消完成、不 drain/join、无后台收尾任务；已观察到的 task panic 先请求取消再恢复 unwind。返回不保证其余 task 已退出、OpenRaft 内部任务已关闭、DB 锁已释放或已发生的初始化/登记已回滚（release `panic=abort` 下 panic 直接终止进程）。

`region_id` 不是配置项：生产 store_id、region_id 与 peer_id 由 Scheduler 统一 Allocator 在控制面装配中分配，bootstrap 在共享前以 `RegionMeta::interval(start, end, peer_id)` 逐项建立描述；一个描述恰好对应一个 LogStore、StateMachine、Raft 与 Peer，共享 DB 与 GlobalCtx，不共享 MVCC writer、revision 或 permit。启动前 Store 数据目录须不存在或为空，由部署方保证；无恢复语义（见[系统不变量](invariants.md)受信部署前提）。

## 心跳与监督

Store 心跳与 Region 心跳从真实 Peer/Raft 状态读取：Server 经 `NodeStorage::heartbeat_snapshot` 采集只读 `HeartbeatSnapshot`（region/peer 身份、epoch、leader/term、applied watermark、last-log），显式转换为 scheduler 模块的输入 DTO 后发出；Store 心跳的容量类数据来自 Server 与配置层面，不穿透 Peer/Raft。心跳间隔默认 Store 10 秒、Region 60 秒（`scheduler.store_heartbeat_interval_ms` 与 `scheduler.region_heartbeat_interval_ms` 暴露，测试用小值覆盖），两条流均消费响应。

ACK 校验分两层：公共信封要求 header 存在、cluster 匹配、无业务错误；RPC 专属要求 RegionHeartbeat 的 region_id 匹配、StoreHeartbeat 的 store_state=UP 且时间字段可表示。通过校验才清零失败计数或开放 listener。每次 StoreHeartbeat 与每个 RegionHeartbeat 输入设 5 秒 ACK deadline，超时取消并重建流、计入连续失败；运行期断流以固定 1 秒退避重连，连续失败 5 次即 panic!。

Server 持有两个心跳任务的 JoinSet，serve 同时 select gRPC、外部 shutdown 与任务完成，观测到心跳 panic 后 `resume_unwind` 传播；正常关闭先取消两个心跳循环并 await，最后释放 Scheduler 连接与 Node 资源，不泄漏无界队列。

## Scheduler 独立启动与请求流

Scheduler 与 Server 是两个独立进程形态，启动共用同一 TcpSocket 两阶段机制（bind 与 listen 分离）：Scheduler 的 bind 先于元数据打开，Server 的 bind 先于任何 Scheduler 副作用；两者都在对外服务前的最后一步 listen——Server 额外要求首次 RegionHeartbeat ACK 通过。

```text
scheduler main：Config::load → start(config)
→ reserve(listen_address)：按地址族 TcpSocket::new_v4/new_v6 + bind，读取实际地址
  （bind 失败不创建 data_dir/DB；端口 0 取实际端口）
→ Metadata::open(&config, Arc<FatalState>)（返回 Metadata、Allocator 持久状态与 TSO 记录三元组；
   首次打开原子写 cluster+allocator+初始 TSO 上界 1；重开全量校验）
→ Allocator::new(metadata, persisted, id_window) → TsoAllocator::new(metadata, tso_record) → Scheduler::new
→ 返回 Server{socket, local_addr, scheduler, fatal}    未 listen，connect 被拒
→ serve：socket.listen(1024)（失败 → ServeError::Listen）→ 注册 kubemeta.scheduler.SchedulerServer
   shutdown = 外部信号（main 为 ctrl_c）或 fatal watch 任一触发
   收束后：FatalState 有首错 → Fatal；tonic 返回错误 → Serve；两者皆无 → Ok(())
```

请求路径：unary 入口先 `ensure_serving`（poisoned → `tonic::Status::unavailable`）；GetMembers 只豁免 header/cluster 校验，不豁免 fatal 门禁。decode（含 cluster_id 比对与字段校验）后经 Metadata/Allocator 执行；业务错误一律编码进 `ResponseHeader.error` 信封、gRPC OK。RegionHeartbeat 每条流一个任务、mpsc 容量 1、逐输入同序响应；fatal、输入关闭/错误、输出关闭均终止流且无永久任务。Tso 双向流同样逐请求同序响应：peek 要求 count=0、分配要求非零 count、min_revision 非负，模式非法走 InvalidRequest 信封不改状态、流继续；发号计算溢出 panic 经流任务监督上报 fatal；流任务的 panic 由独立监督任务经 `Metadata::report_tso_task_failure` 上报，不依赖等待方存活。硬状态写入（含 TSO 上界扩窗）先同步落盘（共享 Db `meta` CF）再在 published 写锁内一次发布；软状态（统计/runtime）重启清空。Bootstrap 提交后 GetRegion/ScanRegions 即可返回该 Region 的路由，但 leader 要等 Store 首次 RegionHeartbeat 上报并校验通过后才出现；此前返回的路由无 leader，Go Client 在预算内等待。

## Go Client 发现与请求路径

`New` 以 `Config.Endpoints` 为 Scheduler 引导地址，在有界发现（默认 5 秒，取 cfg.Context/DialTimeout 更早期限）内经 GetMembers 校验响应并绑定非零 cluster_id；失败关闭部分连接，不返回半构造 Client。普通调用按 key 走 compat 两阶段：

- 阶段一（不依赖身份）：参数与形状正规化，产出路由 key 与完整有限范围；
- 路由：按 key 查本地路由缓存，缺失或过期时经 Scheduler 查询刷新；leader 缺失在预算内等待，完整范围必须由同一 Region 覆盖；
- 阶段二：把真实 `RequestHeader{cluster_id}` 与 `RegionContext{region_id, epoch}` 绑定到原生请求，经 Store 的 `client_url` 发起数据 RPC（连接按身份/URL 复用，刷新不能使旧结果覆盖新状态）。

尝试上限为 1+MaxUnaryRetries（零值 3 次总尝试），默认退避 50ms，有界等待可取消；每次调用合并原 context 与客户端关闭 context。读的 transport 失败与暂时拒绝可重试；写只重试确定未生效的拒绝，已发出的 transport 失败与 OutcomeUnknown 保守返回，不重放。响应 cluster 与绑定值不匹配时返回 `rpctypes.ErrClusterIDMismatch`，后续调用持续失败且不自动重绑定，调用方须新建 Client。`Endpoints()` 返回引导地址副本；`Close` 幂等并取消后台与在途等待、释放全部连接；`Ctx` 在关闭后结束。未实现的公开能力保持显式 panic/unavailable。

## 请求头与路由前提

数据面请求必需原生 `RequestHeader{cluster_id}` 与 `RegionContext{region_id, epoch}`。service 的 `command_meta` 依次验证：header 存在且 cluster_id 与共享 `StoreMeta` 严格相等（不符 → `InvalidRequest.cluster_id_mismatch`，永久拒绝）、context 与 epoch 存在、wire 必需字段与 oneof 变体完整（含 kind/condition/mutation/failure 存在性、未知 enum、区间 `end <= start`）与数值可表示性转换（失败 → `InvalidRequest`）；业务形状矩阵由 Client 独占，服务端不重复校验，转换层无法把 wire 请求正规化为单资源视图时以 `UnrepresentableRange` 领域错误拒绝（见 [API 子集](api-subset.md)）。Router 精确匹配 region_id：未注册/0 → `RegionNotFound`；命中后请求 epoch 与不可变描述（Scheduler 装配固定 `(1,1)`）严格相等，不等 → `EpochMismatch`（不缓存、不回写描述）。不存在 `0` 号默认 Region。已解析 Peer 再核对 route.region_id 与自身一致（不一致 → `RegionMismatch`），随后在 admission 前执行范围门禁（见写/读路径）；本轮 /registry/ 范围包含健康检查 key /registry/health，不包含 compact_rev_key。

## 写路径（Txn）

```text
gRPC task
└─ service::compare_and_mutate        wire 解码与领域转换（业务形状矩阵归 Client）；身份逐请求取共享 StoreMeta
   └─ NodeStorage::txn
      └─ Router::txn               resolve（读锁内精确查找 region_id + epoch 严格相等）→ clone Peer，
                                  锁外由私有 command_timeout() 即时换算 deadline（不缓存配置）
         └─ Peer::txn(meta, deadline, TxnCommand)
            ├─ 核对 route.region_id == self.region_id                 不一致 → RegionMismatch
            ├─ ensure_point_in_region(command.key)   越界 → KeyOutOfRegion（admission 前拒绝，不占 permit）
            ├─ permits.acquire_owned（select! 与 sleep_until(deadline) 竞争）   超时 → NotAdmitted（未入队）
            ├─ 入同 Region 共享写队列（PeerExecution）：批次只为当前已等待写取号，
            │   下界 = max(各成员已观察 F, 当前视图 F)；按 TSO 返回区间固定槽位、次序 admission
            │   TSO 失败/超时（admission 前）→ NotAdmitted；诊断入 Unavailable
            ├─ client_write_ff(RaftCommand::Txn{revision, command})   失败/超时 → NotAdmitted（未入队）
            └─ admission 成功 → permit+receiver 立即移入 tokio::spawn 的完成任务（中间不得有任何 await）
               └─ 请求任务等待转交结果：
                   超时 / 结果丢失          → OutcomeUnknown{Timeout|ReplyLost}（不可区分已提交与否）
                   Ok(Err(ClientWriteError)) → NotAdmitted（当前单 voter 普通 Txn 的追加前拒绝，可安全重试）
                   Ok(Ok(Txn))               → TxnOutcome（RaftOutcome::Txn 解包）
                   Ok(Ok(RevisionReject))    → 仅此回执允许换号重提：首次外至多 3 次，同一逻辑请求
                                              持原 permit、共享原 deadline 重新入队；耗尽/取消/过期 → NotAdmitted
                   Ok(Ok(Advance/None))      → 控制日志结果，不作为 Txn 回执
```

- admission 成功后到 spawn 之间不得插入任何 await（取消窗口内 receiver 已存在而 permit 仍归请求任务，任何 await 点的取消都会破坏有界性）。
- 完成任务持有 permit 直至回执终结并交付结果；openraft 异常不 resolve 则 permit 不释放（fail-stop）。替换提案不重新申请自己仍持有的 permit。
- deadline 只约束等待段（permit/取号/admission/回执共享同一次绝对期限），不约束同步执行段。各等待段使用 `select! { biased; ... }`，结果分支在定时器分支之前；同次轮询结果已就绪时优先处理结果，deadline 不是同步执行的硬截止时间。前次尝试已确定拒绝、正在等待下一轮号码时，结果分类仍是确定未生效（NotAdmitted 语义），不误报未知。

## 读路径（Range）

```text
service::range → NodeStorage::range → Router::range → Peer::range
└─ 核对 region_id → ensure_range_in_region(command.range().full())   越界 → KeyOutOfRegion
└─ 入同 Region 共享读批（PeerExecution）：peek 发出前冻结批次（后到读进新批），
   批次下界 = max(各成员已观察 F, 当前视图 F)；新鲜 peek 返回 C
└─ 目标判定：latest(0) → 目标 C；正数 R：R ≤ C → 目标 R，R > C → FutureRevision；负数 → 原生空读
└─ 加载完整 AppliedView：F ≥ 目标 → 直接扫描；F 不足 → 提交 Advance(目标) 覆盖整批，
   回执后重载视图并核验完整 LogId 与 F 达标（承诺缺失 → fail-fast）→ 扫描
└─ 扫描（显式目标过滤，响应头 revision = C）→ permit 归还（持到屏障真实终结并覆盖扫描全程）
```

范围门禁消费已正规化的 Command：点查满足 start <= key < end；有限区间要求完整包含于本组范围，无上界区间不可能落在有限 Region 内。拒绝不裁剪、不跨组转发、被拒读不占 permit。等待/屏障失败 → `ReadUnavailable`；请求超时/取消只停止等待，不提前归还容量；批次成员各自保持原 deadline 与取消状态，一人终止不取消仍有效成员，必要时剩余预算内重组批次。已发出 peek 不复用给后到读；分配响应不能冒充新读 peek；取消不回滚已提交的 Advance。扫描只使用同一完整 `AppliedView` 中的 `MvccView`，按固定目标做历史过滤；分页固定原快照目标，不随后续响应头漂移。service 不直连 MVCC reader。revision 全局发号、Region 间共享同一序列；F 与 MVCC 视图按组独立。

## apply 行为表（raft/state_machine.rs）

| EntryPayload | MVCC | applied/membership/watermark | 结果 |
|---|---|---|---|
| Blank | 不动 | applied 前进 | `RaftOutcome::None` |
| Membership(m) | 不动 | membership 更新；applied 前进 | `RaftOutcome::None` |
| Normal(RaftCommand::Txn{revision}) | r>F：`apply_txn` 消费显式 r（空操作不建版本）；term 由 raft 层补填 | applied 前进；F=r | `RaftOutcome::Txn(outcome)` |
| Normal(RaftCommand::Txn{revision}) | r≤F：不求值 compare、不改 MVCC | applied 前进；F 不变 | `RaftOutcome::RevisionReject{watermark}` |
| Normal(RaftCommand::Advance{revision}) | 不动 | applied 前进；F=max(F,T) | `RaftOutcome::Advance{watermark}` |

Normal 臂类型穷尽，无非法变体分支。raft 层在批次末无条件经 ArcSwap 发布包含 MVCC 视图、last-applied、membership 与 watermark 的完整 `AppliedView`，发布先于 apply 返回；MVCC 自身不负责发布、不发号。revision 由 Scheduler TSO 全局发号、可以稀疏；有效命令（含空操作）以携带的 r 推进 F。

## 响应头组装

成功路径经 `response_header` + `result_meta` 同次组装：`execution` 字段携带 `ResultMeta`（store_id、region_id、revision、raft_term；无 member_id，Go 兼容侧才把 store_id 映射为 MemberId）。失败路径 `ResponseHeader.error` 携带类型化信封（requested/actual、revision、cause、可得诊断），不含 execution/result，gRPC 仍返回 OK；只有 transport/codec 失败才返回 `tonic::Status`。没有成功结果不构造成功响应。

## 失败与退出语义

启动装配的目录、DB、Raft 等运行操作失败直接返回错误，已创建资源随句柄释放；描述与登记的不变量破坏、`create_peer` 收到未描述 Region、peer_id 三方错配与 Scheduler 已有 Bootstrap 记录均按[系统不变量](invariants.md) fail-fast，启动错误经 `ConfigLoadError` 与唯一 `BootstrapError`（含 `Network`/`Scheduler` 类变体）及其下层 `RaftStartError` 保留实际可达来源，CLI 立即终止并输出 source 链。Region 启动失败/超时后请求取消其余启动 task 即返回，不等待收尾。serve 负责 gRPC 服务生命周期与心跳监督：退出后节点句柄随之释放，库内 core 与状态机任务随后自行退出并释放 DB 文件锁；心跳连续断流触发 panic! 时经 JoinSet 观测后 `resume_unwind` 传播，进程终止。进程不等待、不检测停止原因，也不会删除目录或执行恢复。

## 关键配置

`Config` 仅在进程入口解析一次（`bin/server.rs::main` 的 `Config::load`）并移入 `GlobalCtx`，共享后不可变；组件不缓存配置字段或子配置。网络配置含 client 监听地址、client_url 与只登记的 peer_url；`[scheduler]` 节提供 endpoint 与两个心跳间隔毫秒字段（serde 默认 10000/60000）；URL/scheme/端口校验在 `server::start`，config 只解析。Router 每次由共享配置即时换算等待期限；Peer 构造时按 `admission_permits` 自建本组 Semaphore；请求 deadline 是运行状态，不是配置副本。schema 见 `server/src/config.rs`（`deny_unknown_fields`），配置文件见 `server/config/config.toml`。
