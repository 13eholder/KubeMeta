# 请求生命周期：从 gRPC 到 MVCC

**来源**：提升自 Stage 005 冻结契约 `design/raft-interface-contract.md` 与 ADR-030
**最后核实**：2026-10-11（Stage 009 原生切换：serve 只注册 kubemeta.v1.Kv，请求头/错误边界为原生信封；permit/屏障/启动生命周期不变）

## 启动装配顺序

构造与资源添加分离；网络预留、存储启动与对外服务三阶段由 crate 根普通函数编排：

节点实现按职责拆分：`node.rs` 保留 `NodeStorage` 与根出口，`node/global_ctx.rs` 管理共享上下文和 Region 描述，`node/bootstrap.rs` 执行存储启动，`node/router.rs` 管理内部登记和派发。以下 `node::bootstrap` 为根导出的启动入口，Router 是 node 内部实现，不对其他顶层模块开放。

```text
main：Config::load（生产唯一解析点）→ start(config)
→ StoreMeta::new(cluster_id, member_id) → add_region(1, [/registry/, /registry0))   生产固定 Region 1
→ 移入 Arc<GlobalCtx>（config + store_meta，共享后不可变）
→ server::reserve(listen_address)：bind socket 只预留不 listen（端口冲突不消耗 fresh 目录）
→ node::bootstrap(ctx)：创建数据/快照目录 → SharedStorage::open（每节点一次）→ NodeStorage::new(ctx, storage)（空 Router）
   为每个已描述 Region 先提交独立 Tokio task（提交前记录该组固定 10 秒 deadline），全部提交后按完成顺序观察：
     task 内 bootstrap_region 显式编排（创建与启动共用原组 deadline）：
       ├─ node.create_peer(region_id)（只创建）
       │  ├─ raft::create_raft(store_id, region_id, &storage)（内部构造 LogStore/StateMachine/reader/固定配置/NetworkFactory
       │  │  → Raft::new，返回封装同源 Raft/reader 的 RaftGroup）
       │  └─ Peer::new(region_id, ctx, raft_group)（不初始化单 voter）
       ├─ peer.start() → raft::start_single_voter(&group, ctx.store_meta.store_id)
       │  （initialize 单 voter → wait leader → ensure_linearizable）
       └─ add_peer 经 Router::register 登记（start 成功后，登记前检查期限）
   全部组成功才返回 Arc<NodeStorage>
→ Server::new(socket, local_addr, node)（纯构造，尚未 listen）
→ serve：listen → 原生 `kubemeta.v1.Kv` 一个 gRPC service（Range/CompareAndMutate）；退出信号触发优雅结束
```

目录、DB 和 Raft 等运行操作失败直接返回错误，已创建资源随句柄释放，不做回收等待与关闭收束。`StoreMeta::add_region` 的重复/非法/重叠描述、`Router::register` 的重复登记与 `NodeStorage::create_peer` 收到未描述 Region 均按[系统不变量](invariants.md) fail-fast。启动路径真实失败按模块归属返回具名错误：`server::reserve` 直接返回 `io::Error`；`create_peer` 传递配置校验/Raft::new 的 `RaftStartError`，独立 `Peer::start` 传递 initialize/Leader 等待/线性读的 `RaftStartError`；`node::bootstrap` 将创建和启动两步的失败统一组合为 `Region { region_id, source }`，并以 `BootstrapError` 组合目录 I/O、DB 打开与本地 `RegionTimeout { region_id }`；crate 根 `start` 以 `StartupError`（Io/Storage）聚合网络预留与存储启动。CLI 立即终止并输出可得来源链。

每组 10 秒期限覆盖该 task 的排队等待与组内构造、启动、初始化、就绪、登记全程，不按阶段重置，不计入之前的端口预留与节点级目录/DB 准备；到期判定在 task 内完成（迟到返回的 Ok 判为超时，协调者晚收集不误报）。观察到首个普通失败或超时后，先对其余启动 task 请求取消，随即返回该失败：不等待取消完成、不 drain/join、无后台收尾任务；已观察到的 task panic 先请求取消再恢复 unwind。返回不保证其余 task 已退出、OpenRaft 内部任务已关闭、DB 锁已释放或已发生的初始化/登记已回滚（release `panic=abort` 下 panic 直接终止进程）。

`region_id` 不是配置项：生产 Region ID 由 crate 根启动编排固定为 1，测试在共享前自己逐项 `add_region`；一个描述恰好对应一个 LogStore、StateMachine、Raft 与 Peer，共享 DB 与 GlobalCtx，不共享 MVCC writer、revision 或 permit。启动前数据目录须不存在或为空、身份合法，由操作者保证；当前无恢复语义，非空目录启动不支持且不承诺友好失败形态，日志落盘不能替代 MVCC 恢复。

## 请求头与路由前提

数据面请求必需原生 `RequestHeader{cluster_id}` 与 `RegionContext{region_id, epoch}`。service 的 `command_meta` 依次验证：header 存在且 cluster_id 与共享 `StoreMeta` 严格相等（不符 → `InvalidRequest.cluster_id_mismatch`，永久拒绝）、context 与 epoch 存在、业务形状合法（非法 → `InvalidRequest`）。Router 精确匹配 region_id：未注册/0 → `RegionNotFound`；命中后请求 epoch 与不可变描述（初始 (1,1)）严格相等，不等 → `EpochMismatch`（不缓存、不回写描述）。不存在 `0` 号默认 Region。已解析 Peer 再核对 route.region_id 与自身一致（不一致 → `RegionMismatch`），随后在 admission 前执行范围门禁（见写/读路径）；本轮 /registry/ 范围包含健康检查 key /registry/health，不包含 compact_rev_key。

## 写路径（Txn）

```text
gRPC task
└─ service::compare_and_mutate        native 校验/转换；身份逐请求取共享 StoreMeta
   └─ NodeStorage::txn
      └─ Router::txn               resolve（读锁内精确查找 region_id + epoch 严格相等）→ clone Peer，
                                  锁外由私有 command_timeout() 即时换算 deadline（不缓存配置）
         └─ Peer::txn(meta, deadline, TxnCommand)
            ├─ 核对 route.region_id == self.region_id                 不一致 → RegionMismatch
            ├─ ensure_point_in_region(command.key)   越界 → KeyOutOfRegion（admission 前拒绝，不占 permit）
            ├─ permits.acquire_owned（select! 与 sleep_until(deadline) 竞争）   超时 → NotAdmitted（未入队）
            ├─ client_write_ff                                  失败/超时 → NotAdmitted（未入队）
            └─ admission 成功 → permit+receiver 立即移入 tokio::spawn 的完成任务（中间不得有任何 await）
               └─ 请求任务等待转交结果：
                   超时 / 结果丢失          → OutcomeUnknown{Timeout|ReplyLost}（不可区分已提交与否）
                   Ok(Err(ClientWriteError)) → NotAdmitted（当前单 voter 普通 Txn 的追加前拒绝，可安全重试）
                   Ok(Ok(response))          → TxnOutcome（RaftOutcome::Txn 解包）
```

- admission 成功后到 spawn 之间不得插入任何 await（取消窗口内 receiver 已存在而 permit 仍归请求任务，任何 await 点的取消都会破坏有界性）。
- 完成任务持有 permit 直至回执终结并交付结果；openraft 异常不 resolve 则 permit 不释放（fail-stop）。
- deadline 只约束等待段（permit/admission/回执三段共享），不约束同步执行段。各等待段使用 `select! { biased; ... }`，结果分支在定时器分支之前；同次轮询结果已就绪时优先处理结果，deadline 不是同步执行的硬截止时间。

## 读路径（Range）

```text
service::range → NodeStorage::range → Router::range → Peer::range
└─ 核对 region_id → ensure_range_in_region(command.range().full())   越界 → KeyOutOfRegion
└─ 完成任务：ensure_linearizable（不受请求 deadline 约束）→ 屏障结果连同 permit 转交请求任务
└─ 请求任务：select! 与 sleep_until(deadline) 竞争等待转交 → load 快照（校验视图 / range）同步扫描 → 扫描完成后归还 permit
```

范围门禁消费已正规化的 Command：点查满足 start <= key < end；有限区间要求完整包含于本组范围，无上界区间不可能落在有限 Region 内。拒绝不裁剪、不跨组转发、被拒读不占 permit。等待转交超时或屏障失败 → `ReadUnavailable`；permit 由完成任务持有至屏障真实终结，随后覆盖同步扫描全程——请求超时/取消只停止等待，不提前归还容量（与写路径同一原则：openraft 不检查等待方存活，先发出的屏障请求仍在途）。请求方已消失时完成任务整体 drop，屏障已终结、permit 就地归还。请求任务经 raft 的 `ViewReader` 加载完整 `AppliedView`，按完整 `LogId`（leader 身份与 index）确认其应用进度不落后于读屏障水位——落后是系统一致性不变量破坏，直接 fail-fast，不返回陈旧数据；随后扫描其中的 `MvccView`。service 不直连 MVCC reader。revision 按组独立，不能跨组比较。

## apply 行为表（raft/state_machine.rs）

| EntryPayload | MVCC | applied/membership | 结果 |
|---|---|---|---|
| Blank | 不动 | applied 前进 | `RaftOutcome::None` |
| Membership(m) | 不动 | membership 更新；applied 前进 | `RaftOutcome::None` |
| Normal(RaftCommand::Txn) | `apply_txn`；term 由 raft 层补填 | applied 前进 | `RaftOutcome::Txn(outcome)` |

Normal 臂类型穷尽，无非法变体分支。raft 层在批次末无条件经 ArcSwap 发布包含 MVCC 视图、last-applied 与 membership 的完整 `AppliedView`，发布先于 apply 返回；MVCC 自身不负责发布。revision 只随 keyspace change 推进，与完整视图发布条件分离。

## 响应头组装

成功路径：`response_header(store_meta, None)` 组装原生 `ResponseHeader{cluster_id}`，`ExecutionMeta` 四字段为 store_id、region_id、本次 outcome 的 revision 与 raft_term（无 member_id；Go 兼容转换侧才把 store_id 映射为兼容头的 MemberId）；Range/CAS 外层与结果字段同次组装。失败路径：`response_header(store_meta, Some(error))` 的 `ResponseHeader.error` 携带类型化 `Error` 信封（保留 requested/actual、revision、cause、可得诊断），不携带 execution/result，gRPC 仍返回 OK；只有 transport/codec 失败才返回 `tonic::Status`。没有成功结果不构造成功响应。

## 失败与退出语义

启动装配的目录、DB、Raft 等运行操作失败直接返回错误，已创建资源随句柄释放；描述与登记的不变量破坏、`create_peer` 收到未描述 Region 均按[系统不变量](invariants.md) fail-fast，启动错误经 `ConfigLoadError`/`StartupError` 及其下层 `BootstrapError`/`RaftStartError` 保留实际可达来源，CLI 立即终止并输出 source 链。Region 启动失败/超时后请求取消其余启动 task 即返回，不等待收尾。serve 只负责 gRPC 服务生命周期：退出后节点句柄随之释放，库内 core 与状态机任务随后自行退出并释放 DB 文件锁；进程不等待、不检测停止原因，也无目录删除或恢复承诺。

## 关键配置

`Config` 仅在进程入口解析一次（生产 `bin/server.rs::main` 的 `Config::load`）并移入 `GlobalCtx`，共享后不可变；组件不缓存配置字段或子配置。`NodeConfig`：`cluster_id`、`member_id`（初始化 StoreMeta 时映射 store_id）、`command_timeout_ms`（默认 3000）、`admission_permits`（默认 128）；`deny_unknown_fields`。Router 经私有 `command_timeout()` 每次由共享配置即时换算 Duration；Peer 构造时按 `admission_permits` 自建本组 Semaphore，不保存容量字段；请求 deadline 是运行状态，不是配置副本。配置文件见 `server/config/config.toml`。
