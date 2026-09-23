# 请求生命周期：从 gRPC 到 MVCC

**来源**：提升自 Stage 005 冻结契约 `design/raft-interface-contract.md` 与 ADR-030
**最后核实**：2026-09-23（确认运行失败与装配不变量边界：描述/登记/未描述 Peer 创建均 fail-fast，启动错误为 `BindError`/`ConfigLoadError` 薄包装；线性读屏障按完整 `LogId` 比较水位）

## 启动装配顺序

构造与资源添加分离：`StoreMeta` 先空构造再逐项 `add_region`，`NodeStorage` 空构造后经 `create_peer`/`add_peer` 分步装配；固定单组策略属于显式启动编排，不属于构造函数。

```text
main：Config::load（生产唯一解析点）→ Server::bind(config)
→ StoreMeta::new(cluster_id, member_id) → add_region(1, [/registry/, /registry0))   生产固定 Region 1
→ 移入 Arc<GlobalCtx>（config + store_meta，共享后不可变）
→ 预留监听端口（bind socket，端口冲突不消耗 fresh 目录）
→ node::bootstrap(ctx)：创建数据/快照目录 → SharedStorage::open → NodeStorage::new(ctx, storage)（空 Router）
   按描述逐项：create_peer 内部 storage.log_store(region_id) → build_raft
     （StateMachine::new 二元组 → Raft::new → initialize 单 voter → wait leader → ensure_linearizable）
   → 创建成功（就绪但未登记）→ add_peer 经 Router::register 登记
→ 全部描述登记完成，bootstrap 才返回 → listen → serve
```

目录、DB 和 Raft 等运行操作失败直接返回错误，已创建资源随句柄释放，不做回收等待与关闭收束。`StoreMeta::add_region` 的重复/非法/重叠描述、`Router::register` 的重复登记与 `NodeStorage::create_peer` 收到未描述 Region 均按[系统不变量](invariants.md) fail-fast；启动路径真实失败经 `bootstrap`/`Server::bind` 汇入 `BindError`（I/O、直接 DB 打开、OpenRaft 原生返回类型），CLI 立即终止并输出可得来源链。

`region_id` 不是配置项：生产 Region ID 由 Server 启动编排固定为 1，测试在共享前自己逐项 `add_region`；一个描述恰好对应一个 LogStore、StateMachine、Raft 与 Peer，共享 DB 与 GlobalCtx，不共享 MVCC writer、revision 或 permit。启动前数据目录须不存在或为空、身份合法，由操作者保证；当前无恢复语义，非空目录启动不支持且不承诺友好失败形态，日志落盘不能替代 MVCC 恢复。

## 请求头与路由前提

自研原生客户端显式提供非零 Region；service 的 `command_meta` 只转换根请求头，不校验身份字段。业务形状合法时，Region 缺失/0/未注册都经精确匹配失败返回 `Unavailable`；不存在 `0` 号默认 Region。cluster/member 与嵌套操作头未读即忽略。业务字段校验仍在 service 的转换器执行，非法形状返回 `InvalidArgument`。已解析 Peer 先核对 route.region_id 与自身一致（不一致 → `RegionMismatch`/`Internal`），再在 admission 前执行范围门禁（见写/读路径）；本轮 /registry/ 范围包含健康检查 key /registry/health，不包含 compact_rev_key。

## 写路径（Txn）

```text
gRPC task
└─ service::txn                    proto 校验/转换；identity 逐请求取共享 StoreMeta
   └─ NodeStorage::txn
      └─ Router::txn               resolve（读锁内精确查找 region_id）→ clone Peer，
                                  锁外由私有 command_timeout() 即时换算 deadline（不缓存配置）
         └─ Peer::txn(route, deadline, TxnCommand)
            ├─ 核对 route.region_id == self.region_id                 不一致 → RegionMismatch
            ├─ ensure_point_in_region(command.key)   越界 → KeyOutOfRegion（admission 前拒绝，不占 permit）
            ├─ permits.acquire_owned（timeout_at(deadline)）   超时 → Unavailable（未入队）
            ├─ client_write_ff                                  失败/超时 → Unavailable（未入队）
            └─ admission 成功 → permit+receiver 立即移入 tokio::spawn 的完成任务（中间不得有任何 await）
               └─ 请求任务等待转交结果：
                   超时 / 结果丢失          → OutcomeUnknown（不可区分已提交与否）
                   Ok(Err(ClientWriteError)) → Unavailable（当前单 voter 普通 Txn 的追加前拒绝，可安全重试）
                   Ok(Ok(response))          → TxnOutcome（RaftOutcome::Txn 解包）
```

- admission 成功后到 spawn 之间不得插入任何 await（取消窗口内 receiver 已存在而 permit 仍归请求任务，任何 await 点的取消都会破坏有界性）。
- 完成任务持有 permit 直至回执终结并交付结果；openraft 异常不 resolve 则 permit 不释放（fail-stop）。
- deadline 只约束等待段（permit/admission/回执三段共享），不约束同步执行段。

## 读路径（Range）

```text
service::range → NodeStorage::range → Router::range → Peer::range
└─ 核对 region_id → ensure_range_in_region(command.range().full())   越界 → KeyOutOfRegion
└─ 完成任务：ensure_linearizable（不受请求 deadline 约束）→ 屏障结果连同 permit 转交请求任务
└─ 请求任务：timeout_at(deadline) 等待转交 → load 快照（校验视图 / range）同步扫描 → 扫描完成后归还 permit
```

范围门禁消费已正规化的 Command：点查满足 start <= key < end；有限区间要求完整包含于本组范围，无上界区间不可能落在有限 Region 内。拒绝不裁剪、不跨组转发、被拒读不占 permit。等待转交超时或屏障失败 → `Unavailable`；permit 由完成任务持有至屏障真实终结，随后覆盖同步扫描全程——请求超时/取消只停止等待，不提前归还容量（与写路径同一原则：openraft 不检查等待方存活，先发出的屏障请求仍在途）。请求方已消失时完成任务整体 drop，屏障已终结、permit 就地归还。请求任务经 raft 的 `ViewReader` 加载完整 `AppliedView`，按完整 `LogId`（leader 身份与 index）确认其应用进度不落后于读屏障水位——落后是系统一致性不变量破坏，直接 fail-fast，不返回陈旧数据；随后扫描其中的 `MvccView`。service 不直连 MVCC reader。revision 按组独立，不能跨组比较。

## apply 行为表（raft/state_machine.rs）

| EntryPayload | MVCC | applied/membership | 结果 |
|---|---|---|---|
| Blank | 不动 | applied 前进 | `RaftOutcome::None` |
| Membership(m) | 不动 | membership 更新；applied 前进 | `RaftOutcome::None` |
| Normal(RaftCommand::Txn) | `apply_txn`；term 由 raft 层补填 | applied 前进 | `RaftOutcome::Txn(outcome)` |

Normal 臂类型穷尽，无非法变体分支。raft 层在批次末无条件经 ArcSwap 发布包含 MVCC 视图、last-applied 与 membership 的完整 `AppliedView`，发布先于 apply 返回；MVCC 自身不负责发布。revision 只随 keyspace change 推进，与完整视图发布条件分离。

## 响应头组装

`service::response_header(store_meta, region_id, revision, raft_term)`：节点身份逐请求取共享 `StoreMeta`（wire member_id 即 store_id，TOML `member_id` 初始化时映射），region_id 是成功精确派发且被 Peer 核对的请求 Region，revision 与 raft_term 从本次 outcome 取；Range、Txn 外层及嵌套结果头保持一致，没有成功结果不构造成功响应头。

## 失败与退出语义

启动装配的目录、DB、Raft 等运行操作失败直接返回错误，已创建资源随句柄释放；描述与登记的不变量破坏、`create_peer` 收到未描述 Region 均按[系统不变量](invariants.md) fail-fast，启动错误经 `ConfigLoadError`/`BindError` 保留实际可达来源，CLI 立即终止并输出 source 链。不做收束等待，也不汇总关闭错误。serve 只负责 gRPC 服务生命周期：退出后节点句柄随之释放，库内 core 与状态机任务随后自行退出并释放 DB 文件锁；进程不等待、不检测停止原因，也无目录删除或恢复承诺。

## 关键配置

`Config` 仅在进程入口解析一次（生产 `bin/server.rs::main` 的 `Config::load`）并移入 `GlobalCtx`，共享后不可变；组件不缓存配置字段或子配置。`NodeConfig`：`cluster_id`、`member_id`（初始化 StoreMeta 时映射 store_id）、`command_timeout_ms`（默认 3000）、`admission_permits`（默认 128）；`deny_unknown_fields`。Router 经私有 `command_timeout()` 每次由共享配置即时换算 Duration；Peer 构造时按 `admission_permits` 自建本组 Semaphore，不保存容量字段；请求 deadline 是运行状态，不是配置副本。配置文件见 `server/config/config.toml`。
