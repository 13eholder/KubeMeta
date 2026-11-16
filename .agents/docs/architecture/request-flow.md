# 请求生命周期：从 gRPC 到 MVCC

**最后核实**：2026-12-10

## 启动装配顺序

配置只解析一次；`Server` 唯一拥有双 socket 预绑定与原生 `TcpIncoming` 服务托管，`OpenedNode -> RunningNode -> shutdown` Typestate 拥有存储打开、控制面协同首建、Peer 装配、后台心跳循环与停机收尾。

```mermaid
flowchart TD
    Config["解析共享配置"] --> Bind["Server::bind: client_socket & peer_socket 预绑定"]
    Bind --> Open["OpenedNode::open: 打开 SharedStorage + SnapshotManager(清理 incoming)"]
    Open --> MetaCheck{"本地 META_STORE_KEY 存在?"}
    MetaCheck -->|否| AllocStore["GetMembers -> AllocId(1) -> 同步写 META_STORE_KEY"]
    MetaCheck -->|是| CheckCID["GetMembers 校验 cluster_id 一致"]
    AllocStore --> PutStore["PutStore(store_id, client_addr, peer_addr)"]
    CheckCID --> PutStore
    PutStore --> RegionCheck{"本地 META_REGION_KEY 存在?"}
    RegionCheck -->|是| VerifySched["IsBootstrapped 校验集群已首建"]
    RegionCheck -->|否| WaitBoot["循环调用 Bootstrap(store_id) 直到 BOOTSTRAP_READY"]
    WaitBoot --> PersistRegion["同步写 META_REGION_KEY"]
    VerifySched --> Assemble["构造 Peer + RaftGroup (LogStore + StateMachine 恢复快照)"]
    PersistRegion --> Assemble
    Assemble --> PeerListen["先 listen peer_socket 并托管 RaftService"]
    PeerListen --> StartPeers["OpenedNode::start: stage 全部 Peer -> peers[0] initialize(all_peers) / 其余 wait_ready -> register"]
    StartPeers --> Bg["派生单后台 run_background (metrics watch + 心跳 + 健康检查)"]
    Bg --> ClientListen["RunningNode 就绪 -> listen client_socket 并托管 KvStore"]
```

`Router` 是唯一 Peer 注册表：`stage` 后的 Peer 可经 `NodeStorage` 复制入口处理 `vote`/`append_entries`/`install_snapshot`，业务 `txn`/`range` 要求 `ready` 且请求 epoch 与不可变描述严格相等；未知入站 Region 不会创建新组。共享资源和 `NodeStorage` 先于 peer listen 准备，peer listener 先于组启动。

控制面 unary 和启动查询由 `scheduler::Client` 持有超时预算（`REQUEST_DEADLINE`），`bootstrap_region` 使用 `node.bootstrap_timeout_ms` 总期限轮询等待所有 `bootstrap_peers` 个节点就绪。双 socket 按本次配置 bind，实际地址用于本次 Store 注册。

`OpenedNode::open` 的开库、本地元数据读写与快照目录扫描/清理均在受控阻塞段（`spawn_blocking`，对内部 panic 执行 `resume_unwind`）中执行；`load_meta` 在读取本地持久状态后核对身份完整性，对持久身份局部缺失（已有 Region 描述或 Raft 数据却缺失 Store 身份，或已有 Raft 数据却缺失对应 Region 描述）直接按不变量破坏 fail-fast。

已有身份和 Region 描述直接复用，`cluster_id` 与当前 Scheduler 核对；缺 Region 时由 Scheduler 协调首建返回权威 `Region`（范围 `[/registry/, /registry0)`、epoch `(1,1)`、`peers` 按 `store_id` 升序排列）。元数据已落盘时 Raft 可能尚未初始化：`!is_initialized()` 且本地为 `peers[0]`（`Peer::is_bootstrap_leader()`）时执行一次 `raft.initialize(all_peers)`；其余副本或已初始化副本通过 `start_wait_ready` 等待选主与 `membership_applied`。

所有失败和正常停止走同一顺序：`RunningNode::begin_stop()` 置 `stopping` 并关闭所有 Peer 准入 → `stop` watch 通知 `client_task` 与后台循环退出 → 等待 `client_task` 结束 → `RunningNode::shutdown()` join 后台循环（`WatcherGuard` 自动 abort metrics watch 任务）并执行 `NodeStorage::stop()` 停止全部 `RaftGroup` 与清空 `Router` → 关闭并等待 `peer_task` 退出。`Open` / `PeerListen` / `Start` 阶段失败时通过 `OpenedNode::abort()` 清理已创建组并等待 `peer_task` 退出。错误及日志职责见[错误处理约定](../conventions/error-handling.md)，连接完成语义见[tonic连接生命周期](../domain/tonic-server-lifecycle.md)。

## 心跳与监督

Peer 从真实 Raft metrics、完整 `AppliedView` 和静态 Region 描述产生 `command::RegionHeartbeat`；`run_background` 为所有 Peer 的 `raft.metrics()` watch 派生轻量转发任务（`mpsc::channel(1)`）并在退出时由 `WatcherGuard` 统一回收。

- **事件驱动 `RegionHeartbeat` 与流监听重连**：`RegionHeartbeatSession` 持续监听双向流事件；当某 Region 选出本节点为 Leader 或 `leader_term` 发生变化时立即唤醒循环上报完整路由快照，稳态每 60s 周期续报一次。遇到单次断流或传输失败时按退避在线重连并补报；连续失败 5 次或收到不可恢复拒绝时触发 `NodeRuntimeError::Heartbeat`。
- **周期性 `StoreHeartbeat` 与控制面重登联动**：每 10s 发送 `StoreHeartbeat`；若 Scheduler 重启返回 `StoreNotFound`，自动调用 `PutStore` 重登当前运行地址，成功后立即补报 `StoreHeartbeat`，并唤醒同轮立即重建会话/补发全部本地 Leader 的 `RegionHeartbeat` 以恢复软状态路由（连续失败 5 次触发 `NodeRuntimeError::Heartbeat`）。
- **`TsoStream` 单次断流自愈**：缓存的 `TsoStream` 双向流遇到传输断开时，在当前调用的原 `deadline` 期限内自动重连一次；重连或再次收发仍失败时返回 `SchedulerError`。
- **组健康检查**：每 1s 检查各 Peer 的 `core_stop_reason()`，非停止期间出现异常退出立即返回 `NodeRuntimeError::GroupFatal` 触发 `Server` 停机。

## Raft 数据面网络（`AddressBook` + `Network`）

`AddressBook` 共享缓存 `store_id -> (peer_address, tonic::transport::Channel)`（利用 tonic `Channel` 原生连接复用与并发 `Clone`）。每次 `vote`/`append_entries`/`install_snapshot` 调用复用原 `RPCOption::hard_ttl()` 作为绝对期限：

- 缓存未命中时向 Scheduler 发起 `GetStore(store_id)` 并建连缓存。
- 调用返回 `Unavailable`、`DeadlineExceeded` 或本地 `timeout_at` 超时时，按失败时使用的 `peer_address` 条件失效缓存（不误删已刷新为新地址的连接），映射为 `RPCError::Unreachable` / `RPCError::Timeout` / `RPCError::Network` 交由 OpenRaft 重试。

## Scheduler 独立启动与请求流

Scheduler 先 bind、打开元数据，再 listen；`Server::bind` 保留 client/peer 双 socket，`OpenedNode::open` / `start` 完成发现、首建与复制就绪，最后开放 `KvStore`。

```text
scheduler main：Config::load → start(config)
→ reserve(listen_address)：按地址族 TcpSocket::new_v4/new_v6 + SO_REUSEADDR + bind，读取实际地址
→ Metadata::open(&config, Arc<FatalState>)（返回 Metadata、Allocator 持久状态与 TSO 记录三元组）
→ Allocator::new(metadata, persisted) → TsoAllocator::new(metadata, tso_record) → Scheduler::new
→ serve：socket.listen(1024) → 注册 kubemeta.scheduler.SchedulerServer
```

静态协同首建协议：Server 通过 `PutStore` 登记后循环调用 `Bootstrap(store_id)`。`Metadata::bootstrap` 在 `bootstrap_gate` 串行锁内检查已登记 `Up` Store 数量：未达 `config.bootstrap_peers`（默认 `3`）时返回 `BOOTSTRAP_PENDING`（不写盘）；凑齐后按 `store_id` 升序取前 `bootstrap_peers` 个 Store，向 `Allocator` 一次性申请 `1 + N` 个 ID 生成唯一 `Region`，经 `tokio::spawn` 防取消落盘 `PersistedBootstrapV2` 后发布并返回 `BOOTSTRAP_READY(region)`；成员重复调用幂等返回同一 `Region`，非成员调用返回 `AlreadyBootstrapped`。

Scheduler 重开从 RocksDB 恢复硬身份、协同首建拓扑、allocator 和 TSO；运行期 Store 地址与软状态路由通过 `StoreHeartbeat` 遇 `StoreNotFound` 自动 `PutStore` 重登、立即补报 `StoreHeartbeat` 并联动唤醒本地 Leader 立即补发 `RegionHeartbeat` 在线自愈。发现 RPC 返回面见[API 子集](api-subset.md)。

## Go Client 发现与请求路径

客户端以 `Endpoints` 作为 Scheduler 引导地址，有界发现并绑定集群身份。普通请求先正规化业务参数，再发现完整覆盖目标范围的 Region，最后绑定真实身份发往 Store。

- 阶段一（不依赖身份）：参数与形状正规化，产出路由 key 与完整有限范围；
- 路由：按 key 查本地路由缓存，缺失或过期时经 Scheduler 查询刷新；leader 缺失在预算内等待，完整范围必须由同一 Region 覆盖；
- 阶段二：把真实 `RequestHeader { cluster_id }` 与 `RegionContext { region_id, epoch }` 绑定到原生请求，经 Store 的 `client_address` 发起数据 RPC。

失败 RPC 收到 `NotLeader` 时，已知 Store hint 直接用于下一次路由；无 hint 时重新发现。`StoreNotFound` 按原预算等待。已发送的写出现 transport 失败或收到 `OutcomeUnknown` 时当前调用立即返回、绝不重放；若 `OutcomeUnknown` 携带 leader hint（如 `FORWARD_TO_LEADER`）则更新本地路由缓存，否则失效旧路由/地址缓存，供后续独立调用加速收敛。`context.Canceled` 只结束本次调用，不失效共享连接。

## 请求头与路由前提

`service` 从真实 `StoreMeta` 取身份并依次验证 `header`/`cluster_id` → `context`/`epoch` → wire 完整性/表示性；随后 `Router` 匹配 `Region`/`ready`/epoch，`Peer` 核对完整范围，再进入 `Semaphore` 准入。越界不裁剪、不跨组转发。

## 写路径（Txn）

```text
gRPC task
└─ service::compare_and_mutate        取得真实上下文，service/kv 内部完成业务 wire 编解码与错误信封拼装
   └─ NodeStorage::txn
      └─ Router::txn               resolve（读锁内精确查找 region_id + epoch 严格相等）→ clone Peer，
                                  锁外由 command_timeout() 即时换算 deadline
         └─ Peer::txn(meta, deadline, TxnCommand)
            ├─ 核对 route.region_id == self.region_id                 不一致 → RegionMismatch（wire 统一为 RouteMismatch）
            ├─ ensure_point_in_region(command.key)   越界 → KeyOutOfRegion（admission 前拒绝，不占 permit，wire 为 RouteMismatch）
            ├─ permits.acquire_owned（timeout_at(deadline)）          超时 → NotAdmitted
            └─ 循环尝试（首次 + 至多 3 次 RevisionReject 重试，共用原 permit 与 deadline）：
                ├─ 检查 peer.closed                                   已关闭 → NotAdmitted
                ├─ TsoStream::allocate_revision(1, watermark, deadline) 失败/超时 → NotAdmitted
                ├─ 本地 metrics 非 leader 预检                        非 leader → NotLeader（确定未生效）
                ├─ raft_group.client_write_ff(RaftCommand::Txn)       失败 → NotAdmitted
                └─ timeout_at(deadline, receiver) 等待回执：
                    超时 / RecvError       → OutcomeUnknown{Timeout|ReplyLost}
                    ForwardToLeader        → OutcomeUnknown{ForwardToLeader}（保留 leader hint）
                    其他 ClientWriteError  → NotAdmitted
                    Ok(Txn(outcome))       → TxnOutcome
                    Ok(RevisionReject)     → 若剩余重试次数 > 0 且未过期则继续下轮，否则 NotAdmitted
```

## 读路径（Range）

```text
service::range（service/kv 完成业务 wire 编解码与响应拼装）→ NodeStorage::range → Router::range → Peer::range
└─ 核对 region_id → ensure_range_in_region(command.range().full())   越界 → KeyOutOfRegion（wire 为 RouteMismatch）
└─ permits.acquire_owned（timeout_at(deadline)）                      超时 → ReadUnavailable
└─ TsoStream::peek_revision(view.watermark(), deadline)               返回新鲜 C；失败 → ReadUnavailable
└─ 目标判定：latest(0) → C；正数 R：R ≤ C → R，R > C → FutureRevision；负数 → 原生空读
└─ 加载 AppliedView：F ≥ 目标 → 直接扫描；F < 目标 → 先做本地 metrics 非 leader 预检（非 leader → NotLeader），
   通过后提交 client_write_ff(Advance { revision: target }) 并等待回执（ForwardToLeader → NotLeader；超时/错误 → ReadUnavailable），
   重载 AppliedView 并核验完整 LogId 与 F ≥ target → 扫描（响应头 revision = C）
```

扫描只使用同一完整 `AppliedView` 的 MVCC 与水位 F，历史/分页固定目标不随后续响应头漂移。

## apply 行为表（`raft/state_machine.rs`）

| EntryPayload | MVCC | applied/membership/watermark | 结果 |
|---|---|---|---|
| `Blank` | 不动 | applied 前进 | `RaftOutcome::None` |
| `Membership(m)` | 不动 | membership 更新；applied 前进 | `RaftOutcome::None` |
| `Normal(RaftCommand::Txn{revision})` | `r > F`：`apply_txn` 消费显式 `r`（空操作不建版本）；term 由 raft 层补填 | applied 前进；`F = r` | `RaftOutcome::Txn(outcome)` |
| `Normal(RaftCommand::Txn{revision})` | `r <= F`：不求值 compare、不改 MVCC | applied 前进；F 不变 | `RaftOutcome::RevisionReject{watermark}` |
| `Normal(RaftCommand::Advance{revision})` | 不动 | applied 前进；`F = max(F, T)` | `RaftOutcome::Advance{watermark}` |

`raft` 层在批次末无条件经 `ArcSwap` 发布包含 MVCC 视图、`last_applied`、`membership` 与 `watermark` 的完整 `AppliedView`，发布先于 apply 返回；MVCC 自身不负责发布、不发号。

## 逻辑快照与运行中追赶

状态机在串行应用边界捕获同一点的 `MvccView`、F、完整应用点与成员。`SnapshotBuilder` 在阻塞任务中归并各资源游标并逐条编码全部历史版本（含墓碑）；临时文件完成 `sync` 后，在同一个 `current` 发布操作中判断新旧、`rename` 并同步目录。只有 `last_log_id` 更新才替换 `current`。

日志策略由 OpenRaft 触发构建与既有 `RaftLogStore` purge。落后节点不能从已 purge 日志补齐时，OpenRaft 默认 `SnapshotTransport` 通过 `AddressBook` 分块发送 `InstallSnapshot`；收到完整数据后，在受控阻塞段完成解码、元数据/Region 核对、watermark 覆盖检查和候选 MVCC 重建；候选成功后才持久提交文件，发布后直接接管候选并一次发布完整业务视图。

## 响应头组装

成功路径经 `response_header` + `result_meta` 同次组装：`execution` 字段携带 `ResultMeta`（`store_id`、`region_id`、`revision`、`raft_term`；Go 兼容侧把 `store_id` 映射为 `MemberId`）。失败路径 `ResponseHeader.error` 携带类型化信封，不含 execution/result，gRPC 仍返回 OK；只有 transport/codec 失败才返回 `tonic::Status`。

## 失败与退出语义

启动与运行失败保留实际来源并进入 `RunError`，不变量破坏按系统边界 fail-fast。任一阶段失败后，`Server::run` 驱动统一清理：停止业务接纳 → join 后台循环 → `NodeStorage::stop` 关闭全部 Raft 组 → 等待双 tonic 服务退出；已提交的元数据、目录和初始化不回滚。
