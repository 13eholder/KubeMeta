# 请求生命周期：从 gRPC 到 MVCC

**来源**：提升自 Stage 005 冻结契约 `design/raft-interface-contract.md` 与 ADR-030
**最后核实**：2026-09-22（当前路由、读视图与恢复边界）

## 启动装配顺序

```text
bind 端口 → 创建数据目录 → SharedStorage::open
→ Region 计数器取首号 region_id（=1）
→ storage.log_store(region_id) → build_raft → GlobalCtx
→ Peer::new(region_id, ctx, raft, view_reader, Arc::new(Semaphore::new(admission_permits)))
→ Router::new(RouterConfig) → router.register(region_id, peer)
→ 已推进的 Region 计数器移入 NodeStorage（私有 AtomicU64，首号取出后值为 2）→ listen
```

Peer 由节点装配层（NodeStorage）构造，Router 只负责注册表登记与派发，不构造 Peer；当前没有关闭/移除调用方。`region_id` 不是配置项，由装配期计数器分配。启动前数据目录须不存在或为空、身份合法，由操作者保证；当前无恢复语义，非空目录启动不支持且不承诺友好失败形态，日志落盘不能替代 MVCC 恢复。

## 请求头与路由前提

自研原生客户端显式提供非零 Region；service 的 `command_meta` 只转换根请求头，不校验身份字段。业务形状合法时，Region 缺失/0/未注册或 closed 都经精确匹配失败返回 `Unavailable`；不存在 `0` 号默认 Region。cluster/member 与嵌套操作头未读即忽略。业务字段校验仍在 service 的转换器执行，非法形状返回 `InvalidArgument`。

## 写路径（Txn）

```text
gRPC task
└─ service::txn                    proto 校验/转换；identity 构造时缓存
   └─ NodeStorage::txn
      └─ Router::txn               resolve（读锁内精确查找 region_id + closed 过滤）→ clone Peer，锁外调用
         └─ Peer::txn(route, deadline, TxnCommand)
            ├─ permits.acquire_owned（timeout_at(deadline)）   超时 → Unavailable（未入队）
            ├─ client_write_ff                                  失败/超时 → Unavailable（未入队）
            └─ admission 成功 → permit+receiver 立即移入 tokio::spawn 的完成任务（中间不得有任何 await）
               └─ 请求任务等待转交结果：
                   超时 / 结果丢失          → OutcomeUnknown（不可区分已提交与否）
                   Ok(Err(ClientWriteError)) → Unavailable（原生确定拒绝，可安全重试）
                   Ok(Ok(response))          → TxnOutcome（RaftOutcome::Txn 解包）
```

不变量：

- admission 成功后到 spawn 之间不得插入任何 await（取消窗口内 receiver 已存在而 permit 仍归请求任务，任何 await 点的取消都会破坏有界性）。
- 完成任务持有 permit 直至回执终结；openraft 异常不 resolve 则 permit 不释放（fail-stop）。
- deadline 只约束等待段（permit/admission/回执三段共享），不约束同步执行段。

## 读路径（Range）

```text
service::range → NodeStorage::range → Router::range → Peer::range
└─ 完成任务：ensure_linearizable 持 permit 至屏障终结（首次 poll 屏障之前 spawn，不受请求 deadline）
└─ 转交 permit+屏障结果给请求任务 → 请求任务同步扫描（load 快照 / 校验视图 / range）
```

扫描期取消随请求释放 permit；转交时请求方已消失则完成任务 drop 即释放；屏障失败/等待超时 → `Unavailable`。请求任务经 raft 的 `ViewReader` 加载完整 `AppliedView`，确认其应用进度不落后于读屏障后扫描其中的 `MvccView`；service 不直连 MVCC reader。

## apply 行为表（raft/state_machine.rs）

| EntryPayload | MVCC | applied/membership | 结果 |
|---|---|---|---|
| Blank | 不动 | applied 前进 | `RaftOutcome::None` |
| Membership(m) | 不动 | membership 更新；applied 前进 | `RaftOutcome::None` |
| Normal(RaftCommand::Txn) | `apply_txn`；term 由 raft 层补填 | applied 前进 | `RaftOutcome::Txn(outcome)` |

Normal 臂类型穷尽，无非法变体分支。raft 层在批次末无条件经 ArcSwap 发布包含 MVCC 视图、last-applied 与 membership 的完整 `AppliedView`，发布先于 apply 返回；MVCC 自身不负责发布。revision 只随 keyspace change 推进，与完整视图发布条件分离。

## 响应头组装

`service::response_header(identity, revision, raft_term)`：identity 来自构造时缓存的 `StoreIdentity`（静态），revision 与 raft_term 从 outcome 逐请求取。

## 关键配置

`NodeConfig`：`cluster_id`、`member_id`、`command_timeout_ms`（默认 3000）、`admission_permits`（默认 128）；`deny_unknown_fields`。配置文件见 `server/config/config.toml`。
