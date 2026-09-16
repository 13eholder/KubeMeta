# ADR-026：StateMachine 轮——Raft 装配、批次发布与 Peer 演进

## 状态

已接受。落实 ADR-019（D/R 与 ReadIndex）、ADR-023（批次发布）、ADR-022 补记（网络并入本轮）；本轮随 StateMachine 轮实现。2026-09-16 [ADR-027](./ADR-027-error-mvcc-boundary-convergence.md) 取代本文两处：§6 手写 `context + Box<dyn Error>` 的 ServerError 载荷改为 anyhow 链并删除 Peer 变体；§1 AppliedView 的 `state: State<PrefixBackend>` 改为 opaque `MvccView`。

## 日期

2026-09-15

## 上下文

RaftLogStore 已真实落盘，但 `Raft::new` 未发生：MvccStateMachine 仍由 Peer actor 直接执行，发布点在 mvcc 模块内部且只覆盖 `{state, revision}` 二元组。真实共识接入需要把 MVCC 执行与发布解耦（ADR-023）、Range 走读屏障（ADR-019）、网络给最小诚实实现（ADR-022 补记）。

已核实 v0.9.25 源码：`Raft::new` 消耗 LS/SM 所有权并在内部 `get_initial_state`；`ensure_linearizable` 一步完成 leader 确认并**内部等待** apply 追上 read_log_id；`client_write` 等待 apply 后返回 `{log_id, data: R}`；`initialize` 单 voter 立即选举为 leader；单 voter 下网络零调用（vote 与复制流均排除 self）。

用户裁定（2026-09-15）：ResponseHeader 本轮真实化；测试策略为回归+迁移、不加新用例。

## 决定

### 1. AppliedView 四元组位于 raft 层

```text
AppliedView { state: State<PrefixBackend>, revision: i64,
              last_applied: Option<LogId>, membership: StoredMembership }
```

- 由 raft::StateMachine 在**每个 apply 批次末**一次 `ArcSwap` 发布（ADR-023 §1/§3）；发布先于 apply 返回。
- openraft 类型（LogId/StoredMembership）不进 mvcc 模块，mvcc 保持只依赖 command 的叶子地位。
- `PeerOutcome::None` 变体本轮加入，作为 Blank/Membership 控制日志的 apply 结果（ADR-019 §2）。
- `Normal(PeerCommand::Range)` 进入日志属于提案前分派被绕过的协议违规：apply 返回确定性 StorageError（fail-closed），不静默跳过。

### 2. MvccStateMachine 收敛为纯确定性执行器

- 删除内部 `ArcSwap`、`MvccReader`、`MvccSnapshot`；`new() -> Self`。
- 保留 `apply_txn` 执行语义（compare 单次求值、revision 仅 keyspace 变化推进）。
- 新增 `current() -> (&State, i64)` 供 raft 层批次末取不可变状态发布。
- 发布/快照可见性断言从 mvcc 单测迁至 raft 层（迁移不加量）。

### 3. Peer 演进：提案前分派与有界等待

- `PeerCommand::Txn` 先调用 `raft.client_write_ff` 完成 admission；admission 成功后等待 response receiver，结果中的 term 取 `log_id.leader_id.term`。
- `PeerCommand::Range` → `raft.ensure_linearizable()` → `ViewReader.load()` → 防御检查 `view.last_applied ≥ read_log_id` → FutureRev 判定 → 读快照；term 取同一 view 的 `last_applied`。Range 永不进日志。
- 延续串行 await（单节点无 raft 邮箱消费者，无活性冲突；流水化推迟到多节点轮）。读屏障等待以 `tokio::time::timeout(3s)` 包裹，超时映射 `Unavailable`。
- 写请求在 `client_write_ff` 返回前失败时可确定未进入 admission，映射 `Unavailable`；admission 后等待 apply 回执超时或 receiver 关闭时映射 `OutcomeUnknown`，Service 转为 gRPC `DeadlineExceeded`。`ClientWriteError` 明确拒绝仍映射 `Unavailable`；FutureRevision 语义不变。

### 4. 响应上下文只在 Peer 构造（astra §11.2 采纳）

```rust
struct ResponseContext { cluster_id, member_id, region_id, raft_term: u64 }
struct Served<T> { outcome: T, context: ResponseContext }
```

- Router/NodeStorage 的 txn/range 返回 `Served<TxnOutcome>`/`Served<RangeOutcome>`。
- Service 的 `response_header(context, revision)` 原样消费；ResponseHeader 身份四字段与 revision 同源，raft_term 不事后重读。
- `cluster_id/member_id` 的权威值位于 NodeStorage 持有的 GlobalCtx；Peer 只保存 `region_id`，避免每个 Region 复制一套节点身份。

### 5. 装配与网络

- `NodeStorage::new` 变 async：`StateMachine::new()` → `Raft::new(member_id, Config::default()（含 validate）, NetworkFactory, log_store, state_machine)` → `initialize({member_id})`。Raft 配置、创建与初始化错误保持原始 source，归入 `ServerError::Internal { context, source }`，不伪装为 IO。
- fresh-start：无条件 initialize（目录必为 pristine），不显式等 leader（单 voter 立即选举；瞬时非 leader 报 Unavailable 可接受）。
- 网络：`new_client` 返回零状态实例（契约本就不建连）；三个 RPC 返回 `RPCError::Network(NetworkError)`，不假成功、不 panic。
- `log_store` 字段从 NodeStorage 移除（所有权 move 进 Raft，无第二消费者）；非零请求身份仍拒绝（路由放开随协议轮）。
- Server 启动先以 `TcpSocket::bind` 预留地址，再装配 NodeStorage/Raft，最后 `listen`；端口冲突不创建 fresh 目录，装配未完成时也不暴露可连接监听器。

### 6. ServerError 按处置语义分类

ServerError 固定为五类，不再为每个操作点增加变体：

| 变体 | 语义 | gRPC 映射 |
|---|---|---|
| `InvalidArgument(String)` | 配置或参数需调用方修正 | `InvalidArgument` |
| `Peer(PeerError)` | Region 请求执行结果 | 按 PeerError 穷举映射 |
| `Io { context, source }` | 本机 socket、目录或存储 IO | `Internal` |
| `Network { context, source }` | gRPC/节点通信传输失败 | `Unavailable` |
| `Internal { context, source }` | Raft 初始化或内部不变量失败 | `Internal` |

`context` 描述失败操作，`source` 保留原始错误链。新增同类操作只增加 context，不增加
ServerError 变体。尤其不得为减少变体而把 Raft 错误包装成 `io::Error::other`。

## 考虑的替代方案

- **AppliedView 留在 mvcc（扩展 AppliedState）**：不采用，openraft 类型污染 mvcc 依赖方向。
- **双发布点（mvcc 发业务、raft 发元数据）**：不采用，ADR-023 §3 明确禁止跨版本拼接。
- **Peer 流水化派发**：不采用，单节点无活性需求，推迟多节点轮。
- **initialize 后显式等 leader**：不采用，单 voter 立即选举，等待无消费者。
- **ResponseHeader 推迟真实化**：不采用（用户裁定），身份与共识状态不一致的窗口应尽早关闭。

## 后果

- `MvccReader`/`MvccSnapshot` 公开（crate）符号消失，Peer 读路径改用 raft 层 `ViewReader`。
- peer.rs 的同步 roundtrip/CAS 单测移除（同语义由 router/service/集成测试经真实 Raft 覆盖，属迁移重组）；RegionMismatch 断言保留。
- tests/server.rs 的 `region_id==0` 断言随真实化更新为配置身份。
- tokio workspace 依赖补 `time` feature（timeout）。
- tonic 0.14 的 `DeadlineExceeded` 明确定义为“状态变更操作可能已经成功但响应超过期限”，因此用于 OutcomeUnknown；不以 `Unavailable` 掩盖结果确定性。
- Snapshot 相关方法保持 unimplemented（Snapshot 轮）；重启语义不变：fresh-start。

## 关联
- gRPC 状态码语义：https://grpc.io/docs/guides/status-codes/（`DEADLINE_EXCEEDED` 对状态变更操作允许“已成功但响应超时”）。

- [ADR-019](./ADR-019-openraft-identity-command-reuse.md)、[ADR-023](./ADR-023-state-machine-batch-publication.md)、[ADR-022](./ADR-022-file-snapshot-implementation-order.md)（补记）、[ADR-025](./ADR-025-fresh-start-config-assembly.md)
- openraft v0.9.25 本地源码：`raft/mod.rs`（new/client_write/ensure_linearizable/initialize）、`core/raft_core.rs`（vote/replication 排除 self）、`error.rs`（RPCError/NetworkError）、`membership/stored_membership.rs`
