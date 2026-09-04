# Fake Raft Facade、Watch、Lease 与物理压缩设计

**日期**：2026-09-04
**状态**：应然设计
**所属 Stage**：[003-fake-raft-facade](./STAGE.md)
**上游基准**：Kubernetes v1.35.5、etcd v3.6.5

## 1. 目标与边界

本 Stage 用进程内 `FakeRaftFacade` 替代尚未接入的真实 Raft，把已经完成的 Command、Service 与 MVCC 状态机串成可工作的端到端路径；同时完成 Kubernetes 实际依赖的 Watch、Lease 到期和物理压缩语义。

Fake facade 不是 Raft 模拟器：它不伪造 leader、term、quorum 或日志复制，只实现 Service 需要依赖的 proposal/apply/read 边界。真实 Raft 接入时替换 facade 实现，不改 Service 的业务流程与错误映射。

## 2. 组件关系

```text
KV/Lease/Watch Service
        │
        ├── 写/Compact/LeaseGrant ──> RaftFacade::propose(RaftCommand)
        │                                  │
        │                                  ▼
        │                           FakeRaftFacade
        │                                  │ 单 writer
        │                                  ▼
        │                         MvccStateMachine::apply
        │                            │          │
        │                     ArcSwap 发布      AppliedEvent broadcast
        │                            │          │
        ├── Range ───────────> MvccReader       └──> Watch stream tasks
        │                            │
        │                            ▼
        │                       MvccSnapshot
        │
        └── Lease 到期驱动 ──> 内部 LeaseRevoke proposal
```

所有写状态由状态机串行修改；Service 不持有 `&mut State`。Watch 注册表和 lease 到期计时器是节点本地运行组件，不属于复制状态；LeaseGrant、lease-key 关联、revoke 与 Compact 命令属于确定性 apply 状态。

## 3. Facade 契约

### 3.1 RaftCommand

新增仅包含复制写操作的顶层命令，不允许 Range 进入 proposal：

```rust
pub(crate) enum RaftCommand {
    Txn(TxnCommand),
    Compact(CompactCommand),
    LeaseGrant(LeaseGrantCommand),
    LeaseRevoke { lease_id: i64 },
}
```

`LeaseRevoke` 是 lease 到期驱动产生的内部命令，不对应本 Stage 的公开 RPC。ID 为 0 的 LeaseGrant 在 proposal 前由 facade 分配确定 ID，再以具体 ID 进入状态机。

### 3.2 RaftFacade

```rust
#[tonic::async_trait]
pub(crate) trait RaftFacade: Send + Sync {
    async fn propose(&self, command: RaftCommand) -> Result<ApplyResult, FacadeError>;
    fn reader(&self) -> MvccReader;
    fn subscribe(&self) -> broadcast::Receiver<AppliedEvent>;
}
```

`FakeRaftFacade` 使用一个 `Mutex<MvccStateMachine>` 保证唯一 writer。`propose` 在同一进程内同步 apply；发布 ArcSwap 快照并发送事件后才返回。Mutex guard 内不执行 `.await`，避免持锁让出执行权。

`KvStore`/`LeaseStore`/`WatchStore` 依赖 `Arc<R: RaftFacade>`，不依赖 `FakeRaftFacade` 具体类型。

### 3.3 apply 结果归属

本 Stage 出现了第一个真实消费者——facade proposal 响应，因此将跨层 apply 结果放入 `command/result.rs`：

```rust
pub(crate) enum ApplyResult {
    Txn(TxnResult),
    Compact { revision: i64 },
    LeaseGrant { id: i64, ttl: i64 },
    LeaseRevoke { lease_id: i64 },
}
```

`TxnResult` 与被结果引用的共享 `KeyValue` 同时迁到 `command/result.rs`，保持 `command` 只依赖 `bytes`，`mvcc → command` 单向依赖；禁止 `command → mvcc`。`RangeResult` 留在 mvcc，因为它是快照查询本地结果，不经过 proposal。

为了让 Watch 得到删除墓碑和 `prev_kv`，apply 另外生成：

```rust
pub(crate) struct AppliedEvent {
    pub(crate) kv: KeyValue,             // Delete 时 value=None
    pub(crate) prev_kv: Option<KeyValue>,
}
```

`TxnResult` 只表达 RPC 结果；`AppliedEvent` 只表达 keyspace change。compare 失败和空删除不产生事件。

## 4. etcd 一致错误契约

执行层使用协议无关领域错误，Service 统一映射 tonic 状态：

| 领域错误 | 触发条件 | gRPC code | 消息文本 |
|---|---|---|---|
| `RevisionError::Compacted` | Range：`0 < at_revision < compacted_revision`；Compact：`revision <= compacted_revision` | `OutOfRange` | `etcdserver: mvcc: required revision has been compacted` |
| `RevisionError::FutureRev` | Range/Compact：目标 revision 大于当前 revision | `OutOfRange` | `etcdserver: mvcc: required revision is a future revision` |
| `LeaseError::NotFound` | Put 引用不存在/已到期 lease | `NotFound` | `etcdserver: requested lease not found` |

`RevisionError` 由掌握 current/compacted 水位的 `MvccSnapshot`/`MvccStateMachine` 产生；State/Backend 不重复判断。负 revision 仍在 proto 转换边界返回 `InvalidArgument`。

WatchCreate 的 start revision 已压缩时不终止共享 gRPC stream，而是给对应 watch ID 返回 `canceled=true` 且 `compact_revision` 等于当前水位（ADR-001）。判定与 etcd 一致：`start_revision < compacted_revision` 才视为已压缩；等于 compacted revision 仍可回放。

## 5. Revision 水位与物理压缩

`AppliedState` 原子发布：

```rust
struct AppliedState {
    state: State,
    revision: i64,
    compacted_revision: i64,
    leases: LeaseState,
}
```

Compact apply：

1. `revision > current_revision` → FutureRev；
2. `revision <= compacted_revision` → Compacted；
3. 调用 `Backend::compact(revision)` 同步裁剪；
4. 更新 compacted revision；
5. 一次 ArcSwap store 原子发布裁剪后状态与新水位。

### 5.1 保留规则

对每个 key：

- 保留「`<= compacted_revision` 的最大 revision」作为 base；
- 保留所有 `> compacted_revision` 的 revision；
- 删除其他旧 revision；
- base 为旧墓碑且 `base_revision < compacted_revision` 时可删除对应已关闭 generation；墓碑恰等于 compacted revision 时必须保留，供 Watch 从水位开始回放该删除事件；
- revision-value store 与 KeyIndex 必须同时裁剪，不能出现可见索引缺 value。

该规则保证：

- latest 读取结果不变；
- 读取 `at_revision == compacted_revision` 仍有效；
- 读取 `0 < at_revision < compacted_revision` 返回 ErrCompacted；
- compacted revision 之后创建/删除/重建的 generation 语义不变。

### 5.2 三后端

- EtcdBackend：KeyIndex compact 返回必须保留的 revision set；全局 RevisionValueStore 删除水位以下且不在 keep set 的记录；
- PrefixBackend：每个 ResourceState 独立执行相同双树裁剪，空资源从外层 map 删除；
- TripleMapBackend：每个 key 的 revision history 保留 base + 新 revision；只删除水位之前已经由墓碑关闭且之后未重建的旧 generation；空 resource 删除。

三个实现必须通过同一泛型契约和差分序列。

## 6. Watch 事件流

### 6.1 有界事件总线

facade 持有固定容量 `tokio::sync::broadcast::Sender<AppliedEvent>`。状态机 apply 返回事件，facade 释放 writer 锁后发送；apply 不等待 watcher，慢客户端不会阻塞写路径。

每个 gRPC Watch stream 启动一个任务并持有：

- 一个 broadcast receiver；
- 本 stream 的 `watch_id → WatchSpec` map；
- 一个有界响应 mpsc（提供 tonic stream 背压）。

若响应消费者过慢，stream 任务会暂停读取 broadcast；恢复后 `Lagged` 触发从各 watcher 的 `next_revision` 进行历史回放。只要 next revision 未压缩，事件不丢失；已压缩则只取消受影响的 watcher，不终止共享 stream。

### 6.2 WatchSpec 与范围匹配

```rust
struct WatchSpec {
    id: i64,
    key: Bytes,
    range_end: Bytes,        // 空表示单点
    next_revision: i64,
    progress_notify: bool,
    prev_kv: bool,
}
```

匹配规则是完整 key 字节序：单点要求相等；范围要求 `key <= event.key < range_end`。Watch 范围不改写成资源 local 视图，避免 watcher 与三种 Backend 布局耦合。

### 6.3 Create/Cancel/Progress

- `start_revision == 0`：`next_revision = current_revision + 1`，只接收未来事件；
- `start_revision > current_revision`：保持等待，revision 到达后开始分发；
- `compacted_revision <= start_revision <= current_revision`：先回放 `[start_revision, current_revision]`，再转 live；
- `0 < start_revision < compacted_revision`：返回该 watcher 的 compacted canceled response；
- Cancel：只删除对应 watch ID，返回 canceled 确认，不关闭共享 stream；
- Progress：立即返回 header revision=current revision、无 events；
- `prev_kv=false` 时响应不携带 prev_kv；为 true 时使用 AppliedEvent.prev_kv。

### 6.4 历史事件回放

Backend 增加只读能力：

```rust
fn scan_events(
    &self,
    key: &[u8],
    range_end: &[u8],
    start_revision: i64,
    end_revision: i64,
) -> Vec<AppliedEvent>;
```

结果按 revision 升序；本系统每 revision 最多一个 keyspace change，因此无需 sub revision。

- EtcdBackend：按全局 RevisionValueStore revision 顺序扫描后按 key 范围过滤；
- PrefixBackend：Range 正规化后只扫描一个 ResourceState 的 revision store；
- TripleMapBackend：扫描 key 范围内各历史链，收集后按 mod_revision 归并排序。

删除事件用 `value=None` 的完整墓碑记录。live 事件的 `prev_kv` 直接来自 apply 前状态；历史回放与 etcd v3.6.5 一样，尝试读取 `event.mod_revision - 1`，前态已被压缩时省略 `prev_kv`，不把整个 watcher 误判为失败。

## 7. LeaseGrant、关联与到期

### 7.1 复制状态与本地计时分离

`LeaseState` 位于 AppliedState：

```text
lease_id → { ttl, keys: ordered set }
key → lease_id
```

它记录确定性业务状态，不记录本地 `Instant`。到期 deadline/最小堆属于 facade 的本地驱动；真实 Raft 下由 leader 驱动过期并 proposal `LeaseRevoke`，避免把本地时钟放进复制状态。

ID 为 0 的 LeaseGrant 由 facade 分配正 ID；非零 ID 原样进入 proposal。重复 ID 返回 etcd 对应 lease-exists 错误（具体 gRPC 文本在实现前以 v3.6.5 rpctypes 再核实）。LeaseGrant 不修改 MVCC keyspace，不推进 MVCC revision。

### 7.2 KeyValue lease 字段

真实 lease 语义要求 Range/Watch/prev_kv 正确返回 lease ID，因此内部完整 `KeyValue` 增加 `lease_id: i64`，三个后端的完整记录统一保存。该变更取代「只用旁路 key→lease map、KeyValue 不含 lease」方案，避免历史读和 Watch 回放丢失 lease 信息。

Put：

- `lease_id == 0`：解除旧 lease 关联；
- `lease_id != 0`：lease 必须存在，否则 LeaseNotFound；成功后从旧 lease 移除 key、加入新 lease；
- compare 失败不改变关联；Delete 成功解除关联。

### 7.3 到期撤销

facade 的 ticker 找到到期 lease 后 proposal `LeaseRevoke { lease_id }`。apply 按 key 字典序删除关联 key；受 Stage 002「每事务最多一个 keyspace change」约束，每个 key 独立推进一个 MVCC revision并产生一个 Watch delete 事件。整个 revoke 在状态机单次独占 apply 中完成，其他写不能插入其中。

该 revision 语义与 etcd 的单事务多 sub-revision 不完全相同，必须在本 Stage 的 ADR 和应然/实然差异中记录；Kubernetes 只依赖对象 ResourceVersion 单调与 Watch 有序，不依赖同 lease 的多个删除共享 main revision。

测试不等待真实秒级时间：lease 调度器注入时钟/显式 `expire_at(now)`，生产 fake facade 才使用 tokio timer。

## 8. Service 行为

- KV Range：加载一个 MvccSnapshot，校验 revision 水位后读取；header revision 固定为该快照 revision；
- KV Txn：转换后 proposal，按 TxnResult 构造执行分支的 ResponseOp；
- KV Compact：proposal CompactCommand，映射 RevisionError；
- Watch：一个共享双向 stream 可管理多个 watch ID，请求级失败不终止 stream；
- LeaseGrant：proposal 后返回最终分配 ID 和 TTL；
- 当前 Kubernetes 子集外的 RPC 返回 `UNIMPLEMENTED`，不使用 `unimplemented!()` panic。

## 9. 验证门禁

- facade：Txn apply 后再返回；随后 Range 可见；compare 失败不推进 revision；
- 错误：code 与消息逐字等于 etcd v3.6.5；
- 压缩：三后端 latest/historical/tombstone/recreate 差分；
- Watch：live、历史回放、future start、compacted cancel、Cancel/Progress、prev_kv、多 watcher、慢消费者 lag-replay；
- Lease：ID 分配、未知 lease 拒绝、重关联、删除解绑、确定性到期、多个 key 按序逐 revision 删除并产生 Watch 事件；
- 每个薄切片后运行聚焦测试；最终运行 `cargo test -p server`、fmt、clippy 与端到端 gRPC smoke test。
