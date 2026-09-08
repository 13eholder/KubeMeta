# Fake Raft Facade、Watch、Lease 与物理压缩设计

**日期**：2026-09-04
**状态**：应然设计（部分范围外）
**所属 Stage**：[003-fake-raft-facade](./STAGE.md)
**上游基准**：Kubernetes v1.35.5、etcd v3.6.5

> **决策更新（2026-09-07）**：本文涉及当前 facade 组件分层、Fake 类型、Region/Peer 元数据、PeerStorage、RegionStateMachine 与 system Region 的实现要求，已被 [ADR-008](./docs/adr/ADR-008-minimal-server-router-peer-facade.md) 取代。Stage 003 当前只实现 `Server → Router → Peer → MvccStateMachine`；Peer 以 Mutex 直接持有状态机并同步驱动（[ADR-012](./docs/adr/ADR-012-peer-direct-state-ownership.md)）。
>
> **范围收缩（2026-09-07）**：Stage 003 MISSION 已收敛为 facade 与网络接入；本文 §5（物理压缩）、§6（Watch 事件流）、§7（Lease）及关联 ADR-005/ADR-006 转为范围外参考，仅在相关功能未来重新立项时作为输入。facade/Command/Result 边界（§3）与错误契约（§4）对本 Stage 继续有效。

## 1. 目标与边界

本 Stage 用进程内 `FakeRaftFacade` 替代尚未接入的真实 Raft，把已经完成的 Command、Service 与 MVCC 状态机串成可工作的端到端路径；同时完成 Kubernetes 实际依赖的 Watch、Lease 到期和物理压缩语义。

Fake facade 不是 Raft 模拟器：它不伪造 leader、term、quorum 或日志复制，只实现 Service 需要依赖的 proposal/apply/read 边界。真实 Raft 接入时替换 facade 实现，不改 Service 的业务流程与错误映射。

## 2. 组件关系

```text
KV/Lease/Watch/Maintenance Service
        │
        ▼
NodeFacade / LeaseCoordinator / CompactCoordinator / MaintenanceAggregator
        │
        ▼
RegionRouter ── canonical resource → Region/leader PeerHandle
        │
        ▼
Peer（Region replica runtime）
  ├── RaftNode<PeerStorage>              // Raft log/HardState/snapshot
  └── 唯一 State owner
        └── RegionStateMachine
              ├── MVCC Backend
              ├── resource event history
              ├── Region lease attachments
              └── local CompactBatch

Peer State owner ── AppliedEvent 无界发送 ──> WatchDispatcher OS thread
System Region    ── Lease/Compact 全局状态 ──> 各 Region Coordinator
```

Service 不持有 `&mut State` 或裸 `MvccReader`。Facade/Router 先确定请求作用域与目标 Peer；Peer 完成 Raft proposal/read barrier；RegionStateMachine 只执行 Region-local 确定性状态修改。Watch 注册、lease 到期与全局 Compact/Maintenance 协调位于 Peer 之上。

## 3. Facade 契约

### 3.1 按作用域拆分命令

不使用无法路由的单一总命令：

```rust
pub(crate) enum RegionCommand {
    Txn(TxnCommand),
    LeaseAttach { key: Bytes, lease_id: i64 },
    LeaseDetach { key: Bytes },
    LeaseRevokeKeys { lease_id: i64, keys: Vec<Bytes> },
}

pub(crate) enum SystemCommand {
    LeaseGrant(LeaseGrantCommand),
    LeaseRevoke { lease_id: i64 },
    SetCompactRevision { revision: i64 },
}

pub(crate) enum LocalMaintenance {
    CompactBatch { target_revision: i64, cursor: CompactCursor, budget: usize },
}
```

RegionCommand 按 key/resource 进入 Region Raft；SystemCommand 进入 system Region/全局协调状态；LocalMaintenance 不进 Raft，与 RaftApply 平级进入目标 Peer 的唯一 State owner；Range/Maintenance 是查询，不伪装成 proposal。

### 3.2 RaftFacade、Router 与 Peer

```rust
#[tonic::async_trait]
pub(crate) trait RaftFacade: Send + Sync {
    async fn propose_region(
        &self,
        resource: &[u8],
        command: RegionCommand,
    ) -> Result<ApplyResult, FacadeError>;
    async fn propose_system(&self, command: SystemCommand)
        -> Result<ApplyResult, FacadeError>;
    async fn linearizable_snapshot(
        &self,
        resource: &[u8],
    ) -> Result<RegionSnapshot, FacadeError>;
    fn watch_dispatcher(&self) -> WatchDispatcherHandle;
}
```

`FakeRaftFacade` 也必须经 FakeRegionRouter/FakePeer 访问 RegionStateMachine；区别只在 FakePeer 直接把 proposal 交 State owner，而真实 Peer 等待 Raft commit。Service 依赖 facade/Coordinator，不依赖具体 fake 类型或 MVCC reader。

### 3.3 apply 结果归属

> **决策更新（2026-09-08）**：`RangeResult` 已随 `RangeOutcome` 归入 `command/result.rs`——`RangeOutcome` 引用它，而“command 不依赖 mvcc”是硬约束，“留在 mvcc”不再成立。`ApplyResult`/`AppliedEvent` 未随 facade 范围收缩落地（[ADR-008](./docs/adr/ADR-008-minimal-server-router-peer-facade.md) 明确不预先建立总 ApplyResult 枚举），本节二者仅为未来 Watch 立项时的设计参考。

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

`RevisionError` 由掌握全局 current/compacted 水位的 facade/Coordinator 与经过 Peer read barrier 的 RegionSnapshot 产生；State/Backend 不重复判断。负 revision 仍在 proto 转换边界返回 `InvalidArgument`。

WatchCreate 的 start revision 已压缩时不终止共享 gRPC stream，而是给对应 watch ID 返回 `canceled=true` 且 `compact_revision` 等于当前水位（ADR-001）。判定与 etcd 一致：`start_revision < compacted_revision` 才视为已压缩；等于 compacted revision 仍可回放。

## 5. Revision 水位与物理压缩

全局逻辑水位由 CompactCoordinator/system Region 复制；每个 RegionStateMachine 安装该水位并用于本地历史读取和物理压缩：

```rust
struct RegionAppliedState {
    mvcc: State,
    revision_frontier: RegionRevisionFrontier,
    installed_compacted_revision: i64,
    lease_attachments: RegionLeaseAttachments,
}
```

逻辑 Compact：

1. CompactCoordinator 校验 `revision > current_revision` → FutureRev；
2. 校验 `revision <= global_compacted_revision` → Compacted；
3. 通过 SystemCommand 复制并发布全局 compacted revision；
4. 向所有数据 Region 幂等扇出 target；
5. 返回 Compact RPC，不等待物理删除完成。

各 Peer 的物理 compactor 捕获固定 `work_target`，向本 Peer 的唯一 State owner 逐批发送 `LocalMaintenance::CompactBatch`。每批最多删除 500 个历史 revision，完整维护内部索引不变量后发布一次 Region 新根；满批且未完成时在 owner 外休眠 200ms。各 Region physical finished/cursor 可以不同，逻辑水位必须一致。详细并发与进度决策见 [ADR-005](./docs/adr/ADR-005-serialized-batched-compaction.md) 和 [ADR-007](./docs/adr/ADR-007-peer-region-storage-boundary.md)。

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

三个实现必须通过带显式业务期望的同一泛型契约；不得以另一候选实现作为唯一正确性 oracle。未来如需差分测试，应使用生成式操作序列和独立 reference model，而不是固定重复序列。

## 6. Watch 事件流

### 6.1 独立 WatchDispatcher

启动专用 OS 线程 `WatchDispatcher`，单线程拥有 watcher 注册表并负责按 canonical resource 和完整 KeyRange 过滤。它不修改 State、不执行网络 I/O、不阻塞等待 watcher、不执行历史扫描，也不对不同资源做全局 revision 排序。

State owner 完成一次真实 keyspace change 后严格按以下顺序执行：

```text
保存完整事件历史
→ ArcSwap 发布 State
→ 向 WatchDispatcher 无界通道发送 AppliedEvent
→ 完成 proposal waiter
```

同一 resource/epoch 只有一个 producer，按 apply 顺序发送；不同资源消息可以交错。无界入口避免 Watch 反压 apply，但可能在 Dispatcher 长期落后时增长内存，因此必须观测排队长度、revision lag 与估算字节数。完整事件历史仍是重连/恢复事实源，入口通道不是持久化日志。

### 6.2 Watcher 身份、范围与顺序

Dispatcher 先按 canonical resource 定位 watcher 集合，再按 `(stream_id, watch_id)` 管理身份：

```rust
struct WatchIdentity {
    stream_id: u64,
    watch_id: i64,
}

struct Watcher {
    range: OwnedKeyRange,
    next_revision: i64,
    delivered_revision: i64,
    progress_notify: bool,
    prev_kv: bool,
    state: WatcherState,
    sender: BoundedSender<WatchDelivery>,
}
```

`(KeyRange, StartRevision)` 不作为 Map key，相同订阅可以共存，Cancel 只作用于请求 stream 的 watch_id。同一资源内的 namespace 与全资源前缀允许重叠，一条事件可以匹配多个 watcher。

单 watcher 的匹配事件 revision 必须严格递增，但允许因其他资源写入而跳号；跨资源/不同 watch ID 不要求全局投递顺序。revision 跳号本身不表示丢事件。

### 6.3 Create 与 replay/live fence

每个资源维护：

```rust
struct ResourceFrontier {
    last_event_revision: i64,
    resolved_revision: i64,
}
```

`resolved_revision=R` 表示该资源未来不会再出现 revision <= R 的事件。WatchCreate 使用 resolved revision 作为 fence：

- `start_revision == 0`：`next_revision = fence + 1`；
- `0 < start_revision < compacted_revision`：返回 compacted canceled response；
- `compacted_revision <= start_revision <= fence`：分批回放 `[start_revision, fence]`；
- `start_revision > fence`：保持 Waiting，直到前沿到达。

watcher 先进入 Replaying/Waiting 状态，再启动历史读取；到达的 live 事件不得越过未完成回放直接投递。当前单 State owner fake raft 中 current revision 可作为所有资源的 resolved revision；未来 multi-Raft 由 timestamp/调度层推进各 resource group 的 resolved revision。

### 6.4 历史事件回放

普通 Range 只返回某 revision 下的终态，不能恢复中间 Put/Delete。Backend 提供有界事件扫描：

```rust
fn scan_events(
    resource: &[u8],
    range: &OwnedKeyRange,
    start_revision: i64,
    end_revision: i64,
    limit: usize,
) -> EventBatch;
```

结果在单资源内按 revision 递增，允许跳号。Etcd/Prefix revision tree 顺序扫描；TripleMap 在资源内归并 key 历史。回放 worker 分批执行，不阻塞 Dispatcher。

删除事件使用 `value=None` 的完整墓碑。live 的 `prev_kv` 直接来自 apply 前状态；历史回放与 etcd v3.6.5 一样尝试读取 `event.mod_revision - 1`，前态已压缩时省略 prev_kv。

### 6.5 单 watcher 有界通道与 Progress

Dispatcher 对每个 watcher 只做 `try_send`：

- 成功：推进 delivered/next revision；
- Full：记录第一个未成功 revision，转 CatchingUp，停止直接发送 live；
- Closed：注销 watcher。

该通道的背压只限制单 watcher 内存，不传播到 Dispatcher 或 apply。Catch-up worker 从 next revision 分批读取历史；cursor 已小于 compacted revision 时只取消该 watcher。

Progress 使用 resource resolved revision，并且必须排在该 watcher 已成功入队的全部匹配事件之后；不能使用最大已分配 revision 或最大到达事件替代 resolved revision。

完整线程、背压和恢复决策见 [ADR-006](./docs/adr/ADR-006-resource-ordered-watch-dispatcher.md)。

## 7. LeaseGrant、关联与到期

### 7.1 集群 LeaseCatalog 与 Region attachment 分离

LeaseGrant 没有 key，不能路由到任意 Region；同一 lease 可能关联多个 Region。使用由 system Region/等价复制状态承载的全局 LeaseCoordinator：

```text
LeaseCatalog:
  lease_id → { ttl, expiry basis, (region,key) associations }

RegionLeaseAttachments:
  lease_id → ordered keys
  key → lease_id
```

LeaseCatalog 负责集群唯一 ID、TTL/到期和跨 Region 索引；RegionStateMachine 只维护本 Region attachment，不记录本地 `Instant`。leader-only deadline driver 属于 LeaseCoordinator 本地运行态，step-down 时必须 fence/cancel。

ID 为 0 的 LeaseGrant 由 Coordinator 分配正 ID，再以具体 ID 作为 SystemCommand 复制；非零 ID 原样校验。LeaseGrant 不修改 MVCC keyspace，不推进 MVCC revision。

### 7.2 KeyValue lease 字段与 Region Put

真实 lease 语义要求 Range/Watch/prev_kv 正确返回 lease ID，因此内部完整 `KeyValue` 增加 `lease_id: i64`，三个后端统一保存。

Put 先经 LeaseCoordinator 校验 lease，再路由目标 Region；Region apply 原子修改 KeyValue 与本地 attachment：

- `lease_id == 0`：解除旧 lease 关联；
- `lease_id != 0`：成功后从旧 lease 移除 key、加入新 lease；
- compare 失败不改变关联；Delete 成功解除关联；
- Coordinator 通过幂等登记维护 `(region,key)` 全局索引。

### 7.3 到期撤销

deadline driver 到期后 proposal `SystemCommand::LeaseRevoke`。LeaseCoordinator 读取全部 `(region,key)`，按 Region 分组，向各 leader Peer 提交幂等 `RegionCommand::LeaseRevokeKeys` 并跟踪完成。

每个 RegionStateMachine 在一次独占 apply 中按 key 字典序删除本 Region keys；受 Stage 002「每事务最多一个 keyspace change」约束，每 key 独立推进一个 MVCC revision并产生 Watch delete 事件。该 revision 语义与 etcd 单事务多 sub-revision 不完全相同，必须在本 Stage 应然/实然差异中记录。

测试注入时钟/显式到期点，不等待真实秒级时间。

## 8. Service 行为

- KV Range：facade 路由 Region，Peer 完成 ReadIndex/leader lease 与 wait-applied 后取得 RegionSnapshot；header revision 固定为该安全快照水位；
- KV Txn：转换后按 key 路由 leader Peer proposal，按 TxnResult 构造执行分支 ResponseOp；
- KV Compact：CompactCoordinator 提交全局 SystemCommand、发布逻辑水位并异步扇出各 Peer CompactBatch，映射 RevisionError；
- Watch：节点 WatchDispatcher 管理共享双向 stream；Peer 仅提供事件源和历史；
- LeaseGrant：LeaseCoordinator/system Region proposal 后返回最终 ID/TTL；
- Maintenance Status：节点 MaintenanceAggregator 汇总 Peer/global/node 状态；
- 当前 Kubernetes 子集外 RPC 返回 `UNIMPLEMENTED`，不使用 `unimplemented!()` panic。

## 9. 验证门禁

- facade：Txn apply 后再返回；随后 Range 可见；compare 失败不推进 revision；
- 错误：code 与消息逐字等于 etcd v3.6.5；
- 压缩：三后端 latest/historical/tombstone/recreate 差分；
- Watch：live、历史回放、future start、compacted cancel、Cancel/Progress、prev_kv、多 watcher、慢消费者 lag-replay；
- Lease：ID 分配、未知 lease 拒绝、重关联、删除解绑、确定性到期、多个 key 按序逐 revision 删除并产生 Watch 事件；
- 每个薄切片后运行聚焦测试；最终运行 `cargo test -p server`、fmt、clippy 与端到端 gRPC smoke test。
