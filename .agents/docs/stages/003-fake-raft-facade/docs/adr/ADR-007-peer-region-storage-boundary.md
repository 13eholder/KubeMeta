# ADR-007：在 RaftFacade 与 MVCC 之间引入 Peer 和 RegionStateMachine

## 状态

已被 ADR-008 取代其 Stage 003 当前实现范围。本文关于未来 multi-Raft 的 Peer/Region 分层仅保留为后续设计参考。

## 日期

2026-09-04

## 上下文

Stage 002 直接以 `MvccStateMachine`、`MvccReader` 和 `MvccSnapshot` 表达单内存状态机能力。Stage 003 开始引入 fake Raft facade，并需要为未来按 canonical resource 划分的 multi-Raft 固定真实组件边界。

如果 RaftFacade 直接持有 MVCC：

- facade 必须理解 compare/revision/快照/压缩/事件历史等存储细节；
- Service 无法先按 resource 找 Region/leader；
- 线性 Range 容易绕过 ReadIndex 与 wait-applied；
- Watch/Lease/Compact/Maintenance 的 Region、节点、集群作用域混在单一命令入口；
- fake 实现与真实 multi-Raft 接入路径不同，替换时会重写 Service。

原始提案是在 MVCC 上增加 `PeerStorage`：Peer 表示一个 Region 在某台服务器上的 Raft replica，由 PeerStorage 承载 KV/Watch/Lease/Maintenance。讨论确认需要 Peer/Region 层，但四类 Service 的作用域不同，且 TiKV 中 PeerStorage 已专指 Raft `Storage` 实现，不宜同时表示应用状态。

详细推演见 [Peer、PeerStorage 与 RegionStateMachine 边界讨论记录](../peer-region-storage-boundary-discussion.md)。

## 决定

### 采用五层调用边界

```text
Service
→ NodeFacade / Coordinators
→ RegionRouter
→ PeerHandle / Peer
→ RegionStateMachine
→ MVCC Backend
```

- Service：proto 校验/转换、调用领域 facade、响应和错误映射；
- NodeFacade/Coordinator：按请求作用域选择 Region/系统状态/节点聚合；
- RegionRouter：canonical resource → Region/leader/PeerHandle；
- Peer：Raft replica runtime、一致性屏障、apply 与生命周期；
- RegionStateMachine：Region-local 确定性应用状态；
- MVCC Backend：纯 key/revision 历史布局。

Service 与 RaftFacade 不直接拿 `State`、`MvccReader` 或 Backend。

### 保留 PeerStorage 的 Raft Storage 语义

沿用 TiKV/Raft 术语：

```rust
struct Peer {
    raft_group: RaftNode<PeerStorage>,
    state_machine: RegionStateMachine,
}
```

`PeerStorage` 只承载 Raft entries、HardState、Raft local/apply state 与 Region snapshot，并实现 Raft `Storage` 契约。`RegionStateMachine` 承载 MVCC 和应用数据。

即使 fake 阶段暂不实现真实 Raft log，也保持两个类型边界；禁止一个 PeerStorage 同时实现 raft::Storage 与 KV/Watch/Lease/Maintenance 业务能力。

### Peer 管理 Region replica 生命周期

Peer 表示一个 Region replica 在当前服务器的运行实例，负责：

- region_id/peer_id/epoch/role；
- proposal 与 committed entry；
- ReadIndex/leader lease barrier；
- applied index 与 wait-applied；
- snapshot install；
- State owner 和 Peer 本地 worker 生命周期；
- step-down/remove/migration 时 fence、cancel、join。

Peer 的 State owner 独占 RegionStateMachine，并串行执行 committed RegionCommand 与 LocalMaintenance。旧 term/epoch 的 worker 不得在 step-down/remove 后继续发送事件或生成命令。

### RegionStateMachine 只承载 Region-local 状态

```rust
struct RegionStateMachine<B: Backend> {
    region: RegionMeta,
    mvcc: State<B>,
    revision_frontier: RegionRevisionFrontier,
    lease_attachments: RegionLeaseAttachments,
    compact_state: RegionCompactState,
}
```

它负责：

- 单 key Txn compare/apply；
- 单 canonical resource Range；
- Region 内 revision 事件历史与 AppliedEvent；
- 有界 scan_events；
- 本 Region key↔lease_id attachment；
- ADR-005 CompactBatch；
- Region 应用 snapshot/restore。

它不负责 gRPC handler、Watcher/Sender、全局 lease ID/TTL、到期调度、全局 Compact target、节点 MaintenanceResponse、Region 路由或 ReadIndex 策略。

### Fake 与真实 Peer 共享相同接口

```text
真实 Peer：proposal → Raft commit → State owner apply
Fake Peer：proposal → State owner 直接 apply
```

FakeRaftFacade 必须通过 FakeRegionRouter/FakePeer 访问 RegionStateMachine，不能继续直连 MvccStateMachine。真实 Raft 替换 fake 时，Service、Router、RegionStateMachine、WatchDispatcher 和 Coordinator 接口保持不变。

### KV 经过 Region 路由与 Peer 一致性屏障

Txn 单 key和 Range 单 canonical resource 都路由到唯一 Region。

写路径：

```text
KvService → RegionRouter → leader Peer proposal → RegionStateMachine apply
```

线性读路径：

```text
KvService → RegionRouter → Peer ReadIndex/leader lease
→ wait_applied → RegionStateMachine snapshot.range
```

Service 不持有裸 MvccReader。serializable=false 的 Kubernetes Range 不能绕过 Peer 从本地 follower 快照读取。

### WatchDispatcher 位于 Peer 之上

ADR-006 的 WatchDispatcher 是节点级 OS 线程，不属于 PeerStorage/RegionStateMachine。RegionStateMachine 保存事件历史并生成 resource/epoch AppliedEvent；Peer State owner 在发布状态后发送事件。

资源迁移由 Router/Dispatcher 执行原子 source handoff：

```text
{resource, old_epoch, new_epoch, cutover_revision, new_history_source}
```

watcher map 不进入 Peer snapshot；旧 epoch 事件在 fencing 后拒绝。

### Lease 使用全局协调层与 Region attachment

LeaseGrant 无 key，不能路由到任意 Peer；同一 lease 可能关联多个 Region。使用集群级 `LeaseCoordinator`（由 system Region/独立复制状态承载 LeaseCatalog）负责：

- lease ID 唯一性；
- TTL/到期状态；
- `(region,key)` 关联索引；
- leader-only deadline driver；
- 到期后按 Region 分组生成幂等撤销命令并跟踪完成。

RegionStateMachine 只维护本 Region attachment并执行本地删除。Peer step-down 后本地到期驱动必须停止；不得由任意 Region Peer 独立创建集群 lease。

### Compact 使用全局协调层与 Peer 本地批次

Compact target 是全局 revision 水位，由 `CompactCoordinator`/system Region 复制和发布，再幂等扇出给所有数据 Region。各 Peer 根据 ADR-005 执行本地 CompactBatch；physical finished/cursor 可以不同，但逻辑 compacted revision 必须一致。

单个 Peer 不独立决定全局水位，Compact RPC 不随机路由到一个 Region。

### Maintenance 由节点层聚合

Peer 只提供 `PeerStatus`：region/peer ID、role、applied index、physical compact progress、estimated size、错误。节点级 `MaintenanceAggregator` 汇总节点身份、全部 Peer、全局 revision/compact 水位与容量，生成 StatusResponse。Maintenance Status 不是 Raft proposal。

### 命令按作用域拆分

```rust
enum RegionCommand {
    Txn(TxnCommand),
    LeaseAttach { key: Bytes, lease_id: i64 },
    LeaseDetach { key: Bytes },
    LeaseRevokeKeys { lease_id: i64, keys: Vec<Bytes> },
}

enum SystemCommand {
    LeaseGrant(LeaseGrantCommand),
    LeaseRevoke { lease_id: i64 },
    SetCompactRevision { revision: i64 },
}

enum LocalMaintenance {
    CompactBatch { target_revision: i64, cursor: CompactCursor, budget: usize },
}
```

RegionCommand 具有 key/resource 路由；SystemCommand 进入 system Region/全局协调状态；LocalMaintenance 不进 Raft，只进入目标 Peer State owner；查询/聚合不伪装成命令。

### Snapshot 明确复制态与运行态

RegionSnapshot 包含 MVCC/事件历史、Region lease attachments、Region epoch、applied index 与逻辑 compact 水位引用。

Watcher 注册表、WatchDispatcher、lease deadline heap、physical compact cursor/worker 属于本地运行态，不进入 snapshot。安装 snapshot 后原子替换 RegionStateMachine，再从复制状态重建本地任务和 frontier。

## 考虑的替代方案

### RaftFacade 直接持有 MvccStateMachine/MvccReader

优点：当前 fake 实现代码最少。

拒绝原因：跳过 Region 路由、Peer role、ReadIndex 与 applied barrier；真实 multi-Raft 接入时 Service/facade 都要重写。

### PeerStorage 同时承载 Raft Storage 和四类 Service

优点：每个 Peer 的所有数据与行为集中在一个对象。

拒绝原因：混合共识日志、应用状态、节点 stream、全局 lease/compact 和 Maintenance 聚合；生命周期与 snapshot 边界不可解释，也与 TiKV PeerStorage 术语冲突。

### 每个 Peer 独立拥有完整 LeaseState

优点：lease 关联与 key 数据就近处理。

拒绝原因：LeaseGrant 无路由键，同 lease 跨 Region 时无法验证和完整撤销，lease ID 也无法保证集群唯一。

### 将 Watcher 注册表放进 RegionStateMachine

优点：事件源和订阅者在同一对象内，分发直接。

拒绝原因：Watcher/Sender 是进程运行态且生命周期跨 Peer term/migration，不确定、不可复制、不能进入 Region snapshot；与 ADR-006 的节点级 Dispatcher 冲突。

### 将 Compact RPC 路由到任意一个 Peer

优点：实现简单，目标 Peer 可立即裁剪。

拒绝原因：全局 compact 水位只在一个 Region 生效，其他 Region 继续允许旧历史读取/Watch，外部语义不一致。

### Maintenance 由一个 Peer 返回

优点：不需要聚合。

拒绝原因：单 Peer 不知道节点上的其他 Region、节点身份、整体容量和全局错误；返回结果不代表服务节点。

## 后果

- Stage 003 增加 Peer、RegionRouter、RegionStateMachine 与 Node coordinators 的接口设计和 fake 实现工作。
- 当前直接 `FakeRaftFacade → MvccStateMachine` 计划必须改为 `Facade → Router → FakePeer → RegionStateMachine`。
- MvccReader 不再作为 Service 依赖；Peer/facade 返回经过一致性屏障的 snapshot/query 结果。
- Watch/Lease/Compact/Maintenance 的 global/node/region/local 职责得到显式分层，但组件数量增加。
- Lease 与 Compact 需要 system Region 或等价的全局复制状态；这不是任意 PeerStorage 的本地字段。
- Peer lifecycle 必须成为所有本地 worker 的取消/fencing 根。
- multi-Raft 全局 revision 分配与 per-resource resolved frontier 仍需独立 ADR；Peer apply 只消费上层分配的 global revision，不自行制造重复/不可比较 revision。

## 不变量

```text
一个 Region/epoch 任一时刻只有一个有效 leader/event source
Service 不直接访问 State/MvccReader/Backend
线性 Range 必须经过 Peer read barrier + wait_applied
RegionStateMachine 只修改 Region-local 确定性状态
Lease ID/TTL 与逻辑 Compact target 由全局协调状态决定
Watch 注册表和物理 worker 进度不进入复制 snapshot
LocalMaintenance 不进入 Raft log，但与 RaftApply 在同一 State owner 串行执行
```

## 关联

- [Peer、PeerStorage 与 RegionStateMachine 边界讨论记录](../peer-region-storage-boundary-discussion.md)
- [Fake Raft Facade、Watch、Lease 与物理压缩设计](../../FACADE-STORAGE-SEMANTICS-DESIGN.md)
- [ADR-005：由唯一 State owner 串行执行异步批量物理压缩](./ADR-005-serialized-batched-compaction.md)
- [ADR-006：使用独立 OS WatchDispatcher 提供资源级有序事件分发](./ADR-006-resource-ordered-watch-dispatcher.md)
- TiKV `components/raftstore/src/store/peer.rs`：`RawNode<PeerStorage>`
- TiKV `components/raftstore/src/store/peer_storage.rs`：PeerStorage 实现 Raft Storage
