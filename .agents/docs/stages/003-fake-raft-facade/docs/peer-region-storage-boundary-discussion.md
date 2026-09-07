# Peer、PeerStorage 与 RegionStateMachine 边界讨论记录

**日期**：2026-09-04
**状态**：已收敛
**所属 Stage**：[003-fake-raft-facade](../STAGE.md)
**关联设计**：[FACADE-STORAGE-SEMANTICS-DESIGN.md](../FACADE-STORAGE-SEMANTICS-DESIGN.md)

## 1. 原始提案

- Raft facade 与 MVCC 不直接连接；
- 在 MVCC 之上封装 `PeerStorage`；
- `Peer` 表示一个 Region（Raft 分区）在某台服务器上的 replica 节点；
- `PeerStorage` 承载实际 Watch/Lease/KV/Maintenance。

提案目标是让 fake facade 与未来真实 multi-Raft 共享同一 Region/Peer 边界，避免 Service 或 facade 直接理解 MVCC 内部状态。

## 2. 总体判断

引入 Peer/Region 层是合理且必要的，但四类 Service 的天然作用域不同，不能全部下沉到单个 Region replica：

| 领域 | 天然作用域 | Region-local 部分 |
|---|---|---|
| KV | 单 key/单 canonical resource | Txn apply、Range snapshot、线性读后的本地查询 |
| Watch | 节点级 stream 与 Dispatcher；事件源属于 Region | AppliedEvent、事件历史、scan_events |
| Lease | 集群级 ID/TTL/到期协调 | 本 Region 的 key↔lease attachment |
| Compact | 全局逻辑水位；物理裁剪属于 Region/Peer | CompactBatch、cursor、physical finished |
| Maintenance | 节点/集群聚合 | 单 Peer 状态与容量贡献项 |

因此 Peer 内的应用状态对象承载 Region-local 能力；Service handler、路由与跨 Peer 协调继续位于节点 facade/coordinator。

## 3. 命名修正

TiKV 中 `PeerStorage` 已有明确含义：它作为 `RawNode<PeerStorage>` 的 Raft `Storage` 实现，承载 Raft entries、HardState、Region snapshot 与 Raft local state。

为避免把 Raft log storage 与应用状态混为一层，最终使用：

```rust
struct Peer {
    raft_storage: PeerStorage,
    state_machine: RegionStateMachine,
}
```

- `PeerStorage`：Raft `Storage` 语义；
- `RegionStateMachine`：MVCC、事件历史、Region lease attachment、物理压缩；
- `Peer`：拥有两者，管理 Raft role、apply、ReadIndex、snapshot 与生命周期。

如果未来不复用 TiKV 命名，也应保持两种职责为独立类型，禁止一个对象同时实现 raft::Storage 与 gRPC/应用状态能力。

## 4. 推荐调用链

```text
Service
  → NodeFacade / Coordinators
    → RegionRouter
      → PeerHandle
        → Peer
          ├── Raft runtime + PeerStorage
          └── State owner
                └── RegionStateMachine
                      └── MVCC Backend
```

Facade/Router 负责按 canonical resource 找 Region/leader；Peer 负责共识与读屏障；RegionStateMachine 只执行确定性本地状态修改和查询。

Fake 与真实 Raft 复用相同边界：

```text
真实 Peer：proposal → Raft commit → State owner apply
Fake Peer：proposal → State owner 直接 apply
```

Service、RegionRouter、RegionStateMachine、WatchDispatcher 与各 Coordinator 不因替换 fake/real Raft 而改接口。

## 5. Peer 职责

一个 Peer 表示一个 Region replica 在当前服务器上的运行实例，拥有：

```rust
struct Peer {
    meta: PeerMeta,                  // region_id/peer_id/epoch/role
    raft_group: RaftNode<PeerStorage>,
    state_owner: StateOwnerHandle,
    lifecycle: PeerLifecycle,
}
```

职责：

- proposal、leader/follower 与 term；
- ReadIndex/leader lease 屏障；
- committed entry 按序 apply；
- applied index 与 Region epoch；
- Raft snapshot install；
- 创建/关闭本 Peer 的 State owner、compactor/event source；
- step-down/remove/migration 时 fence、cancel、join 本地任务。

Service 不直接拿 `MvccReader`。线性 Range 必须经 Peer 完成 read barrier并等待 applied 后，才加载 RegionStateMachine snapshot。

## 6. RegionStateMachine 职责

```rust
struct RegionStateMachine<B: Backend> {
    region: RegionMeta,
    mvcc: State<B>,
    revision_frontier: RegionRevisionFrontier,
    lease_attachments: RegionLeaseAttachments,
    compact_state: RegionCompactState,
}
```

承载：

- 单 key Txn compare/apply；
- 单 canonical resource Range；
- Region 内完整 revision 事件历史；
- AppliedEvent 生成与 scan_events；
- key↔lease_id 本地关联；
- ADR-005 的 CompactBatch；
- Region 应用 snapshot/restore。

不承载：

- tonic Service handler；
- Watcher/stream/Sender 注册表；
- 全局 lease ID 与到期调度；
- 全局逻辑 Compact 决策；
- 节点 MaintenanceResponse 聚合；
- Region 路由和 ReadIndex 策略。

## 7. KV 路由与读取

Stage 002 已把操作收敛为：Txn 单 key，Range 单 canonical resource。因此 KV 请求可确定唯一 Region：

```text
Txn
→ RegionRouter.route(key)
→ Peer leader proposal
→ RegionStateMachine apply

Range
→ RegionRouter.route(resource)
→ Peer ReadIndex/leader lease barrier
→ wait_applied
→ RegionStateMachine snapshot.range
```

Range 不能绕过 Peer 直接读 MvccReader，否则 follower 落后或 leader 刚切换时可能在已确认写后返回旧值。

## 8. Watch 作用域

WatchDispatcher 仍是节点级独立 OS 线程（ADR-006），不放入 PeerStorage/RegionStateMachine。RegionStateMachine 只提供：

- 保存完整事件历史；
- apply 后生成 resource/epoch 标识的 AppliedEvent；
- 有界 scan_events。

Peer State owner 在发布应用快照后，把事件发送给 WatchDispatcher。资源迁移时 Router 向 Dispatcher 提供 `{resource, old_epoch, new_epoch, cutover_revision, new_source}` handoff；watcher map 不随 Peer snapshot 复制。

## 9. Lease 作用域

LeaseGrant 没有 key，无法直接路由到任意 Region；同一个 lease 还可能关联多个 Region 的 key。全局 LeaseCoordinator 负责：

```rust
struct LeaseCoordinator {
    catalog: LeaseCatalog,       // system Region/独立复制组
    deadline_driver: LeaseExpiryDriver,
    router: RegionRouter,
}
```

- 集群唯一 lease ID；
- TTL/到期状态；
- `(region,key)` 关联索引；
- 到期后按 Region 分组生成幂等删除命令并跟踪完成。

RegionStateMachine 只维护本 Region 的双向 attachment，并执行本地 key 删除。leader-only deadline driver 与 Peer/Coordinator 任期绑定；step-down 后不能继续生成 revoke。

## 10. Compact 作用域

Compact target 是全局 revision 水位，由 CompactCoordinator/system Region 决定和发布；不能只提交给一个 Peer。

```text
CompactCoordinator
→ 提交全局 logical compacted revision
→ 向所有 Region 扇出 target
→ 每 Peer 通过 State owner 执行 ADR-005 CompactBatch
```

各 Peer physical finished/cursor 可以不同，但逻辑 compacted revision 必须一致。RegionStateMachine 不独立接受客户端 Compact RPC，也不决定全局水位。

## 11. Maintenance 作用域

单 Peer 只暴露贡献项：

```rust
struct PeerStatus {
    region_id: RegionId,
    peer_id: PeerId,
    role: RaftRole,
    applied_index: u64,
    physical_compacted_revision: i64,
    estimated_size: u64,
}
```

节点级 MaintenanceAggregator 汇总 Node identity/version、全部 Peer 状态、全局 revision/compact 水位、存储容量与错误，构造最终 StatusResponse。Maintenance 不是发给任意 Peer 的 proposal。

## 12. 命令按作用域拆分

禁止使用无法路由的单一总命令承载所有领域：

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

- RegionCommand：按 key/resource 路由并进入 Region Raft；
- SystemCommand：进入 system Region/全局协调状态；
- LocalMaintenance：节点本地发送给目标 Peer State owner，不进 Raft；
- Maintenance Status：查询聚合，不是命令。

## 13. Snapshot 与生命周期

版本化 RegionSnapshot 至少包含：

- MVCC 数据与事件历史；
- Region lease attachments；
- Region epoch；
- applied index；
- Region 已接受的逻辑 compact 水位/全局水位引用。

不进入 snapshot：

- watcher 注册表；
- OS Dispatcher 线程状态；
- lease 本地 deadline heap；
- physical compact cursor/worker 状态。

snapshot install 后原子替换 RegionStateMachine，再根据复制状态重建本地 timer/compactor/frontier。Peer 被 remove 或 epoch 失效时先 fence 事件源，再取消并 join 本地任务。

## 14. 最终结论

采用：RaftFacade 与 MVCC 之间引入 RegionRouter、Peer 和 RegionStateMachine；Peer 同时拥有 Raft PeerStorage 与应用状态机。

不采用：RaftFacade 直连 MVCC、PeerStorage 直接实现四类 gRPC Service、Lease/Compact/Maintenance 随机路由到某个 Region、Service 持有裸 MvccReader。

四类领域在 Peer 层只承载 Region-local 能力；全局/节点级协调仍位于 Peer 之上。
