# ADR-008：当前阶段采用 Server、Router、Peer 最小门面

## 状态

已接受。本 ADR 取代 ADR-007 对 Stage 003 当前实现范围的规定；ADR-007 中关于未来 multi-Raft 的 Peer/Region 分层仅保留为后续设计参考，不在本 Stage 预先实现。

## 日期

2026-09-07

## 上下文

Stage 003 需要把已有 tonic Service、Command 与内存 MVCC 状态机连接成可运行的服务，同时为未来接入 multi-Raft 保留自然边界。

此前 ADR-007 要求当前阶段预先引入 RegionMeta、PeerMeta、RegionRouter、PeerHandle、PeerStorage、RegionStateMachine、FakePeer、FakeRegionRouter 以及 system Region。当前没有真实 Raft、Region 划分、日志复制、快照存储或全局 revision 协议，这些类型没有可执行语义，只能依靠虚假 ID、空存储或转发实现维持形状。它们会增加当前调用链和生命周期复杂度，却不能验证未来 multi-Raft 的正确性。

当前阶段仍由单个 Peer 内部的 `MvccStateMachine` 分配 revision。全局 revision、Region 划分、leader 路由、Raft log 和 snapshot storage 等问题推迟到真实 multi-Raft Stage，在具备真实约束后单独设计。

## 决定

### 只保留三个运行时组件

当前调用链固定为：

```text
bin/server.rs
  └── Server
        └── Router
              └── Peer
                    └── MvccStateMachine
```

- `Server` 负责配置、组件组装、tonic 服务注册和进程生命周期；
- `Router` 是 Service 的统一请求投递边界，当前把所有请求投递给唯一 `Peer`；
- `Peer` 是唯一状态所有者，当前直接执行 MVCC proposal/apply 和快照读取；
- `MvccStateMachine` 继续在单 Peer 内部分配 revision并通过 ArcSwap 发布一致快照。

不新增独立 `RaftFacade` 或 `NodeFacade`。当前的门面就是 `Router`，Service 不直接访问 `Peer`、`MvccStateMachine`、`MvccReader` 或 Backend。

### 使用真实名称，不模拟 Raft 与 Region

当前实现统一使用 `Server`、`Router`、`Peer`，不使用 `FakePeer`、`FakeRegionRouter`、`FakeRaftFacade` 等名称。

本 Stage 不创建：

- Region ID、Peer ID、epoch、leader 或 term；
- RaftNode、Raft log、HardState、quorum 或 committed entry；
- `PeerStorage`、RegionStateMachine、system Region；
- 空的 Log/Snapshot storage；
- 只为未来接口占位的 trait、配置项或无行为对象。

这些能力在真实实现到来时加入，不以假数据、空壳类型或 no-op 模拟。

### `bin/server.rs` 只作为进程入口

Cargo binary 位于 `server/src/bin/server.rs`，只负责：

1. 解析参数；
2. 完成并校验 `ServerConfig`；
3. 初始化进程级运行环境和退出信号；
4. 调用 lib 暴露的具体 `Server` 类型；
5. 将启动失败转换为进程错误。

具体 Peer 创建、Router 组装、Service 注册和 MVCC 访问全部留在 library 内。

### `Server` 是生命周期聚合器

`Server` 构造唯一 Peer 和 Router，只把 Router 注入已实现 KV 路径的 `KvStore`；Watch、Lease、Maintenance 注册无字段的 `UNIMPLEMENTED` handler，避免为未实现能力增加无行为依赖。Server统一管理服务启动与关闭。`ServerConfig` 当前只包含已经生效的参数；不提前加入 Raft、Region、日志或快照配置。

`Server` 不处理具体 KV 请求，不成为跨领域业务对象。

### `Router` 当前只持有唯一 Peer

`Router` 不维护虚假路由表，也不生成 Region 信息。Txn 与 Range 命令已经携带 key，Router 接受领域命令并直接投递给唯一 Peer。

```text
KvStore::txn   → Router::txn   → Peer::propose
KvStore::range → Router::range → Peer::range
```

未来引入多个 RaftGroup 时，Router 内部再增加资源到 Peer 的映射；Service 到 Router 的依赖方向保持不变。

### `Peer` 内部保持唯一 writer

`Peer` 当前拥有 `MvccStateMachine` 的唯一写入权，并向外提供 proposal 和读取方法。并发写请求通过 Peer 内部单 owner 队列串行执行；该队列只解决当前并发所有权，不模拟 Raft。

```text
当前：proposal → Peer owner → MvccStateMachine::apply_txn
未来：proposal → Raft commit → Peer owner → MvccStateMachine::apply_txn
```

物理压缩等后续本地修改也必须进入同一 owner，不得成为第二 writer。读取由 Peer 加载 `MvccReader` 的已发布快照；未来 ReadIndex/wait-applied 只改变 Peer 内部实现。

### 操作结果绑定同一 revision

Peer 返回的 Txn 和 Range 结果必须携带产生该结果的 revision：

```rust
struct TxnOutcome {
    revision: i64,
    result: TxnResult,
}

struct RangeOutcome {
    revision: i64,
    result: RangeResult,
}
```

Txn revision 来自本次 apply 点；compare 失败和空删除返回未推进的当前 revision。Range revision 与数据来自同一个 `MvccSnapshot`。Service 不允许在操作结束后重新加载最新快照来补 response header，否则可能观察到其他并发写入的更高 revision。

这两个具体结果类型满足当前行为，不预先建立覆盖 Lease、Compact、Watch 的总 `ApplyResult` 枚举。

### 后续能力按真实需求加入

Watch、Lease、Compact 到各自实现阶段再把真实状态和任务加入 `Server` 或 `Peer`：

- 节点级 Watch Dispatcher 由 `Server` 管理，事件历史和 apply 事件从 `Peer` 产生；
- Lease 的实际目录和到期任务在实现时确定所有权；
- 逻辑与物理 Compact 保持 ADR-005 的唯一 owner 约束；
- 不为尚未实现的功能预建空 manager。

真实 multi-Raft 接入时允许扩展或重新设计 Router 和 Peer 内部结构；本 ADR 不承诺 Region、全局 revision、Raft Storage 或跨节点 Watch 的最终接口。

## 考虑的替代方案

### 按 ADR-007 预建完整 Peer/Region 分层

优点：类型名称提前接近预期的 multi-Raft 架构。

拒绝原因：没有真实 Region、Raft log、snapshot 或全局 revision 约束，当前只能产生大量一对一转发、虚假元数据和空实现；这些形状无法证明未来设计正确，真实 Raft 接入时仍可能重构。

### 使用 FakeRaftFacade、FakeRegionRouter 和 FakePeer

优点：可以显式区分当前进程内实现与未来真实实现。

拒绝原因：当前并不模拟 Raft 或 Region，`Fake` 名称暗示不存在的协议行为，也会迫使真实实现到来时进行类型替换和调用方迁移。直接使用 `Peer` 并在其内部演进更简单。

### 让 Service 直接访问 MvccStateMachine

优点：代码最少。

拒绝原因：Service 将绑定 MVCC 内部接口，未来无法在不修改 RPC 层的情况下加入路由、Raft proposal 和线性读屏障。保留一个具体 Router 是当前唯一必要的门面边界。

### 使用 Mutex 共享 MvccStateMachine

优点：并发调用实现短。

拒绝原因：会允许多个调用路径直接争用状态机，后续物理压缩和 Raft apply 容易演变为多个 writer。Peer 内部 owner 队列以很小代价保留单一写入点。

### 当前实现 Log/Snapshot storage 占位对象

优点：Server 字段表面上接近未来结构。

拒绝原因：没有真实存储语义，只能是 no-op 或未使用对象；不能验证恢复、持久化或生命周期，属于无行为抽象。

## 后果

- 当前实现只新增 `server.rs`、`router.rs`、`peer.rs` 和 `src/bin/server.rs` 所需的真实代码；
- Service 经 Router 调用 Peer，不再直接依赖 MVCC；
- Peer 内部 owner 成为所有状态修改的唯一入口；
- 当前 revision 行为保持单状态机语义，不提前解决全局 revision；
- Stage 003 的 facade 实现和测试规模显著缩小；
- 真实 multi-Raft 阶段需要重新讨论 Region、全局 revision、Raft Storage、snapshot 和跨节点路由，而不是假定当前占位设计已经固定这些接口；
- ADR-005 的唯一 State owner 和 ADR-006 的 Watch 顺序语义继续有效；ADR-007 对当前实现的额外组件要求失效。

## 不变量

```text
Service 只依赖 Router，不直接访问 Peer/MVCC/Backend
Router 当前只投递给唯一 Peer，不制造 Region 元数据
Peer 是 MvccStateMachine 的唯一 writer
TxnOutcome.revision 与该 TxnResult 来自同一 apply 点
RangeOutcome.revision 与 RangeResult 来自同一 MvccSnapshot
当前没有任何对象声称实现 Raft、Region、日志或快照语义
未实现能力不以 Fake、no-op 或空壳类型占位
```

## 关联

- [Stage 003](../../STAGE.md)
- [ADR-005：由唯一 State owner 串行执行异步批量物理压缩](./ADR-005-serialized-batched-compaction.md)
- [ADR-006：使用独立 OS WatchDispatcher 提供资源级有序事件分发](./ADR-006-resource-ordered-watch-dispatcher.md)
- [ADR-007：在 RaftFacade 与 MVCC 之间引入 Peer 和 RegionStateMachine](./ADR-007-peer-region-storage-boundary.md)（被本 ADR 取代其当前阶段实现范围）
