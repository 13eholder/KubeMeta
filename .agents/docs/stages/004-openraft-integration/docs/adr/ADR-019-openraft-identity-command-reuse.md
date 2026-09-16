# ADR-019：OpenRaft 成员身份与 Peer 命令复用

## 状态

已接受。2026-09-15 讨论定稿；本轮仅记录设计，不修改代码，不表示真实 Raft、ReadIndex 或成员管理路径已经实现。

本决策取代 [ADR-017](./ADR-017-openraft-skeleton.md) 中 D=TxnCommand、R=Option<TxnOutcome> 的类型选择；其余骨架约束保持不变。原骨架 spec 和验收记录描述当时的交付，不代表本决策已实现。

## 日期

2026-09-15

## 上下文

一个 member 承载多个 Region 的副本，每个 Region 是独立 Raft 组。在同一集群内，定位某个 Peer 需要 `(member_id, region_id)`，但单个 OpenRaft 实例仅管理一个组中的本地副本，不需要把整个集群的路由身份编码进 NodeId。

当前 D=TxnCommand 只覆盖事务，无法作为未来 Lease、Compact 等状态变更的统一载荷。项目已有 PeerCommand/PeerOutcome；另外定义复制命令和结果枚举会增加重复变体及转换维护。复用现有类型意味着读取变体也在 D 的类型空间内，需要由提案前分派保证读取不进入日志。

## 决定

### 1. NodeId 保持 u64，语义为 member_id

- `NodeId = u64`，标识单个 Raft 组中的成员，语义为 member_id。
- 同一 member_id 可以出现在多个 Region 的 Raft 实例中，不冲突；同一 member 上同一 Region 只有一个本地 Peer。
- NetworkFactory 持有所属 Region 的 region_id；创建目标 Network 时，结合目标 member_id 形成完整组内通信上下文。
- 网络消息携带集群、目标 member 和 Region 身份，经 Router 路由、Peer 校验后进入对应 Raft 实例；不绕过 ADR-016 的消息路径。
- 每组网络适配器复用节点级共享传输能力，不各自创建连接池。共享存储中的日志、vote、committed 和快照同样必须按 Region 隔离。

### 2. D/R 复用现有命令与结果

目标类型配置为：

```rust
D = crate::command::PeerCommand,
R = crate::command::PeerOutcome,
NodeId = u64,
Node = openraft::BasicNode,
Entry = openraft::Entry<TypeConfig>,
```

D 是请求命令，R 是应用结果，不将请求类型 PeerCommand 同时用作响应类型。

- 普通业务日志直接返回对应的 PeerOutcome 业务变体，不使用外层 Option。
- PeerOutcome 增加 `None` 变体表达 Blank/Membership 控制日志没有业务结果；不表示错误或丢弃响应，业务日志不得用它代替应有的结果。OpenRaft 的 apply 对每条日志均返回一个 R。
- 不新增 ReplicatedCommand、ApplyOutcome 等平行枚举，也不在本轮新增结果错误包装。
- PeerCommand 暂时不动；PeerOutcome 的目标设计仅补充上述控制日志结果变体，本轮不修改源码。后续实现 Lease、Compact 时再加入对应命令和结果，不提前建立占位变体。
- TxnCommand/TxnOutcome 继续作为事务专用载荷与结果，由 PeerCommand/PeerOutcome 包装；ADR-018 的事务结果自包含设计不变。

### 3. Range 在提案前消费，不追加日志

`PeerCommand::Range(RangeCommand)` 虽属于 D 的 Rust 类型空间，但不允许作为普通日志提交给 `client_write`。

Peer 在提案前分派并消费 Range，走 ReadIndex 线性读路径：取得安全读取位置，等待本地状态机应用到该位置，再读取状态机快照。ReadIndex 是读取屏障语义，不意味着给每次读取追加业务日志；具体 OpenRaft API 适配在读路径实现时确定。

```text
PeerCommand
  ├─ Range → ReadIndex + 等待应用进度 + 快照读取
  └─ 当前 Txn / 未来可复制写命令 → client_write(command)
```

本决策主动接受运行时分派约束，而不通过第二套命令类型静态排除 Range，以减少两套枚举及转换的维护开销。后续实现必须保证提案入口没有绕过该分派的路径。

### 4. 成员配置变更使用 OpenRaft API

不把成员配置变更作为 PeerCommand 的普通业务载荷提交，也不自定义 Entry 来承载配置协议。

- `initialize` 用于新组首次初始化，不用于向已有组日常添加成员。
- 向已有组添加副本：先让目标 member 上的对应 Region Peer 可达，再由该组 leader 调用 `add_learner` 建立复制，达到可晋升条件后调用 `change_membership`。
- 加入已有组的新副本不得自行初始化成另一个独立组。
- `change_membership` 负责配置转换，OpenRaft 生成并复制 `EntryPayload::Membership`；不手工构造 joint/uniform 日志。
- 状态机负责应用 Membership、更新已应用 membership 和 last-applied，并纳入快照；不在 apply 中反向调用成员变更 API，不因此增加 MVCC revision。
- 添加服务 member 与添加某个 Region 的副本是不同操作；成员变更按 Region 进行，不自动影响该 member 上的其他组。
- 等待 learner 追赶或配置提交不得阻塞处理 Raft RPC 的 Peer 消息循环；具体管理入口与派发实现不在本轮展开。

### 5. 保留上游 Node 与 Entry

- Node 保留 BasicNode，表示成员元数据，而非 Raft 实例或 Region 身份。地址权威来源与节点级目录的具体设计留待网络模块确定，本轮不改为自定义 Node 或 EmptyNode。
- Entry 保留上游默认结构，区分 Blank、Normal(PeerCommand)、Membership。Region 路由由实例上下文和信封承载，不加入每条业务命令或自定义日志结构。

## 考虑的替代方案

- **NodeId=(member_id, region_id)**：不采用。组上下文已由每组实例和 NetworkFactory 持有，组合 NodeId 不能替代 Router 路由。
- **单独维护 ReplicatedCommand/ApplyOutcome**：不采用。虽可在类型层排除 Range，但当前重复枚举与转换成本不值得；由提案前分派保证边界。
- **R 使用 Option 包装 PeerOutcome**：不采用。无业务结果由 PeerOutcome::None 直接表达，避免两层枚举。
- **所有 PeerCommand 都追加日志**：不采用。Range 使用 ReadIndex，无须业务日志。
- **继续只用 TxnCommand/TxnOutcome**：不采用。无法自然覆盖后续 Lease、Compact 等业务状态变更。
- **普通业务 AddMember 命令或自定义 Membership Entry**：不采用。OpenRaft 已提供成员管理 API 和配置日志语义，不建立第二套共识来源。

## 后果

- 类型集合不等于复制操作集合；Peer 的提案前分派成为必须维护的不变量。
- NodeId 保持简单，Multi-Raft 隔离责任明确落在每组实例、网络上下文、Router 和存储命名空间。
- 当前仅改变目标设计；源码类型切换、ReadIndex、NetworkFactory 字段和成员管理运行路径均不在本次文档交付中实施。
- Lease/Compact 的命令变体、状态机语义和跨 Region 作用域在对应功能实现时确定；本决策不承诺跨组事务、全局 revision 或跨组租约原子撤销。

## 来源与关联

- [ADR-014：节点级共享资源边界](./ADR-014-node-storage-boundary.md)
- [ADR-016：Peer 邮箱与 Router](./ADR-016-peer-mailbox-model.md)
- [ADR-017：原始编译骨架](./ADR-017-openraft-skeleton.md)
- [ADR-018：事务结果自包含响应分类](./ADR-018-txn-result-response-classification.md)
- [OpenRaft 0.9.25 Node 类型](https://github.com/databendlabs/openraft/blob/v0.9.25/openraft/src/node.rs)
- [OpenRaft 0.9.25 NetworkFactory](https://github.com/databendlabs/openraft/blob/v0.9.25/openraft/src/network/factory.rs)
- [OpenRaft 0.9.25 成员变更 API](https://github.com/databendlabs/openraft/blob/v0.9.25/openraft/src/raft/impl_raft_blocking_write.rs)
