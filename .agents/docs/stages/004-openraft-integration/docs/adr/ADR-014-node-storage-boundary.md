# ADR-014：引入节点级 NodeStorage 并集成 Router

## 状态

已接受。本轮 NodeStorage 入口、内部 Router 与 Peer 生命周期装配已实现并验收；2026-09-16 ADR-027 实现节点级 `SharedStorage`（一节点一个 RocksDB，各 Region 的 RaftLogStore 从同一句柄创建），快照、网络、Watch 和 Region 管道扩展尚未实现。范围见 [实施规格](../../spec/adr-interface-integration.md)，证据见 [主代理验收](../../verify/adr-interface-integration.md)。不代表整个 OpenRaft 设计完成。2026-09-14 用户矫正设计：所有 Peer 的生命周期由 Router 承载，Node 不承载；本文已按矫正后设计更新。

## 日期

2026-09-14

## 上下文

面向 multi-raft，节点需要统一提供 KV、Watch、Lease、Maintenance 存储能力，并管理多个 Region（Peer）。仅承担请求转发的 Router 不足以表达节点的完整存储职责。

RocksDB、快照存储、网络连接、路由和 Watch 等功能或设施由同一节点内的多个 RaftGroup 共享，不应由每个 Peer 分别建设。需要明确节点级存储与 Region 级执行的所有权边界。

## 决定

### 1. 以 NodeStorage 作为存储入口，内部保留 Router

采用 `NodeStorage` 作为节点级存储层名称，将 Server 面向的存储入口从 Router 调整为 NodeStorage，形成 `Server → NodeStorage` 的装配关系。Router 不删除、不直接重命名为 NodeStorage，而是保留为 NodeStorage 内部的路由组件。

NodeStorage 是节点级存储入口，持有全局共享数据；Router 在其内部承载所有 Peer 的生命周期，并负责路由与分发——Node→Peer、Peer↔Peer 的通信一律由 Router 转发。两者是包含关系，而不是相互替代的实现；NodeStorage 也不只是 Router 的转发包装层。

- Server 负责监听、服务注册、装配及协调生命周期，持有节点级 NodeStorage。
- KV、Watch、Lease、Maintenance Service 作为协议适配层，共享同一个 NodeStorage；不直接管理 Peer、网络连接或 RegionMeta 缓存。
- NodeStorage 提供这些 Service 所需的存储接口，通过内部 Router 触达 Peer 完成本地分发或远端转发；不直接承载 Peer 生命周期。

`Server → NodeStorage` 表示节点级装配与所有权边界，不表示删除 Service。请求经过协议适配后进入 NodeStorage：

```text
Server
  ├─ NodeStorage：节点级存储实例
  └─ Service：协议适配，调用同一个 NodeStorage

NodeStorage：节点级存储入口，持有全局共享数据
  ├─ 共享资源与公共功能
  └─ Router：承载所有 Peer 的生命周期；Node→Peer、Peer↔Peer 通信一律由其转发
      └─ 本地 Region（Peer）
          └─ 借用共享能力，完成本组操作
```

### 2. 节点级共享功能和数据由 NodeStorage 持有或完成

| 共享能力 | NodeStorage 的职责 |
|---|---|
| RocksDB | 持有共享数据库实例及存储访问设施，不由每个 Peer 独立打开数据库 |
| 快照存储 | 统一管理快照存储设施、文件及其资源生命周期 |
| 网络 | 持有并管理网络连接，提供消息传输能力 |
| 路由 | 持有 Router，由其结合 RegionMeta 缓存和管道定位本地 Peer 或远端节点 |
| Watch | 完成节点级 Watch 公共功能与订阅管理，承接 Region 已应用的变更 |
| Peer 生命周期 | 不承载；内部 Router 承载所有 Peer 的生命周期与 Node→Peer、Peer↔Peer 通信转发 |

共享设施不意味着共享共识状态。不同 Region 的日志、Vote、Committed、状态机及快照内容仍保持逻辑隔离。

### 3. Region 级操作通过管道注入

NodeStorage 组织公共处理流程，具体 Region 级操作由对应 Peer 注入管道执行。

- 公共路由、消息传输和共享资源访问不下放给每个 Peer 重复实现。
- Peer 负责本组共识与状态机操作，校验本组执行条件，并产生本组执行结果。
- 本组日志和快照的语义由 Region 级操作完成，实际读写使用上层提供的存储能力。
- Watch 的公共管理位于 NodeStorage；Peer 将本组已应用变更交给上层处理，不自行建设另一套完整 Watch 服务。
- 并非所有操作都必须落入某个 Region；节点级共享资源操作由 NodeStorage 完成。

管道的具体类型、阶段及注入接口不在本 ADR 中固定，避免提前选择尚未讨论的实现机制。

### 4. Peer 借用上层能力，不重新建设设施

Peer 使用上层提供的存储、快照和消息传输等能力完成本组工作。例如，发送 Raft 消息时使用共享网络能力，而不是自行维护连接池。

这里的“借用”表示资源所有权与使用权分离，不限定为 Rust 的 `&`：具体实现可以使用共享句柄，但节点级设施的管理责任仍属于 NodeStorage。Peer 仅获得自身需要的能力，不要求把整个 NodeStorage 暴露给它。共享能力的注入载体是 NodeStorage 持有的 `GlobalCtx`：它保存权威的节点级 `cluster_id/member_id` 与 Peer 所需的窄句柄（当前还有 Router 出站 sender），Peer 只保留本组 `region_id` 并共享 `GlobalCtx`；新增共享设施加入 GlobalCtx，Peer 的获取方式不变，且 GlobalCtx 不持有子系统本体。

### 5. 路由遵循已确定的逐跳元数据语义

NodeStorage 内部的 Router 根据 RegionMeta 缓存选择目标；转发时将请求头的 `member_id` 更新为本跳目标节点，保持 `cluster_id`、`region_id` 和业务内容不变。目标节点仍需校验自身是否能够处理请求，缓存过期时返回内部错误。

协议细节沿用 [ADR-013](./ADR-013-proto-routing-metadata.md)，不在本 ADR 中新增错误码或重试策略。

## 考虑的替代方案

- **保留 Router 作为完整存储边界**：不采用；名称与职责只突出路由，不能准确表达共享资源所有权和完整存储能力。
- **MultiRaftStore**：不采用为类型名称；Multi-Raft 是内部架构，NodeStorage 更直接表达节点级资源和生命周期边界。
- **每个 Peer 自建存储、连接和 Watch 设施**：不采用；重复建设节点公共能力，使所有权和资源生命周期分散。
- **删除 Router 或直接将其重命名为 NodeStorage**：不采用；路由仍是独立职责，Router 应集成到 NodeStorage 内部，而不是消失或与节点级存储职责合并。

## 后果

- 后续迁移需要调整 Server 装配及 Service 调用点，使其面向 NodeStorage；保留 Router 并将其集成到 NodeStorage 内部，承担路由、通信转发与所有 Peer 的生命周期。迁移不是删除 Router，也不是单纯改名。
- Peer 聚焦本 Region 的状态和操作，复用节点级设施；共享资源的生命周期由 NodeStorage 统一管理，并覆盖使用它们的 Peer 和后台工作。
- NodeStorage 的接口边界覆盖 KV、Watch、Lease、Maintenance，但不表示本次立即实现所有业务，也不自动扩大当前阶段已经确定的实现范围。
- 本 ADR 在上述边界上收敛此前设计提案，不追改已封版 Stage 的历史记录。
- 初次记录本 ADR 时只保存讨论；2026-09-14 完成当前装配范围。当前只有 KvStore 消费存储入口，其余未实现 Service 保持原有行为，不加入无用的共享句柄或资源占位类型。
- 2026-09-14 用户矫正设计：所有 Peer 的生命周期由 Router 承载，Node 不承载；NodeStorage 收敛为节点级入口与全局共享数据持有者。代码对齐已于 actor 迁移轮完成（NodeStorage 仅持 GlobalCtx 与 Router）；显式关闭协议随后按用户指示整体移除，actor 随 channel 关闭退出，证据见 [actor 迁移验收](../../verify/peer-actor-pipeline.md) 与后续验收。
- 2026-09-14 用户核实后矫正错误边界：Node 对 Service 统一返回 `ServerError`（执行错误经 `ServerError::Peer` 包裹），Service 不再直接消费 PeerError；Router/Peer 内部保留 PeerError，证据见 [错误边界验收](../../verify/service-error-boundary.md)。
- 2026-09-16：NodeStorage 实际持有 `Arc<GlobalCtx>`，节点身份只在 GlobalCtx 保存一份；Peer 不再复制 `cluster_id/member_id`，响应上下文由共享节点身份、本组 Region 身份和对应日志 term 组合。共享 RocksDB、快照与网络设施的最终所有权仍待后续轮次完成。
