# ADR-031：唯一 StoreMeta 与 Region 副本归属

## 状态

已接受。依据为 2026-09-22 本会话用户明确裁定；接受范围仅限下列决定，不包含 ADR-032 的补充接口选择。修订 r1。

## 日期

2026-09-22。

## 上下文

现有 NodeStorage 保存唯一 region_id，GlobalCtx 只有 cluster_id/member_id，Service 缓存带 Region 的 StoreIdentity。共享 RocksDB 和 Router 注册表已经按 Region 隔离，但节点身份与单组装配仍耦合。

用户要求现在就建立完整节点元数据骨架，而非以暂不恢复为理由省略元数据模型。

## 决定

1. 唯一 StoreMeta 表达 cluster_id、store_id 及 Region ID 到 Region 描述的映射；Region 描述包含 KeyRange。
2. StoreMeta 置于 GlobalCtx，多个 Peer 通过共享上下文感知同一份元数据。不为各 Peer 克隆整份 StoreMeta。
3. Region 与 Raft group 一一对应；一个 Store 对同一 Region 至多承载一个副本。Region map 表示本 Store 承载集合，不代表集群完整路由表。
4. 长期按 Kubernetes 资源存储前缀分片。本轮固定启动一个暂时覆盖整个 Kubernetes 存储范围的 Region，不执行资源类型拆分。
5. 本轮仅启动装配、fresh-start；不做动态建删组、恢复、多节点通信或 Store 内 Peer 通信。
6. NodeStorage 负责集合装配，不给不同组建立节点级共识定序队列。

## 考虑的替代方案

- 仅保存单 Region ID：仍将部署数量耦合到节点身份，拒绝。
- 每个 Peer 复制完整元数据：制造多份权威，拒绝。
- 立即引入持久目录、epoch、调度和 Peer 消息总线：超出本轮需求，拒绝。

## 后果

- 后续通过 ADR-032 与 Spec 固定具体类型、范围及生命周期接口；本 ADR 不自行批准这些新增细节。
- 替代 ADR-030 中节点唯一业务 Region 与局部分配计数器的设计方向；保留精确 Region 路由、完成任务持 permit、读屏障与完整应用视图语义。
- 元数据模型完整不等于具备元数据持久化或 MVCC 恢复能力。

## 依据

- [架构总览](../../../../architecture/overview.md)。
- [既有调用流程决策](../../../005-single-node-raft-flow/docs/adr/ADR-030-async-flow-shape-and-router-registry.md)。
- 用户原话要点：“storeMeta只有一份，但是需要注入到GlobalCtx中供多个Peer感知”；“一个Store上只会有一个Region的唯一副本”；“暂时承载整个Kubernetes存储范围”。
