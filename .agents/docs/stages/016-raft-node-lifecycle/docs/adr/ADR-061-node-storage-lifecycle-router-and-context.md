# ADR-061：节点生命周期、Router 单注册表与 NodeContext 归属

## 状态

已接受（2026-10-21，实施前，Stage 16 设计审查；含 D7–D9 复审）。

## 日期

2026-10-21

## 上下文

当前 `server` 的生命周期和注册职责分散在多层：

- `bootstrap` 构造共享存储、NodeStorage、Peer 并推进创建、启动、登记；`Server::serve` 另行启动网络服务。
- `NodeStorage` 同时持有业务 Router 和独立 `raft_groups` 表；Peer 创建后先进入 Raft 表，启动成功后再进入 Router，形成两个查找视图和两套生命周期状态。
- `Peer::start` 从共享配置读取 `cluster.bootstrap`，而真实恢复分流需要结合 `storage.region_has_state`；启动方式既不是稳定拓扑，也没有明确的所有权。
- `GlobalCtx` 已把 `Config + StoreMeta` 放在同一个不可变 Arc 中，但名称暗示进程全局，类型位于 node 又迫使 peer 反向依赖 node。

系统不变量要求 Peer 身份在构造、start 返回和 Router 登记三个阶段核对；一个 Store 对同一 Region 只能有一个描述和已登记 Peer。Router 登记后的 Peer 必须对应不可变描述。当前多表设计使“复制可见”“业务 ready”和“正式登记”缺少单一状态源。

本 ADR 只收拢上下文归属、注册表和生命周期所有权，不改变 KV、TSO、MVCC、Raft 成员成形、日志/快照格式、deadline、permit、RevisionReject、OutcomeUnknown 或 AppliedView 语义。

## 决定

### D1：保留单一共享 NodeContext

- `context` 模块拥有 `NodeContext`、`StoreMeta`、`RegionMeta` 和 `PeerNode`。
- `NodeContext` 仍是一个 `Config + StoreMeta` 的不可变共享对象，以单 Arc 提供给 NodeStorage、Router 和 Peer。
- 将现有 `GlobalCtx` 更名为 `NodeContext` 并移入 `context`，消除 `peer → node` 的回边；不拆成两个 Arc，不建立第二层 Wrapper、ContextHandle 或 TopologyManager。
- `NodeContext` 不包含启动方式、Peer 表、TaskSet 或生命周期方法。启动方式不进入不可变拓扑。

### D2：Router 是唯一 Peer 注册表

- Router 内部使用唯一 `PeerState { peer, ready }` 表，同时支持复制查找和业务查找。
- `stage` 在 Peer 构造后核对静态描述、本地 peer_id、Store 归属和成员描述有效性；确认 Region 唯一后以 `ready=false` 发布复制视图。成形前不要求运行时 membership 已等于目标映射。
- `register` 在 Peer.start 返回后核对实际完整 membership（peer、Store、通告地址），再发布业务 ready。`ready=false` 的 Peer 可以处理 vote/append/install_snapshot，但业务 txn/range 必须要求 ready 且 epoch 匹配。
- NodeStorage 不再持有 PeerEntry、Peer map 或独立 `raft_groups`。Peer 内含 RaftGroup，不重复登记组句柄。

### D3：对象拥有自己的构造与生命周期

- `Server::bind` 是构造，只保留两个 socket；`Server::run` 覆盖启动、监督、停止和错误报告。
- `NodeStorage::new` 只建立资源、NodeContext 引用、Router 和 TaskSet，不创建 Peer。
- `NodeStorage::start(plan)` 是 Peer 集合的唯一启动入口；`NodeStorage::stop` 是唯一聚合停止入口。
- `Peer::new` 构造 Peer 与 RaftGroup；`Peer::start(mode, deadline)` 执行本组成形；`Peer::stop` 停止自己的 RaftGroup。Peer 不拥有节点或其他 Peer 的停止权。
- `PeerStartMode` 只属于启动计划与 `Peer::start` 调用帧，不进入 NodeContext，也不保存为 Peer 长期字段。
- `bootstrap` 是无状态构造函数层：发现、准备 NodeContext/共享存储、构造 NodeStorage 和启动计划，不启动 Peer、不操作 Raft、不拥有停止流程。

### D4：两阶段 Node.start

1. 校验启动计划恰好覆盖 StoreMeta 的全部 Region。
2. 为每个 Region 创建 RaftGroup 和 Peer，经 Router.stage 以 ready=false 登记全部 Peer，使所有组在成形前可接收复制。
3. 按 Region 顺序逐组调用 `Peer::start(mode, deadline)`；每组使用独立绝对期限。
4. start 返回并通过实际 membership 核对后，Router.register 发布业务 ready；全部 Peer ready 后才开放 client 门禁。
5. 启动失败由 `Server::run` 对已接管的 NodeStorage 执行共同停止；已创建组全部进入聚合收尾。

### D5：停止、故障与错误边界保持

- 停止顺序为：关闭业务与心跳及 client；NodeStorage 置 stopping；全部 Peer.close；逐组 Peer.stop 并检查可观察 core 停止原因；等待节点 TaskSet 稳定归零；停止 peer listener 并等待其退出；最后清空 Router 登记。
- 固定 Store 心跳 tick 在网络等待前检查全部已创建组；stopping 只豁免预期 `Fatal::Stopped`，不屏蔽其他 fatal。
- 库内部使用类型化错误并保留 source；公开 `BindError`/`RunError` 为不透明错误；`anyhow` 只存在于二进制最终报告出口。
- PeerExecution 仍是 peer 内部实现；请求只做 admission/入队/等待，写驱动后台提案，StateMachine 应用已提交日志，读驱动后台屏障与扫描；禁止每请求裸 spawn。TaskSet 按 D7 建立统一纳管与停止合同。

### D6：最小能力出口

- crate 根只导出 Config、CONFIG_FILE、ConfigLoadError、Server、BindError、RunError。
- NodeStorage 的 `start/stop`、Router、TaskSet、TSO、SharedStorage、SnapshotManager、Peer、RaftGroup 不作为公共能力导出。
- server::raft 只经 NodeStorage 的 vote/append_entries/install_snapshot 窄入口处理复制，不取得 RaftGroup 或 raw OpenRaft。

### D7：新增节点级 TaskSet 管理数据面任务

- 新增 `server/src/tasks.rs`，由 NodeStorage 持有一个节点级 TaskSet，并在 Peer/PeerExecution 构造时注入共享句柄。
- TaskSet 只纳管四类数据任务：写队列驱动、写回执完成、读队列驱动、读批次；心跳、peer listener 和 client 服务仍由 Server 监督，不并入。
- `spawn` 登记任务并可唤醒空集消费者；`next_completed` 在运行期消费真实任务结果；`wait` 在外部生产者关闭后等待稳定空集。任何时刻只有一个结果消费者，run 切换 stop 时先清除空集 waiter 再交接。
- 父任务先登记，子任务在父任务完成前登记；关闭外部生产者后仍允许已接纳父任务登记所需子任务。锁顺序固定为接纳门禁 → 读写队列 → TaskSet，标准锁 guard 不跨 await。
- 任务 panic 恢复 unwind；非预期取消作为类型化运行错误。正常停止不使用 `abort_all`，不提前释放 permit，不把取消等待当作任务终结。

### D8：PeerStartMode 与本地启动事实

- `PeerStartMode { Initialize, Join }` 定义在 peer 模块，只作为 `Peer::start(mode, deadline)` 参数；NodeContext、RegionMeta 和 Peer 字段均不保存。
- bootstrap 依据 `config.cluster.bootstrap` 与本地持久化事实构造 `BTreeMap<u64, PeerStartMode>`。`config.cluster.bootstrap && !has_local_state(region_id)` 选择 Initialize，否则选择 Join。
- `SharedStorage` 增加窄查询 `region_has_state`，只回答该 Region 是否存在需要恢复的持久化 Raft 状态；查询失败保留来源并进入启动错误。查询不返回 mode，不暴露日志内部类型。
- NodeStorage.start 只消费计划，不自行选择 mode；NodeStorage 不提供 `region_has_state`。

### D9：RaftGroup 去掉生产 raw OpenRaft 能力

- `RaftGroup` 保持私有字段和同源 ViewReader 配对，删除生产 `raft() -> &RaftNode`。
- 窄接口至少覆盖：Peer 身份/心跳所需 metrics 快照；PeerExecution 的 `client_write_ff` 提案 admission；入站 vote/append_entries/install_snapshot；运行期健康与关闭后最终核对共用的可观察停止原因；组停止。
- bootstrap/join 成形函数仍归 raft 模块并可使用组内私有能力；Peer 只调用这些 raft 函数，不取得 raw Raft。
- 测试确需 raw 能力时，仅提供 `cfg(test)` 测试入口；生产调用方不得通过测试旁路获得 OpenRaft。

## 与既有 ADR 的关系

- **ADR-038**：D1 的 RaftGroup 与同源 ViewReader 配对继续有效，D5 的存储/错误边界继续有效；D2 的 create_peer→start→add_peer 分步调用、D3 的 bootstrap Region task 编排、D4 的 crate 根 `start`/`Server::serve` 生命周期由本 ADR 取代。
- **ADR-032**：StoreMeta/Region 描述唯一性和单 Store 单副本原则继续有效；D2 中由 node bootstrap 直接创建/登记 Peer、Server 仅网络的边界，由 NodeStorage.start 和构造函数分层取代。
- **ADR-033**：管理对象空集合构造、资源创建与启动/登记分离、失败不得覆盖或销毁旧实例的原则继续有效，NodeStorage::new 仍不创建 Peer，Peer::new 与 Peer::start 仍分离；由 node 模块根向调用方暴露 create/add 分步管理 API、并由调用方负责未登记资源的接口要求由本 ADR 取代。NodeStorage.start 在自己的调用帧内创建 Peer，经 Router.stage 立即接管，启动失败由 NodeStorage.stop 统一收尾；stage 后资源由 Router 持有并纳入聚合停止。
- **ADR-034**：单次解析、Config 与 StoreMeta 放入同一 Arc、组件不缓存配置副本的原则继续有效；本 ADR 只更名并迁移上下文类型，不拆分配置。
- **ADR-030**：Router 作为 Region 注册表和直接派发的决定继续有效；`PeerState` 的 ready 阶段及复制视图由本 ADR 扩展，邮箱/出站管道删除结论不变。

## 考虑的替代方案

### 拆分 Config 与 StoreMeta 为两个 Arc

优点：消费者依赖更窄。

拒绝原因：两者同生命周期、同不可变发布点；拆分会增加一次分配、额外 Arc clone 和更多构造参数，当前没有正确性或安全收益。

### 保留 NodeStorage PeerEntry 与 Router 双表

优点：复制与业务登记可在不同阶段独立演进。

拒绝原因：两套状态需要额外同步和收尾；同一 Region 的可见性会出现两个事实源，违背单注册表目标。

### Peer 保存 PeerStartMode

优点：Node.start 不必把 mode 传给 Peer。

拒绝原因：mode 只在一次 start 中有效；长期保存会形成启动后的无效状态，并使重试/复用语义模糊。

### 由 bootstrap 直接启动 Peer

优点：启动逻辑集中在一个函数。

拒绝原因：NodeStorage 尚未接管活动 Peer 时会产生所有权空窗；Peer 生命周期被上移到装配层，失败时难以统一停止。

### 保留 NodeStorage 无 start，由 bootstrap 循环启动

优点：改动最小。

拒绝原因：NodeStorage 作为 Peer 集合所有者却没有自身生命周期；启动顺序和错误收尾分散在 bootstrap 与 Server。两阶段登记也难以在单一位置维护。

## 后果

- 新增 `server/src/context.rs`；NodeContext/StoreMeta/RegionMeta/PeerNode 从 node 迁出，peer 反向依赖消除。
- 新增 `server/src/tasks.rs`；NodeStorage 持有 TaskSet，PeerExecution 的四类数据任务纳入统一登记和停止归零。
- NodeStorage 删除 PeerEntry、Peer map 和 raft_groups；Router 扩展 ready 阶段和复制查找。
- bootstrap 返回 NodeStorage 与启动计划；Server::run 在活动 Peer 前取得所有权并调用 NodeStorage.start。
- `SharedStorage` 增加 `region_has_state` 窄查询；PeerStartMode 由 bootstrap 计划构造并只在 Peer.start 调用帧中消费。
- RaftGroup 删除生产 raw getter，新增 metrics/client_write_ff/复制 RPC/停止窄接口；测试 raw 能力仅限 cfg(test)。
- Peer 保留 new/start/stop，start 的 mode 仅作为参数；PeerExecution 和 TaskSet 的后台数据面保持内部。
- 不改变协议、持久化格式、成员成形算法或现有错误分类；不新增依赖、注释或兼容包装。
- 设计与验收见 [Spec](../../spec/raft-node-lifecycle-and-registry.md)。
