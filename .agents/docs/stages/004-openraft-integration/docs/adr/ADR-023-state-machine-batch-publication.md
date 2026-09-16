# ADR-023：状态机批次应用、发布与元数据所有权

## 状态

已接受。仅记录讨论结论，不修改源码，不表示 Raft 状态机、元数据恢复或快照已经实现。2026-09-16 补记：批次发布与四元组同源已随 StateMachine 轮实现；raft 层直接持有 MVCC `State` 的实现选择由 [ADR-027](./ADR-027-error-mvcc-boundary-convergence.md) §3 取代为 opaque `MvccView`。

## 日期

2026-09-15

## 上下文

现有 MvccStateMachine 可作为 RaftStateMachine 的业务执行部分，但当前每条事务执行后仅在 revision 变化时发布快照，无法同时表达 Raft 日志应用进度与批次发布。

需要分离事务执行和不可变状态发布，并明确共识协议状态、应用状态、Region 存储与快照构建的职责。最初提出失败事务也推进 revision，是为了表达应用进度；讨论后采用独立的 last-applied 与发布边界，保持既有 etcd MVCC revision 语义，不将两者混为一谈。

## 决定

### 1. 按 apply 批次发布，不按 append 批次发布

复用 MvccStateMachine 作为独占业务 writer，分离事务应用和发布动作。由外层 RaftStateMachine 控制一次 apply 批次的发布：

```text
RaftStateMachine::apply(entries)
  → 按日志顺序逐条执行
  → 保存每条日志对应的结果
  → 更新最终 last-applied 与已应用 membership
  → 原子发布一次完整不可变视图
  → 返回各条日志的结果
```

- append 是日志持久化入口，apply 是已提交日志的状态机入口，两种批次不保证一一对应。
- 批次内后续事务必须看到前序事务已产生的修改，不能全部读取批次起点快照。
- 每条事务结果保留其执行时的 revision，不改成批次末的 revision；结果与输入日志顺序对应。
- 发布在 apply 成功返回前完成，避免写回执已返回而 Reader 仍看不到对应状态。
- 批次发布是可见性边界，不把多个事务变成一个业务事务，也不额外承诺批次事务回滚。
- 不为每条日志发布一次，不因业务 revision 未变化而跳过整个批次的应用状态发布。

### 2. revision 与日志应用位置分离

| 状态 | 推进条件 |
|---|---|
| MVCC revision | 业务键空间发生修改 |
| last-applied | 每条日志完成应用 |
| 不可变应用视图 | 非空 apply 批次完成 |

- CAS 比较失败且无写入、空删除不推进 MVCC revision，但对应日志仍推进 last-applied。
- Blank、Membership 不推进 MVCC revision；Membership 更新已应用配置。
- 不采用“失败也推进 MVCC revision”的提议，不改变现有 etcd 对齐语义。
- 不使用 MVCC revision 充当日志位置，也不使用它作为是否发布应用状态的唯一条件。
- Range 的 ReadIndex 等待必须覆盖实际读取视图的应用位置，不能等待了另一份进度再读取尚未发布的状态。

### 3. 原子发布业务视图与应用元数据

一次发布必须提供同一应用点上的：

```text
不可变 MVCC 数据视图
MVCC revision
last_applied_log_id
已应用 membership
```

不能分别读取业务状态与 Raft metrics 后拼接。可由 Raft 状态机层组合 MVCC 视图与 Raft 应用元数据，不强制把 OpenRaft 类型放入 MVCC 模块；具体结构在实现规格中确定。

### 4. 不维护第二份 Raft soft/hard state

| 状态 | 权威所有者 |
|---|---|
| 当前角色、leader 等 soft state | OpenRaft |
| Vote、Committed | OpenRaft 驱动日志存储接口更新 |
| last-applied、已应用 membership | RaftStateMachine |
| 业务状态、MVCC revision | MvccStateMachine |
| 持久快照制品与恢复元数据 | 状态机与节点级快照设施按职责管理 |

状态机不复制维护另一份可变 soft/hard state，不直接修改 Vote 或 Committed。committed 与 applied、有效 membership 与已应用 membership 可以暂时不同，这是流水线的正常状态，不应聚合成一个同步变化的对象。

### 5. membership 属于 meta 元数据，但不等同 RegionMeta

- 已应用 membership 归 meta CF，保存完整配置及其对应日志位置；不能退化为普通成员 ID 列表，必须保留 learner、joint configuration 等语义。
- RegionMeta 可以包含业务范围、路由或本地副本信息，不替代 OpenRaft 的已应用 membership。
- 持久化位置与读取恢复策略必须保持一致：不能将最新持久 membership、旧快照数据和不匹配的 last-applied 任意拼接为恢复视图。
- 内存状态机继续遵循 ADR-021/022 的持久快照加日志重放约束。单独持久化应用元数据不代表业务数据已持久化，也不授权跳过必要日志。
- membership 记录的具体编码及与快照发布的持久化顺序在实现规格中确定，本轮不引入未经定义的恢复流程。

### 6. 存储命名体现职责，访问权不改变写入所有权

Wal 已承担日志及 Vote、Committed、LastPurged 元数据，名称容易与 RocksDB 自身 WAL 混淆。后续实现按职责命名：

- 仅承担 RaftLogStorage 适配的角色称为 RaftLogStore。
- 覆盖整个 Region 的日志及元数据访问设施称为 RegionStorage，持有 region_id 和共享 RocksDb 句柄。
- RaftStateMachine 使用 Region 存储访问能力处理自己拥有的元数据，不因此拥有 Vote、Committed 的修改权。

逻辑边界为：

```text
共享 RocksDb
  ↑ RegionStorage：Region 编码与存储访问
      ├─ RaftLogStore 角色：Vote / Committed / Entry / LastPurged
      └─ RaftStateMachine：应用状态、已应用配置及快照相关状态
```

这是职责划分，不要求立即增加两个结构体或通用存储 trait。可以由 RegionStorage 同时实现 RaftLogStorage；是否分离适配结构在实现规格中确定。此次不执行文件或符号重命名，历史 ADR 中 Wal 指原骨架名称。

### 7. 状态机提供快照构建能力，不必持有活动 Builder

RaftStateMachine 持有一致视图获取能力和节点级快照设施句柄，在 get_snapshot_builder 时创建 Builder。Builder 固定一个视图后独立构建，不长期借用业务 writer，不阻塞后续 apply。

不要求状态机长期保存一个可变 SnapshotBuilder 或活动构建任务。具体快照实现仍按 ADR-022 后置于 log、net、state_machine。

## 考虑的替代方案

- **每条事务自动发布**：不采用。发布边界由外层 apply 批次统一控制，减少重复发布并纳入控制日志进度。
- **按 append 批次发布**：不采用。持久化、提交与应用批次不一一对应。
- **失败事务增加 MVCC revision**：不采用。应用进度由 last-applied 表达，避免改变既有业务语义。
- **状态机复制持有 soft/hard state**：不采用。形成第二套权威状态，掩盖 committed/applied 的正常差异。
- **以 RegionMeta 成员列表代替 membership**：不采用。无法完整表达 OpenRaft 配置与日志位置语义。
- **状态机直接共享并任意修改全部日志元数据**：不采用。共享存储能力不等于共享修改所有权。

## 后果

- 业务执行与状态发布解耦；批次内顺序执行，批次末一次可见性发布。
- 后续实现需要同步调整 MvccStateMachine 的发布入口、Reader 的一致视图边界及 RaftStateMachine 的批次结果处理，而不是只删除一次 store 调用。
- 保持 MVCC revision 和客户端事务结果语义，新增 Raft 应用进度表达，不增加虚假的业务 revision。
- 本轮只记录设计；具体接口、存储适配结构、元数据编码和恢复协议随实施规格冻结。

## 关联

- [ADR-018：事务结果自包含响应分类](./ADR-018-txn-result-response-classification.md)
- [ADR-019：OpenRaft 身份与命令复用](./ADR-019-openraft-identity-command-reuse.md)
- [ADR-021：WAL 与 RocksDB](./ADR-021-wal-rocksdb-storage.md)
- [ADR-022：文件快照与实施顺序](./ADR-022-file-snapshot-implementation-order.md)
- [OpenRaft 0.9.25 状态机接口](https://github.com/databendlabs/openraft/blob/v0.9.25/openraft/src/storage/v2.rs)
