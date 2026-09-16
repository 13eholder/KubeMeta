# ADR-022：采用文件快照并后置实现

## 状态
已接受。仅记录设计与实施依赖，不修改代码，不表示快照构建、持久化、传输或恢复已经实现。2026-09-15 用户裁定：单 voter 下网络零调用已经 v0.9.25 源码核实（`spawn_parallel_vote_requests` 与 `rebuild_replication_streams` 均排除 self），Network 不再独立成轮，以"诚实网络错误"的最小实现（RPC 方法返回 `RPCError::Network`，不假成功、不 panic）作为 StateMachine 轮的装配前置件；实施次序收敛为 RocksDb/RaftLogStore（已完成）→ StateMachine（含网络最小实现）→ Snapshot。

## 日期

2026-09-15

## 上下文

当前业务状态机使用内存 MVCC，Raft 日志持久化由 Wal 负责。快照既用于本机重启恢复，也用于落后或新加入副本的状态追赶，不能只把它视为一次网络传输。

OpenRaft 0.9.25 同时支持文件式 SnapshotData 和 generic-snapshot-data。文件模式不要求把整个状态序列化进内存：可以增量编码到文件，再分块读取并传输。直接从内存视图边编码边发送可以提前开始传输，但仍需另外解决本机持久恢复基线及日志清理边界。

用户决定采用文件快照，并在 log、net、state_machine 实现之后再实现 snapshot，避免在基础语义尚未明确时提前冻结快照协议。

## 决定

### 1. 采用文件快照

- 保留 `SnapshotData = tokio::fs::File`。
- 不为本轮设计启用 `generic-snapshot-data`，不切换为直接传输内存视图的自定义快照类型。
- 从固定的不可变状态视图增量编码文件，不要求全量数据驻留一个 Vec。
- 完整、持久发布的快照制品用于本机恢复，也可供落后或新加入副本传输与安装，减少从头重放日志的成本。
- 本机恢复从持久快照开始，随后重放后续已提交日志。具体性能收益在实现后测量，不以设计代替验证。

### 2. 构建、存储与传输分离

- SnapshotBuilder 获取并固定一个一致的应用视图，负责构建快照，不负责对端通信。
- 节点级快照设施负责文件存储与资源生命周期，遵循 ADR-014 的共享资源边界。
- Network 负责分块读取文件、传输和安装回执；消息路径继续遵循 ADR-016，不绕过 Router/Peer。
- 当前 OpenRaft 文件模式已有分块传输能力；文件快照不等于一次性发送全部数据。具体网络协议随 net/snapshot 接入确定，不在本文额外承诺自定义流式 RPC。

### 3. 固定一致的快照点

快照数据及元数据必须对应同一个应用点：

```text
不可变业务状态
MVCC revision
last_applied_log_id
已应用 membership
```

- Builder 可以持有 MvccReader 或对应的一致视图获取能力，但开始一次构建后必须固定一个视图，不能遍历过程中反复加载最新状态。
- 不能先读取 MVCC 数据，再独立读取 Raft metrics 拼接 last-applied，避免数据与恢复起点跨版本。
- 当前 MvccReader 仅发布业务状态与 revision，尚不构成完整 Raft 快照来源；状态机实现时必须建立一致的应用元数据边界。
- CAS 失败、空删除、Blank、Membership 也推进日志应用位置，即使业务 revision 不变。membership 必须随应用与快照正确保存。
- 发布机制的模块位置与具体类型在 state_machine 规格中确定，不在本文强制把 Raft 类型放进 MVCC 模块。

### 4. 持久恢复基线约束日志清理

- 文件完整写入并持久发布后，才能被认定为可用于本机恢复的快照。
- 快照清单、文件及应用元数据的持久发布顺序，在 snapshot 实现规格中定义并验证；临时文件或仅发送成功不能冒充持久恢复基线。
- purge 不得删除重建当前状态所需的唯一日志。snapshot 完成前，不开放依赖快照恢复的日志前缀清理；这不禁止先实现 Wal 的底层 purge 接口并验证其存储行为。
- 不把内存 last-applied 单独落盘后当作已持久化业务状态，不在重启时因此跳过必要日志。
- 接收端先完成临时快照接收、验证及所需持久化，再一致地安装业务状态和应用元数据；不能把半份快照混入正在服务的状态。

### 5. snapshot 后置于基础模块

实施次序按当前讨论为：

```text
RocksDb / Wal（log 与持久元数据）
    → Network
    → StateMachine
    → Snapshot 构建、持久发布、传输与安装
```

- 前置模块明确快照需要的应用位置、membership、状态视图和传输边界，但不提前实现快照文件管理。
- Network 和 StateMachine 的快照相关骨架保持阶段性未实现，待 snapshot 轮次完成端到端接入；不能把前置模块完成等同于整个 Raft 路径已经完备。
- snapshot 完成前，不声称新副本通过快照追赶、本机快照恢复或快照覆盖后的日志回收已经可用。
- 文件格式、校验、命名、保留策略、并发构建和安装细节留待 snapshot 规格，不提前增加占位实现。

## 考虑的替代方案

- **从内存视图直接边编码边发送**：不采用为当前路径。虽然能减少发送端中间文件等待，但需要额外协调本机持久快照和恢复边界，增加生命周期复杂度。
- **全量序列化到内存再发送**：不采用。文件可增量构建并分块读取，没有必要引入整份快照的额外内存副本。
- **先实现 snapshot，再补 log/net/state_machine**：不采用。应用视图、日志恢复和传输语义尚未落实，容易过早冻结错误边界。
- **仅传输成功就允许 purge**：不采用。远端收到快照不代表本机已有持久恢复基线。

## 后果

- 同一类持久文件制品服务于本机恢复和副本追赶，避免当前维护两套独立快照生命周期。
- 发送前需等待文件构建完成，接受额外文件写入与读取，以换取清晰的恢复、重试和资源管理边界。
- 不改变 ADR-017 的文件式 SnapshotData 选择；补充其理由和实施依赖，并延续 ADR-021 的恢复链约束。
- 本轮仅新增文档与 Stage 索引；源码、依赖、历史验收记录保持不变。

## 来源与关联

- [ADR-014：节点级共享资源](./ADR-014-node-storage-boundary.md)
- [ADR-016：Peer 邮箱与 Router](./ADR-016-peer-mailbox-model.md)
- [ADR-017：OpenRaft 骨架](./ADR-017-openraft-skeleton.md)
- [ADR-021：WAL 与 RocksDB](./ADR-021-wal-rocksdb-storage.md)
- [OpenRaft 0.9.25 快照构建接口](https://github.com/databendlabs/openraft/blob/v0.9.25/openraft/src/storage/mod.rs)
- [OpenRaft 0.9.25 SnapshotData 约束](https://github.com/databendlabs/openraft/blob/v0.9.25/openraft/src/type_config.rs)
- [OpenRaft 0.9.25 full_snapshot 与分块传输](https://github.com/databendlabs/openraft/blob/v0.9.25/openraft/src/network/network.rs)
