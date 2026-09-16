# ADR-025：fresh-start 启动语义、身份配置与存储装配

## 状态

已接受。本轮随 log 存储轮实现；不表示快照、恢复或 Raft 运行路径已接入。2026-09-16 [ADR-027](./ADR-027-error-mvcc-boundary-convergence.md) §5 补充：data/snap 路径重叠校验（类型化 ConfigError）与 StorageOpened 后失败的 "fresh directory consumed" 诊断。

## 日期

2026-09-15

## 上下文

log 存储轮需要打开真实 RocksDB 并写入 region 命名空间，`Raft::new` 需要 node_id（OpenRaft NodeId=member_id，ADR-019），而 config.toml 目前只有 listen_address（ADR-015 不预留无用途字段）。同时 StateMachine 尚未实现，本轮不存在恢复路径的消费者。

用户裁定（2026-09-15）：不考虑崩溃重启，只设计从零开始启动的服务；配置增加 data_dir、snap_dir、cluster_id、member_id、region_id；非空目录拒绝启动；身份必填非零；真实装配到 NodeStorage；本轮先完善框架，不写新测试。

## 决定

### 1. fresh-start 启动语义

- 每次启动即全新集群：打开（或创建）空存储、注册唯一 Region，无 pristine 检测、无 bootstrap 状态机、无恢复路径。
- `data_dir` 与 `snap_dir` 不存在则创建；**存在且非空则拒绝启动**（经 ServerError 由 bin panic），保留现场不自动清空。
- ADR-021/022 的恢复链约束（purge 不破坏恢复链、快照发布顺序）在本轮没有适用对象；Wal 层 purge/truncate 按裸存储语义实现，生产防护随快照轮重新评估。

### 2. 配置五字段与身份语义

`config.toml` 新增（示例见 `server/config/config.toml`）：

```toml
listen_address = "127.0.0.1:2379"
data_dir = "data"
snap_dir = "snapshots"
cluster_id = 1
member_id = 1
region_id = 1
```

- `data_dir`/`snap_dir`：必填路径，相对进程工作目录解析；`snap_dir` 本轮仅创建目录，快照制品随快照轮落地。
- `cluster_id`/`member_id`/`region_id`：必填且非零；此外 `region_id` 必须小于 `u64::MAX`，保证 Region 日志范围存在半开上界。公开 ServerConfig 与二进制配置走同一校验。
- `ServerConfig` 公开形状为七字段；`Server::bind` 在任何目录创建前完成只读配置/fresh 校验并预留监听地址。

### 3. 装配边界

```text
Server::bind(config)
  → 身份与目录 fresh 只读校验
  → TcpSocket::bind 预留地址（尚未 listen）
  → NodeStorage::new(StorageConfig)
      → 再校验并创建 fresh 目录
      → RocksDb::open(data_dir)
      → RaftLogStore::new(region_id, Arc<RocksDb>)
      → Raft::new + initialize
      → NodeStorage 持 GlobalCtx；Router 注册唯一 Peer
  → TcpSocket::listen
```

- 端口占用必须在目录创建和 RocksDB 写入前失败；释放端口后允许使用原配置和原空路径重试。
- 延后 `listen`，避免存储/Raft 尚未装配完成时 TCP 探针观察到假就绪。
- RocksDB 打开是同步阻塞调用，发生在启动路径，不进入请求热路径；RaftLogStore 所有权随后移入 Raft。

### 4. Wal 更名 RaftLogStore

落实 ADR-023 §6 命名：仅承担 RaftLogStorage 适配的角色称 RaftLogStore。文件 `raft/wal.rs` → `raft/log_store.rs`，类型 `Wal` → `RaftLogStore`，持 `region_id` 与共享 `Arc<RocksDb>`。RegionStorage（组合日志与状态机元数据的 Region 级访问设施）是否分离，随 StateMachine 轮确定。

### 5. Router 接线与 region_id=0 语义

- Router 注册 Peer 的表 key 从硬编码 0 改为 `config.region_id`。
- `CommandMeta.region_id = 0`（未指定）由 Router 解析为唯一已注册 Region，并在构造 Proposal 前把 route.region_id 填充为实际值——Peer 侧校验保持单一语义（精确匹配，否则 RegionMismatch）。
- 非零且不匹配的 region_id 查表 miss → `PeerError::Unavailable`；定向路由的完整错误语义仍属 ADR-013 后续范围。

### 6. 同步直调，不加执行环境

- openraft v0.9.25 对同一 RaftLogStorage 实例的调用在内部单一协程定序（用户核实确认），写顺序由调用方保证。
- RaftLogStorage/RaftLogReader 方法体内**直接同步调用** rust-rocksdb API：不 spawn_blocking、不建 per-Region 通道或存储队列（ADR-021 §7 留下的调度问题以此关闭）。
- 已知代价：RocksDB 慢操作会阻塞该协程所在 worker 线程；单节点规模接受，性能立项时再评估。

## 考虑的替代方案

- **自动清空非空目录**：不采用。误指目录等于删数据，违背 fail-closed。
- **复用旧目录续写**：不采用。与内存状态机从零开始不一致，等于静默丢数据。
- **身份默认 1 可省略**：不采用。与 ADR-015"无隐式默认值"风格冲突，且 0/缺省歧义。
- **只实现不装配**：不采用。五个新配置字段与目录检查将无真实消费者，无法被 smoke 观察。
- **spawn_blocking 包装存储调用**：不采用。调用点已串行，包装只增加开销与复杂度。
- **先 `TcpListener::bind` 再装配**：不采用。它虽然能先发现端口冲突，但 bind 已执行 listen，会在服务未就绪时暴露可连接 socket；采用 `TcpSocket::bind` 与 `listen` 分离。

## 后果

- `tests/server.rs` 与 service 单测使用唯一临时目录和非零身份；启动回归覆盖端口占用不产生目录副作用、释放端口后原配置可启动，以及最大 Region 身份在副作用前拒绝。
- 启动参数/配置问题归 `ServerError::InvalidArgument`，socket/目录/RocksDB 归带 context 的 `Io`；Raft 配置和初始化归 `Internal` 并保留原始 source。完整五类错误边界见 ADR-026。
- 已成功初始化的 fresh-start 服务仍不支持复用旧目录重启；但监听地址冲突发生在初始化之前，不得消耗 fresh 目录。

## 关联

- [ADR-013：协议路由元数据](./ADR-013-proto-routing-metadata.md)（0=未指定语义）
- [ADR-014：节点级共享资源边界](./ADR-014-node-storage-boundary.md)
- [ADR-015：静态 TOML 配置](./ADR-015-static-toml-config.md)（字段扩展）
- [ADR-021：WAL 与 RocksDB](./ADR-021-wal-rocksdb-storage.md)（CF、key、WriteBatch、sync 语义）
- [ADR-023：状态机批次发布](./ADR-023-state-machine-batch-publication.md)（RaftLogStore 命名来源）
- [ADR-024：serde 与 bincode 编码](./ADR-024-serde-bincode-log-encoding.md)
