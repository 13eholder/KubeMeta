# ADR-028：可信配置解析、错误简化与 fail-fast

## 状态

已接受（2026-09-16）。

本文取代 ADR-027 中以下决定：类型化 `ConfigError`、生命周期 `ServerError` 四分类、`PeerError::InvariantViolation`、bootstrap-consumed/fail-closed 状态、路径多轮校验及符号链接重叠矩阵、固定 CF/Region 后继不变量返回普通错误。本文不取代 ADR-027 的 opaque `MvccView`、唯一 `ArcSwap` 发布点、请求结果确定性、节点共享存储边界以及一节点一个 RocksDB。

本文同时明确：当前为近期多 Region、节点网络与 dispatch 预留的资源必须保留，不得按 YAGNI 删除。

## 日期

2026-09-16

## 上下文

当前实现为启动配置、生命周期和内部不变量建立了过多可恢复错误类型与重复校验：

1. 配置结构定义在二进制中，公开 `ServerConfig` 又位于 `server.rs`，解析、运行时配置和校验职责分散。
2. `ConfigError` 将零身份、最大 Region、非 fresh 目录和路径重叠类型化，但生产调用方不会按变体恢复或重试；二进制对所有启动失败统一 panic。
3. `ServerError` 将启动失败分为 InvalidArgument、Io、Network、Internal，但当前调用方对四类错误没有不同处置。
4. `Server::bind`、`NodeStorage::new` 和 `prepare_fresh_dir` 重复校验同一配置与目录；多次 `read_dir` 不能真正关闭 TOCTOU，只增加复杂度。
5. command/outcome 错配、线性读屏障后视图落后、固定 RocksDB CF 缺失、非法 Region 后继和锁中毒属于系统不变量破坏，却被包装成普通错误继续运行。
6. Peer actor 由 Tokio detached task 承载；默认 unwind 时，task 内 panic 可能只结束该 task，进程继续以残缺状态运行。
7. `NodeStorage.storage`、`NodeStorage.ctx`、`GlobalCtx.router_sender`、`Router.outbound_rx` 和 `SharedStorage` 虽尚无完整消费者，但近期多 Region、节点网络和 dispatch 会直接使用，删除后很快需要重建并重新决定所有权边界。

目标是减少没有处置价值的错误类型和重复防御，同时保留已经确定、近期即将使用的资源所有权结构。

## 决定

### 1. `config.rs` 是配置的唯一解析边界

新增 `server/src/config.rs`，独占：

- 固定配置文件路径；
- 分层 TOML 反序列化结构；
- 为库调用方和集成测试构造同形运行时配置。

用户明确保证当前阶段只有一个配置维护者，`server/config/config.toml` 内容正确；每次启动前
`/tmp/kube-meta/data` 必然不存在或为空。因此系统不再为受信配置建立 RawConfig、类型化校验、
路径正规化或 fresh 检查。

`Config` 取代 `ServerConfig`，不保留别名。`Config::load()` 只读取固定文件并反序列化；
`Config::new(...) -> Config` 只供库调用方和集成测试构造同一结构。Server、NodeStorage、Raft
和存储模块不得重新引入配置校验。

### 2. TOML 按职责分层

配置文件固定为：

```toml
[network]
listen_address = "127.0.0.1:2379"

[node]
cluster_id = 1
member_id = 1
region_id = 1

[storage]
data_dir = "/tmp/kube-meta/data"
snap_dir = "/tmp/kube-meta/snapshots"
```

`Config`、`NetworkConfig`、`NodeConfig`、`StorageConfig` 直接派生 Deserialize。外层和每个
子结构保留 `#[serde(deny_unknown_fields)]`：它属于配置文件 schema 解析，不增加第二套领域校验。

`network` 只含本进程网络配置；`node` 只含节点与初始 Region 身份；`storage` 只含本地持久化路径。
不得重新引入无分组的顶层平铺字段。

### 3. 可信配置与外部启动保证

当前阶段的权威前置条件：

- 配置只有一个维护者；
- `server/config/config.toml` 的字段和值由用户保证正确；
- 配置使用确定的绝对 data/snap 路径；
- 每次启动前 `/tmp/kube-meta/data` 必然不存在或为空。

基于该前置条件，代码不检查：

- cluster/member/region 是否非零；
- Region 是否小于 `u64::MAX`；
- data/snap 是否重叠；
- `.`、`..` 或符号链接等价；
- data/snap 是否 fresh。

Serde 仍负责不可避免的文件格式、必填字段和字段类型解析。内部不变量若因前置条件被违反而触发，
按本文 fail-fast 决定 panic，并由 release `panic = "abort"` 终止进程。

上述保证仅适用于当前阶段。配置出现第二个独立维护者、路径变为动态输入，或系统开始支持旧目录恢复时，
必须新建后续 ADR 重新决定验证和恢复边界，不得在当前实现中预留防御性校验。

### 4. 启动与装配统一使用 `anyhow`

删除 `ConfigError` 和生命周期 `ServerError`。以下接口统一返回 `anyhow::Result`：

```text
Config::load
Server::bind/serve
NodeStorage::new
```

在实际操作点增加包含文件、路径和操作名称的 context，并保留原始 source chain：读取/解析配置、绑定 socket、创建目录、打开 RocksDB、创建/初始化 Raft、listen、serve。

错误是否需要类型化只由调用方处置决定：

- `PeerError` 保留客户端确实需要区分的 Unavailable、OutcomeUnknown、FutureRevision、RegionMismatch；
- `LogStoreError` 保留 OpenRaft trait 边界确实需要传播的引擎与 codec 错误；
- 没有分支处置价值的启动错误不建立 enum。

### 5. 内部不变量直接 fail-fast

删除 `PeerError::InvariantViolation` 及其 gRPC 映射。以下情况不得作为普通 Result 返回：

- Txn 得到非 Txn outcome；
- Range 得到非 Range outcome；
- `ensure_linearizable` 成功后发布视图仍落后于 read log id；
- Range 命令进入 Raft 日志；
- 固定 RocksDB CF 缺失；
- Router 内部锁中毒；
- 受信配置中的 Region 无法计算 key-space 后继；
- 其他说明程序证明或持久状态不再可信的不变量破坏。

这些分支使用 `panic!`、`assert!` 或 `expect`。不为每个内部断言增加只验证实现结构的 `should_panic` 测试。

生产制品在工作区根 `Cargo.toml` 使用：

```toml
[profile.release]
panic = "abort"
```

开发与测试 profile 保持 unwind。Cargo 测试框架忽略 profile 的 panic 设置并要求 unwind；生产 release 中任意线程或 detached Tokio task 的 panic 直接终止进程，避免 Peer task 单独死亡后进程继续提供残缺服务。

### 6. 启动失败不建立 fail-closed 状态机

启动顺序保持：

```text
Config::load（固定文件读取与 Serde schema 解析）或 Config::new（可信对象构造）
  → TcpSocket::bind（预留地址）
  → 创建目录并打开 RocksDB
  → Raft::new + initialize
  → TcpSocket::listen
  → serve
```

配置、IO、存储、Raft 或 transport 失败通过 anyhow chain 返回 main；main 打印完整链并 panic，release 进程 abort。

存储打开后失败仍保留现场，禁止自动删除用户目录；但不再定义 StorageOpened/bootstrap-consumed/fail-closed 状态，也不附加专用 consumed 错误分类。若外部 pristine data_dir 前置条件被违反，当前阶段的行为不受支持，系统不承诺专门检测或诊断。

### 7. 预留资源必须保留

以下现有资源和所有权关系必须保留，即使当前字段需要 `#[allow(dead_code)]`：

- `NodeStorage.storage: SharedStorage`；
- `NodeStorage.ctx: Arc<GlobalCtx>`；
- `GlobalCtx.router_sender`；
- `Router.outbound_rx`；
- raft 模块的 `SharedStorage` 节点级共享句柄；
- `storage.snap_dir` 配置及目录。

原因：多 Region store 创建、节点间 Raft 消息、Router dispatch 和 snapshot 工作即将使用这些资源。它们不是不确定的远期抽象，而是已确定的近期所有权锚点。

不得：

- 将 `SharedStorage` 收缩成只打开单 Region 的 `open_log_store`；
- 从 NodeStorage 删除共享 DB 所有权；
- 删除 router sender/outbound receiver；
- 删除 snap_dir 或把它移出分层配置；
- 因当前无读取点而删除上述字段。

允许保留针对性 `#[allow(dead_code)]`，但注释必须说明近期消费者，不得使用 crate 级宽泛 lint suppression。

### 8. 保持的既有正确性决定

本轮简化不得改变：

- opaque `MvccView`，raft 不访问 MVCC State/Backend；
- ArcSwap 只位于 raft StateMachine；
- apply 批次末一次发布 MVCC view、last_applied、membership；
- Txn mailbox/admission 后结果不确定继续映射 OutcomeUnknown/DeadlineExceeded；
- Range 继续经过线性读屏障且不进入日志；
- 一节点一个共享 RocksDB，多 Region 使用前缀隔离；
- 既有 RocksDB key/value 编码、sync/WAL 和 OpenRaft storage-v2 行为；
- 端口冲突在目录创建前失败；
- 存储和 Raft 装配完成前不执行 listen；
- 不自动删除失败启动留下的用户目录。

## 不变量

- `config.rs` 是唯一配置文件定义与解析位置；
- Config 直接反序列化，不存在 RawConfig、validate、路径正规化或 fresh 检查；
- 用户保证配置值正确且每次启动前 `/tmp/kube-meta/data` 不存在或为空；
- 下游不检查 identity、Region 上界、路径等价或 fresh；
- 请求错误仅保留调用方可处置的分类；
- 启动错误使用 anyhow chain，不以无处置价值的 enum 分类；
- 内部不变量破坏不返回 gRPC，不继续服务；
- release panic 必须终止整个进程；
- 预留共享资源及所有权锚点不得删除；
- 简化不得破坏单 DB、多 Region 前缀和状态机统一发布。

## 考虑的替代方案

- **保留 ConfigError 供测试匹配**：不采用。测试不应成为无恢复消费者的错误类型存在理由。
- **保留一次自定义配置校验**：不采用。用户已关闭多用户和不可信配置前提，继续校验只会复制其保证。
- **保留 data_dir fresh 检查**：不采用。用户明确保证每次启动前固定 data_dir 不存在或为空。
- **保留 ServerError 四分类**：不采用。当前所有启动和 serve 失败最终采用同一退出策略，分类没有处置价值。
- **继续把内部不变量映射为 gRPC Internal**：不采用。客户端无法修复，继续运行可能扩大损坏。
- **只在 Peer task 内 panic、保持 unwind**：不采用。detached task 死亡不会保证进程退出。
- **自动清理失败启动目录**：不采用。无法证明目录内容全部属于本次进程，存在误删风险。
- **删除当前未消费的预留资源**：不采用。用户明确这些资源很快用于多 Region、网络、dispatch 和 snapshot；保留可避免重建所有权边界。
- **所有层统一 anyhow**：不采用。PeerError 的请求处置语义和 LogStoreError 的 OpenRaft 操作语义仍需要类型化。

## 后果

- config.rs 只保留分层配置结构、固定路径读取和 TOML 解析，不再维护平行 Raw 类型或校验函数。
- 配置内容和启动前 data_dir 状态由用户承担；违反保证时系统不承诺友好诊断，内部断言可直接 abort。
- 启动与生命周期错误链保持简短，原始 IO/TOML/RocksDB/OpenRaft source 仍可诊断。
- 内部不变量失败在生产 release 中立即终止进程，不会降级为持续 Unavailable 或 gRPC Internal。
- 删除 bootstrap-consumed、路径正规化、重叠和 fresh 检查，接受当前可信单用户的真实边界。
- 当前未消费的共享资源字段继续存在并保持所有权，为紧接着的多 Region、网络、dispatch 和 snapshot 工作提供稳定入口。
- 公共 Rust API 从 `ServerConfig + ServerError` 干净切换为 `Config + anyhow::Result`，不保留兼容别名。

## 实施与验收边界

实施应按以下顺序进行：

1. config.rs 收敛为直接 Config 反序列化与 infallible `Config::new`；
2. 删除 RawConfig、validate、路径正规化、fresh 检查和失效测试；
3. 保持 ConfigError/ServerError、bootstrap-consumed 和内部不变量普通错误均不存在；
4. 保持 release `panic = "abort"`；
5. 保留并复核全部预留资源字段；
6. 运行 fmt、workspace all-targets check、server tests、严格 Clippy 和 release 二进制 smoke；
7. 完成 sub-agent 独立审阅后等待用户审阅。

验收必须证明：分层配置可启动；config.rs 不含自定义校验；端口冲突不创建目录；真实 Txn/Range 不变；
release 中 detached task 的不变量 panic 终止进程；所有预留资源仍存在。

## 来源与关联

- [ADR-014：NodeStorage 边界](./ADR-014-node-storage-boundary.md)
- [ADR-021：RocksDB 与日志存储](./ADR-021-wal-rocksdb-storage.md)
- [ADR-023：状态机批次发布](./ADR-023-state-machine-batch-publication.md)
- [ADR-025：fresh-start 配置与装配](./ADR-025-fresh-start-config-assembly.md)
- [ADR-026：StateMachine 装配](./ADR-026-state-machine-assembly.md)
- [ADR-027：错误与 MVCC 边界收敛](./ADR-027-error-mvcc-boundary-convergence.md)
- Cargo panic profile：https://doc.rust-lang.org/cargo/reference/profiles.html#panic
- Rust panic strategy：https://doc.rust-lang.org/reference/panic.html#panic-strategy
- TOML tables：https://toml.io/en/v1.0.0#table
- Serde `deny_unknown_fields`：https://serde.rs/container-attrs.html#deny_unknown_fields
