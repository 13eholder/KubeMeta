# Task Contract：M3 重构 Server bootstrap 与 client 端点

## Status

COMPLETED

TASK-007 已于 2026-10-15 按 V1～V5 验收为 COMPLETED；M3 开工基线为 jj change `lonlorrttptw`、commit `5c8defd70f4e`。重新核对后，M2 仅把 BootstrapError 的 DB source 改为 `kubemeta_rocksdb::Error`，M3 的启动、配置、Server 与调用方基线保持不变。
2026-10-15 主模型按 V1～V6 与真实生产二进制启动 smoke 验收通过；完成基线 jj change `lonlorrttptw`、commit `1358b15c922b`。

## Task

- ID：TASK-008
- Source：`.agents/docs/stages/011-scheduler-metadata/tasks/todo.md` 的“TASK-008：M3 重构 Server bootstrap 与 client 端点”
- Result：把 Server 的网络绑定和 Node/Region 启动集中到 `bootstrap`，以一次 `TcpListener::bind` 守住持久化前 fail-fast，并删除多余启动错误与 Bind/Listen 两阶段。

## Authority Sources

- Repository policy：`AGENTS.md` 的 Rust 生命周期、错误与测试规则；`.agents/docs/architecture/invariants.md`；`.agents/docs/conventions/error-handling.md`；`.agents/docs/conventions/delegation.md`。
- ADR：`.agents/docs/stages/011-scheduler-metadata/docs/adr/ADR-051-shared-crates-and-server-bootstrap.md` 的 D4～D8（2026-10-15 已接受）。
- Spec：`.agents/docs/stages/011-scheduler-metadata/spec/shared-crates-and-server-bootstrap.md` 的 §7～§13、M3、AC-04～AC-07（2026-10-15 已接受）。
- Depends on：TASK-007/P1～P4 已验收；其产出的 `kubemeta_rocksdb::Db` 与 Server 存储适配。
- Input Revisions：用户于 2026-10-15 批准 ADR-051／Spec；TASK-007 Required Evidence 已固定共享 Db 与 Server 适配，M3 源码基线为 jj change `lonlorrttptw`、commit `5c8defd70f4e`。预审 LSP 基线仍适用：`server::start` 9 个引用、`StartupError` 4 个、`Config::new` 4 个、`Server::local_addr` 4 个、`server::reserve` 2 个、`node::bootstrap` 6 个、`BootstrapError` 11 个。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-008/AC-01 | C1～C4 / P1、P2 | V1、V2、V6 |
| TASK-008/AC-02 | C2、C4、C5 / P2、P3 | V2、V3 |
| TASK-008/AC-03 | C2、C3、C5 / P4 | V4、V5 |
| TASK-008/AC-04 | C2～C5 / P1、P3 | V2、V3、V6 |
| TASK-008/AC-05 | C1～C4 / P5 | V6 |
| TASK-008/AC-06 | C5、C6 / P4、P6 | V4～V6 |

## Change Targets

### C1：Client endpoint 配置

- File：`server/src/config.rs`、`server/config/config.toml`（修改）。
- Type / Structure：`NetworkConfig { client_listen_address: SocketAddr, client_url: String }`；不新增 EndpointConfig。
- Function / Method：`Config::new(client_listen_address: SocketAddr, client_url: String, data_dir: PathBuf, snap_dir: PathBuf, cluster_id: u64, member_id: u64) -> Self`。
- Current Behavior：`NetworkConfig` 只有 `listen_address`；`Config::new` 只接收该地址。
- Target Behavior：listen address 与 advertise URL 由调用方独立提供并原样保存；不互相推导、不在 Server 增加 URL 规范化；TOML 使用 `client_listen_address`、`client_url` 且继续 `deny_unknown_fields`。
- Interface：见 Interfaces 的 C1。

### C2：顶层 bootstrap 模块与唯一错误

- File：`server/src/bootstrap.rs`、`server/src/bootstrap/node.rs`、`server/src/bootstrap/region.rs`（拟新增）；`server/src/node/bootstrap.rs`（删除）。
- Type / Structure：拟迁移并扩充 `pub enum BootstrapError`，精确变体为 `BindClient { address, source }`、`PrepareDirectory { path, source }`、`RocksDb(kubemeta_rocksdb::Error)`、`Region { region_id, source: RaftStartError }`、`RegionTimeout { region_id }`。
- Function / Method：拟新增 `bootstrap::start(Config) -> Result<Server, BootstrapError>`、`bind_client_listener(&NetworkConfig) -> Result<TcpListener, BootstrapError>`、`bootstrap::node::bootstrap_node(Config, StoreMeta) -> Result<Arc<NodeStorage>, BootstrapError>`、`bootstrap::node::bootstrap_regions(Arc<NodeStorage>) -> Result<(), BootstrapError>`、`bootstrap::region::bootstrap_region(Arc<NodeStorage>, u64, Instant) -> Result<(), BootstrapError>`；可见性按调用边界保持最小。
- Current Behavior：crate 根 `start` 创建描述、调用 `server::reserve` 和 `node::bootstrap`；节点子模块混合目录/DB/Region 启动；根 `StartupError` 再包装网络与节点错误。
- Target Behavior：`start` 的生产固定描述常量与总体顺序移入 `bootstrap.rs`；先构造未共享描述，再 `TcpListener::bind`，成功后把 `Config` 所有权交给 `bootstrap_node`，再 `Server::new`；目录创建错误带精确 path；Region 继续共享原 10 秒 deadline、并发提交、首错 abort、已观察 panic 恢复 unwind、`create_peer → start → add_peer`；不增加同义错误层。
- Interface：见 Interfaces 的 C2。

### C3：Crate 根与 node 模块出口

- File：`server/src/lib.rs`、`server/src/node.rs`（修改）。
- Type / Structure：crate 根 `mod bootstrap; pub use bootstrap::{BootstrapError, start};`；删除 `StartupError`；node 不再声明/导出 `node::bootstrap` 或 `node::BootstrapError`。
- Function / Method：crate 根不再定义 `start` 函数体；`NodeStorage::new`、`create_peer`、`add_peer`、`store_meta` 签名与职责不变；测试 helper `configs` 适配 C1。
- Current Behavior：启动编排和 `StartupError` 位于 `lib.rs`，node 根导出其 bootstrap。
- Target Behavior：crate 根只声明模块和 re-export；bootstrap 作为唯一启动装配层经 node/raft/server 的现有模块根出口协作；NodeStorage 构造仍无 I/O/spawn/await。
- Interface：见 Interfaces 的 C3。

### C4：Server 持有已监听 client socket

- File：`server/src/server.rs`（修改）。
- Type / Structure：`Server { client_listener: tokio::net::TcpListener, node: Arc<NodeStorage> }`。
- Function / Method：删除自由函数 `reserve`；`Server::new(client_listener: TcpListener, node: Arc<NodeStorage>) -> Self`；删除 `Server::local_addr`，新增 `Server::client_addr(&self) -> SocketAddr`；`Server::serve` 保持现有泛型签名和 `anyhow::Result<()>`。
- Current Behavior：Server 持有未 listen 的 `TcpSocket` 与地址快照，`serve` 才 `listen(1024)`。
- Target Behavior：Server 只接收已经由 bootstrap bind/listen 的 client listener；`new` 只赋字段；`client_addr` 每次经 listener `local_addr()` 取得地址，违反已绑定前提时 fail-fast；`serve` 直接构造 `TcpIncoming` 并注册真实 Kv 服务，不再 listen。
- Interface：见 Interfaces 的 C4。

### C5：调用方与行为测试

- File：`server/src/bin/server.rs`、`server/tests/server.rs`、`server/tests/unit/server.rs`、`server/tests/unit/config.rs`、`server/tests/unit/service/kv.rs`、`server/src/node.rs` 的 `test_support`（按需修改）。
- Type / Structure：`BootstrapError` 匹配；`Config::new` 新参数；内部测试装配经新 bootstrap 出口或最小测试 helper。
- Function / Method：删除 `test_start_before_serve`；保留并迁移 `test_bind_conflict`；现有 `start_server`、`test_serve_exit`、KV/Region 测试适配新 API；新增或重命名聚焦测试以覆盖 C1、client_addr 和 BindClient。
- Current Behavior：测试固定 start 后/serve 前 `ConnectionRefused`，bind 冲突匹配 `StartupError::Io`，所有地址调用 `local_addr()`。
- Target Behavior：不再固定 backlog 偶然行为；端口冲突精确匹配 `BootstrapError::BindClient { address, source }` 且 data/snap 均不存在；端口 0 经 `client_addr()` 返回非零实际地址；配置拒绝旧 `listen_address` 并接受两个独立 client 字段；真实 Kv gRPC 和 Region 启动回归保持。
- Interface：见 Interfaces 的 C5。

### C6：启动与错误活文档

- File：`.agents/docs/architecture/overview.md`、`.agents/docs/architecture/module-boundaries.md`、`.agents/docs/architecture/request-flow.md`、`.agents/docs/conventions/error-handling.md`（修改）。
- Type / Structure：bootstrap 顶层职责、模块白名单、启动顺序、错误归属和 client endpoint 可观察行为。
- Function / Method：不适用。
- Current Behavior：活文档描述 crate 根编排、`server::reserve`、node bootstrap、`StartupError` 和 serve 时 listen。
- Target Behavior：描述 `bootstrap` 顶层装配、持久化前 `TcpListener::bind`、单 `BootstrapError`、已监听 Server、启动期 backlog 非 readiness，以及 Peer endpoint 仍未实现；不把目标写成已具备双服务。
- Interface：见 Interfaces 的 C6。

## Preconditions

- TASK-007 已完成，Server 已消费 `kubemeta_rocksdb::Db`；本任务不再修改共享 Db API。
- 生产仍是 standalone 固定 Region 1、fresh data_dir、单 client Kv 服务；真实 Peer transport 尚无已接受合同。
- `client_url` 只是配置中的独立通告值，本任务不发布 PutStore、不解析规范化，也不从 listener 地址推导。

## Postconditions

- P1：C1～C3 的结构、函数和错误与已接受 Spec 精确一致；crate 根不再有编排函数体或 `StartupError`。
- P2：C2/C4 在任何目录、DB、Raft 副作用前完成一次 `TcpListener::bind`，Server 构造纯净且持有已监听 socket。
- P3：bind 冲突无 data/snap 副作用；端口 0 实际地址只经 `client_addr()` 读取；旧 ConnectionRefused 合同删除。
- P4：Region 启动时序、超时/取消/panic 语义及真实 Kv/Raft 行为无回归。
- P5：仓库没有 peer endpoint 配置/listener/fake handler/peer_url 发布，也没有网络资源包装类型、Builder 或额外启动错误层。
- P6：C6 全部活文档与实际单 client 实现一致。

## Owns

- Server 单 client 启动编排、client listen/advertise 配置、启动错误合并、已监听 Server 生命周期、相关调用方／测试和活文档。

## Does Not Own

- Peer transport schema/handler、`peer_listen_address`/`peer_url`、第二 listener、双服务共同生死实现、Store 身份文件、Scheduler 客户端、PutStore/readiness 协调。
- Scheduler 业务、RocksDB API、Raft/MVCC/协议业务行为、非空目录恢复、shutdown 收束或新重试。

## Invariants

- `.agents/docs/architecture/invariants.md`：描述先于共享，Region 只在 `Peer::start` 成功后登记；真实 I/O/DB/Raft 失败返回并保留来源；fresh-start 是部署前提而非恢复能力。
- ADR-051 D4～D7：构造器纯净；client bind 早于持久副作用；listen 不等于 ready；没有真实 Peer handler 就不配置、不绑定、不发布 Peer 能力。
- Spec §8：`BootstrapError` 是唯一启动错误；`ConfigLoadError` 继续独立；不得增加 `StartupError`、NodeStartError 或 RegionStartError。
- Spec §12：不新增 `BoundListeners`、`BoundEndpoint`、EndpointConfig、Startup/Builder/DI 类型。

## Interfaces

- Consumes：TASK-007 的 `kubemeta_rocksdb::Error`；现有 `Config`、`StoreMeta`、`GlobalCtx`、`NodeStorage`、`RaftStartError`、`KvStore` 和 tonic Server。
- Produces：crate 公共 `start(Config) -> Result<Server, BootstrapError>`、`BootstrapError`、`Server::client_addr` 和迁移后的配置 schema。
- C1 Changes：`Config::new` 精确增加 `client_url: String` 并重命名 listen 参数；TOML 旧字段不兼容，clean cutover。
- C1 Callers：LSP 基线四处：`server/tests/server.rs::server_config`、`server/src/node.rs::test_support::configs`、`server/tests/unit/server.rs::config`、定义自身；全部一次迁移。
- C2 Changes：新增五个已接受函数和五变体 `BootstrapError`；`bootstrap_node` 消费 Config，避免克隆；函数可见性不超过实际调用边界。
- C2 Callers：crate 根 re-export；C3/C5 内部装配；旧 `node::bootstrap` 六处调用全部迁移或删除。
- C3 Changes：删除 `StartupError` 与 node bootstrap 出口；crate 公共 start 的错误返回由 `StartupError` 改为 `BootstrapError`。
- C3 Callers：LSP 基线 `start` 九处保持函数名；`StartupError` 的四处引用全部切到 `BootstrapError` 或删除。
- C4 Changes：`Server::new` 参数改为 `TcpListener, Arc<NodeStorage>`；`local_addr()` 无 alias 替换为 `client_addr()`；`serve` 签名不变。
- C4 Callers：唯一生产构造方 `bootstrap::start`；LSP 基线四个 `local_addr` 测试调用全部迁移。
- C5 Changes：测试只固定已接受行为；删除旧偶然行为测试，不用新 wiring 断言替代。
- C5 Callers：测试 harness，无生产 API 新增。
- C6 Changes：文档事实更新，无代码接口。
- C6 Callers：后续 Peer transport 与 Store 身份设计。

## Allowed

- 修改 C1～C6，新增/移动/删除 C2 指定模块；在已固定接口和顺序内自由提取私有 helper。
- 更新 C5 中全部 LSP 识别调用方；删除旧 `test_start_before_serve`，为 BindClient/config/client_addr 编写消费者可见行为测试。
- 运行 Server 真实集成测试、workspace 测试和文档架构检查。

## Ask First

- `TcpListener::bind` 无法在不触碰 data/snap 的前提下完成，或 tonic 无法直接消费已绑定 listener。
- M3 需要改变 Region deadline、取消、panic、登记或 Raft/Kv 行为。
- 发现生产调用方需要保留 `StartupError`、`local_addr`、旧 TOML 字段或兼容 alias。
- 继续工作需要任何 peer endpoint/handler、Store 身份、Scheduler RPC 或新公共类型。

## Forbidden

- bind 后释放再重绑、恢复 `TcpSocket` 两阶段、在持久初始化后才绑定，或把 listen 当 readiness。
- 添加 peer 配置/listener、空/no-op Peer 服务、伪造 `peer_url`，或实现双服务生命周期。
- 添加 `BoundListeners`/`BoundEndpoint`、EndpointConfig、Startup/Builder/DI、StartupError、NodeStartError、RegionStartError。
- 保留旧配置/API alias；重新固定 start 后/serve 前连接成功、拒绝或超时等 backlog 偶然行为。
- 顺带实现恢复、优雅关闭收束、重试、遥测、Scheduler 或无关重构。

## Verification

- V1：C1/P1 → `cargo test -p server config::tests`（按实际过滤名记录）→ 新 TOML 两字段被接受，旧 `listen_address` 和未知字段被拒绝，Config 默认项保持。
- V2：C2～C4/P1/P2 → `cargo check -p server` 与 API/源码审查 → 公共签名、五个错误变体和五个 bootstrap 函数匹配 Spec；构造器无 I/O/spawn/await；`TcpSocket`、`reserve`、`StartupError`、node bootstrap 出口为零。
- V3：C2/C4/C5/P3 → `cargo test -p server --test server test_bind_conflict -- --exact` 及端口 0 聚焦测试 → `BindClient` 保留 address/source、data/snap 不存在、`client_addr()` 返回非零实际端口。
- V4：C2/C5/P4 → 现有 node/service/Raft 单元测试与 `cargo test -p server --test server test_server_cas_matrix -- --exact` → Region 装配和真实 gRPC KV 路径通过。
- V5：整体回归 → `cargo test --workspace` → 全 workspace 通过；实际启动/serve 路径已由 V3/V4 执行。
- V6：架构与负能力检查 → LSP 旧引用计数全部归零；仓库无 peer endpoint/listener/fake handler/peer_url 发布及禁用类型；C6 四篇活文档与实现一致，旧偶然行为测试不存在。

## Required Evidence

- 修改／新增／移动／删除：新增 `server/src/bootstrap.rs` 与 `bootstrap/{node,region}.rs`，删除 `server/src/node/bootstrap.rs`；修改 C1/C3/C4/C5 指定的配置、出口、Server、调用方／测试以及 C6 四篇活文档。私有 helper 为 `bind_client_listener`、`prepare_directory`、`bootstrap_regions`；`bootstrap_node` 仅为 crate-internal。
- TASK-007 已 COMPLETED；M3 开工基线 jj change `lonlorrttptw`、commit `5c8defd70f4e`，验收基线 commit `1358b15c922b`。
- V1：`cargo test -p server config::tests` 4/4 通过，覆盖独立 client 字段、旧字段拒绝、未知字段拒绝与 node 默认值。
- V2：`cargo check -p server` 与 rust-analyzer workspace diagnostics 无错误／warning；五变体错误、五个 bootstrap 函数和构造器纯度审查通过，旧 `StartupError`／`TcpSocket`／`reserve`／node bootstrap 出口检查为零。
- V3：`test_bind_conflict` 1/1 与 `test_client_addr_ephemeral_port` 1/1 通过，证明 `BindClient` 地址/来源、无目录副作用和端口 0 实际地址。
- V4：server lib 48 tests、真实 CAS 1/1、迁移后的真实 `bootstrap_node` service fixture 1/1 通过；Region create→start→add、deadline/取消/panic 代码保持原语义。
- V5：`cargo test --workspace` 共 62 tests 通过；另以新配置和生产二进制启动，观察 `listening on 127.0.0.1:36639` 后停止并清理。
- V6：旧 API／旧配置／旧偶然行为测试与禁用 Peer/包装/错误类型检查均为零；`client_addr` LSP 4 个引用、`Config::new` LSP 4 个引用；`cargo fmt --all -- --check` 通过（稳定 rustfmt 仅报告 nightly-only 配置警告），C6 文档与实然顺序一致。
- Contract deviation：`none`。
- 与真实代码冲突的上游假设：`none`。

## Stop Conditions

- TASK-007 尚未完成，或其实际输出不满足本 Contract 的 Preconditions。
- bind-before-persistence、Config 所有权或 tonic incoming 无法按接受接口实现。
- 需要改变 Region/Raft/Kv 语义、保留旧兼容 API，或引入任何 Peer 假能力。
- 需要新增 Spec 禁止的类型／错误层，或修改未授权模块才能继续。
- 仓库规则、系统不变量、已接受 ADR、Spec、Task 或本 Contract 发生实质冲突。
