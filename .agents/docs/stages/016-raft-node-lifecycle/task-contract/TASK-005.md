# Task Contract：bootstrap/Server 一次性切换与聚合收尾

## Status

COMPLETED

## Task

- ID：TASK-005
- Source：`.agents/docs/stages/016-raft-node-lifecycle/tasks/todo.md` TASK-005（AC-01～AC-03）
- Result：`Server::bind/run` 成为唯一公共生命周期，bootstrap 收缩为无状态装配层（构造 NodeContext、共享存储、NodeStorage 与启动计划），启动、监督、健康检查、正常停止与运行失败复用同一个聚合收尾，公共出口与错误边界收口（库内无 anyhow）。

## Authority Sources

- Repository policy：`AGENTS.md`（硬规则：不新增注释、只处理当前 Stage）；`.agents/docs/conventions/error-handling.md`（anyhow 只出现在最终报告出口；类型化传播；禁 Box<dyn Error> 常规分类）
- ADR：`docs/adr/ADR-061-node-storage-lifecycle-router-and-context.md` D3（bind/run 分层与 bootstrap 无状态）、D4（run 取得所有权并共同停止）、D5（停止顺序、监督与错误边界）、D6（最小能力出口）、D8（plan 构造分流）
- Spec：`spec/raft-node-lifecycle-and-registry.md` R3、R7、R8、R9；AC03、AC08、AC09
- Depends on：TASK-004 COMPLETED（Router stage/register、`NodeStorage::{start, stop, check_raft_groups, tasks}`、`Peer::{start(mode, deadline), close, stop}`、bootstrap 过渡路径）
- Input Revisions：ADR-061 已接受（2026-10-21）；Spec v1 已批准（2026-10-21）；todo v2；源码符号均按 2026-10-21 工作区 `KubeMeta.stage16` 核对（行号仅辅助）

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-005/AC-01 | C1、C2、C3 / P1、P2 | V1、V4、V5 |
| TASK-005/AC-02 | C2、C4 / P3、P4 | V2、V5 |
| TASK-005/AC-03 | C5 / P5 | V3、V5 |

## Change Targets

### C1：Server::bind 构造层

- File：`server/src/server.rs`（修改）；`server/src/bootstrap.rs`（迁出 bind 职责）
- Type / Structure：`Server`（现有 `pub struct`，`server.rs:52-59`）、`BindError` 拟新增（`pub`）
- Function / Method：`Server::bind` 拟新增（取代 `Server::new` 的 `pub(crate)` 构造，`server.rs:64-80`）；`bind_client_socket`/`bind_peer_socket`/`network_violation`/`advertised_client_address`/`advertised_peer_address` 自 `bootstrap.rs:382-426` 迁入 server.rs；`Server::client_addr` 保持
- Current Behavior：socket 绑定发生在 `bootstrap::start`（`bootstrap.rs:36-63`），`Server::new` 接收已装配的 node/scheduler/heartbeats/peer_server。
- Target Behavior：`pub fn Server::bind(config: Config) -> Result<Server, BindError>` 只做网络配置校验（`network_violation`；地址解析沿用现有"配置已校验"前提，不新增校验）并绑定 client/peer 双 socket；不访问 Scheduler、不创建目录、不打开 DB、不创建 Raft、不 spawn 任务。`Server` 字段改为持有 `config`、双 socket 与 bind 时记录的本地地址（通告地址换算所需）；删除 `node/scheduler/heartbeats/peer_server` 字段（装配移入 run）。`BindError` 为公开不透明 struct，内部私有枚举保留 Client/Peer/Network 来源与 `std::io::Error` source 链；公开面只有 Display/Error/source，不暴露可匹配变体。
- Interface：见 Interfaces 的 C1 条目。

### C2：Server::run 唯一生命周期与统一收尾

- File：`server/src/server.rs`（修改；替换 `Server::serve`，`server.rs:87-205`）
- Type / Structure：`RunError` 拟新增（`pub`，不透明）；私有内部来源枚举拟新增
- Function / Method：`pub async fn run<F>(self, shutdown: F) -> Result<(), RunError> where F: Future<Output = ()> + Send`
- Current Behavior：`serve` 消费 bootstrap 已启动的 PeerServer 与心跳输入，监听 client（leader ACK 门禁后），监督心跳/peer 任务，正常关闭收束本层；启动失败收尾分散在 `bootstrap::start`/`bootstrap_node`；`anyhow::Context`/`bail!`（`server.rs:8,87,140,144,154,161,197,202`）承载错误。
- Target Behavior：
  - 步骤：① 经 C3 装配取得 `Arc<NodeStorage>` 所有权与启动计划（先于任何 Peer 创建）；② peer socket listen（`LISTEN_BACKLOG`）并启动 `PeerServer::serve(listener, node)`；③ 调用 `NodeStorage::start(plan)`——Peer 集合唯一启动入口，失败进入统一收尾后返回 `RunError`；④ 启动 store/region 心跳循环（现有 `store_heartbeat_loop`/`region_heartbeat_loop` 及 leader ACK 门禁逻辑保留）；client socket 在门禁开放后 listen 并服务 KvStore；⑤ 监督心跳任务、peer 任务、client 服务、TaskSet 完成流（`node.tasks()`）与 shutdown 输入。
  - 统一收尾（正常停止与运行失败复用）：停止 client 服务与心跳任务 → `NodeStorage::stop()`（stopping→close→关闭外部生产者→逐组 stop→TaskSet 归零）→ 关闭 peer listener 并等待 PeerServer 任务退出 → `NodeStorage::finish_stop()` 清空登记；收尾中发生的错误保留来源并入 `RunError`，不因收尾错误掩盖首要失败。
  - 组故障经 C4 的心跳 tick 检查进入运行失败路径；数据任务的非预期取消经 TaskSet 完成流进入运行失败路径；任务 panic 恢复 unwind（fail-fast，ADR D5/D7）。
  - `RunError` 为不透明公开错误：以私有内部枚举保留全部来源链（装配 `BootstrapError`、peer listen io、`NodeStartError`/`NodeStopError`、client/peer serve、监督到的运行失败），Display 携带阶段上下文，`source()` 保真；不公开内部类型。
- Interface：见 Interfaces 的 C2 条目。

### C3：bootstrap 无状态装配层

- File：`server/src/bootstrap.rs`（修改）、`server/src/bootstrap/node.rs`（修改）
- Type / Structure：`AssembledNode` 拟新增（`pub(crate)`）；`BootstrapError` 修改（变体裁剪；`mod bootstrap` 为私有模块，移除 crate 根 re-export 后不再对外可达，无需可见性调整）
- Function / Method：`pub async fn start(config: Config)`（`bootstrap.rs:36`）删除；拟新增 `pub(crate) async fn assemble(config: Config, client_local_addr: SocketAddr, peer_local_addr: SocketAddr) -> Result<AssembledNode, BootstrapError>`；`bootstrap_node` 改造（不再接收 peer_socket、不再 listen/PeerServer/启动 Region）
- Current Behavior：`start` 串接网络校验、双 socket bind、Scheduler 发现/分配/注册、拓扑选择、StoreMeta 构造并调用 `bootstrap_node`（listen peer、启动 PeerServer、启动全部 Region）后组装 `Server`；`bootstrap_node` 拥有目录/DB 准备与 Region 启动协调。
- Target Behavior：
  - `assemble`：Scheduler 发现/分配/PutStore（通告地址由 config 与 bind 本地地址换算）、bootstrap/join 拓扑选择与 StoreMeta 构造逻辑保留；随后经 `bootstrap_node` 完成目录准备、`SharedStorage::open`、启动计划构造与 `NodeStorage::new`。不启动 Peer、不操作 Raft、不 listen、不拥有停止流程。
  - 启动计划：对 StoreMeta 每个 Region，`config.cluster.bootstrap && !storage.region_has_state(region_id)` 选择 `PeerStartMode::Initialize`，否则 `Join`；查询失败保留来源进入 `BootstrapError::RaftState { source: RaftStateError }`；计划在存储移入 NodeStorage 前构造。
  - `bootstrap_node(config, store_meta, tso) -> Result<(Arc<NodeStorage>, BTreeMap<u64, PeerStartMode>), BootstrapError>`：目录、共享存储、NodeContext、`NodeStorage::new`、plan 构造；删除 peer listen/PeerServer 与 TASK-004 引入的过渡启动调用。
  - `AssembledNode { node: Arc<NodeStorage>, plan: BTreeMap<u64, PeerStartMode>, scheduler: scheduler::Client, heartbeats: HeartbeatConfig }`，仅供 run 消费。
  - `BootstrapError` 变体：保留 `PrepareDirectory`、`RocksDb`、`Scheduler`、`Topology`；移除 `BindClient/BindPeer`（归 `BindError`）、`ListenPeer`（归 `RunError`）、`Region/RegionTimeout`（Region 启动已归 `NodeStorage::start`/`NodeStartError`）、`Network`（归 `BindError::Network`）；新增 `RaftState`。
- Interface：见 Interfaces 的 C3 条目。

### C4：Store 心跳健康检查接线

- File：`server/src/server.rs`（修改 `store_heartbeat_loop`，`server.rs:208-241`）
- Type / Structure：不适用（自由函数）
- Function / Method：`store_heartbeat_loop` 修改（返回受控失败）
- Current Behavior：仅发送 StoreHeartbeat，无组健康检查；连续失败 panic。
- Target Behavior：每轮心跳的网络等待前调用 `node.check_raft_groups()`；组 fatal（`NodeRuntimeError`）以受控失败终止循环并进入 run 的统一收尾路径（`RunError`）；连续网络心跳失败保持现有 panic 边界不变；不依赖 leader、ACK 或业务请求。
- Interface：见 Interfaces 的 C4 条目。

### C5：公共出口与错误边界收口

- File：`server/src/lib.rs`（修改）、`server/src/bin/server.rs`（修改）、`server/src/server.rs`（去 anyhow）
- Type / Structure：crate 根导出面；`bin` 入口
- Function / Method：`lib.rs:12-16` 的 re-export 全量替换；`bin/server.rs::main` 改造
- Current Behavior：`lib.rs` 导出 `start`、`BootstrapError`、`RaftStartError`、`SnapshotStoreError`、`PeerNode`、`SchedulerError`、`ControlPlaneOperation`、`Server` 等；`bin` 调用 `start`/`serve`；库内 `server.rs` 使用 anyhow。
- Target Behavior：
  - `lib.rs` 只导出 `Config`、`CONFIG_FILE`、`ConfigLoadError`、`Server`、`BindError`、`RunError`；被移除导出的类型定义位置与可见性不变（各所属模块均为私有 `mod`，移除 re-export 后即不再对外可达）。
  - `bin/server.rs`：`Config::load` → `Server::bind(config)` → `server.run(ctrl_c future)`；启动与运行失败沿用现有 source 链遍历报告（`exit_on_startup_error` 模式适配 `BindError/RunError`）；anyhow 只允许出现在 bin（当前 bin 未使用 anyhow，保持不引入）。
  - `server.rs` 删除全部 anyhow 使用（`use anyhow::Context`、`anyhow::bail!`、`anyhow::Error::new(...).context(...)`），错误统一进入 `RunError`。
- Interface：见 Interfaces 的 C5 条目。

### C6：受影响调用方最小迁移

- File：`server/src/server/raft.rs`（PeerServer 编排位置调整）；`server/tests/unit/bootstrap.rs`、`server/tests/unit/server.rs`、`server/tests/unit/server/cluster.rs`、`server/tests/unit/service/kv.rs`、`server/tests/unit/peer.rs`、`server/tests/unit/context.rs`、`server/tests/unit/node.rs`、`server/tests/unit/server/raft.rs`、`server/tests/server.rs`（最小迁移；后三者为公共出口/生命周期切换后的编译必需调用方）
- Type / Structure：不适用（调用点与测试装配）
- Function / Method：`PeerServer::serve/into_parts` 签名不变；调用点移入 run；测试装配从 `crate::start` + `server.serve` / `bootstrap_node` 迁移到 `Server::bind` + `run`
- Current Behavior：`PeerServer` 在 `bootstrap_node` 构造、`Server::serve` 消费 `into_parts`；单测直接访问 `Server` 私有字段（`server.node`、`server.heartbeats`，同模块树可见）并直接调用 `bootstrap_node`。
- Target Behavior：`PeerServer` 的构造与 `into_parts` 消费全部移入 `run`（监督与统一收尾）。服务级测试改为 `bind` 后 `run`（真实 shutdown future），心跳节奏改由 `config.scheduler` 间隔字段驱动；`Server` 字段访问断言删除。确需直接调用 `NodeStorage::{txn,range}` 或组级测试能力的既有内部 Node 用例（如 `tests/unit/peer.rs` 的类型化 PeerError 消费者）在本任务先迁移到显式 Node fixture/`registered_raft_group_for_test` 路径保持编译与断言，最终形态清理归 TASK-006。
- Interface：见 Interfaces 的 C6 条目。

## Preconditions

- TASK-004 COMPLETED：Router 两阶段注册、`NodeStorage::{start, stop, finish_stop, check_raft_groups, tasks, registered_raft_group_for_test}`、`Peer::{start(mode, deadline), close, stop}`、bootstrap 过渡路径均可用；`bootstrap/region.rs` 已删除。
- `SharedStorage::region_has_state(region_id) -> Result<bool, RaftStateError>`（TASK-003）可用；`PeerStartMode` 归 peer 模块（TASK-004）。

## Postconditions

- P1：`Server::bind` 无 Scheduler/目录/DB/Raft/task 副作用；`Server::run` 在创建任何 Peer 前取得 NodeStorage 所有权（引用 C1/C2）。
- P2：bootstrap 只构造资源、NodeStorage 与启动计划；plan 由 `config.cluster.bootstrap` 与 `SharedStorage::region_has_state` 决定，NodeStorage 不查询该事实；bootstrap 不启动 Peer、不操作 Raft、不持有 stop（引用 C3）。
- P3：正常停止与运行失败复用同一次 `NodeStorage::stop` 聚合收尾；client/心跳/TaskSet/Peer/listener 停止顺序符合 Spec R7（引用 C2）。
- P4：固定 Store 心跳 tick 在网络等待前检查全部已创建组；stopping 只豁免预期 `Fatal::Stopped`（引用 C4）。
- P5：crate 根只导出 Spec R8 所列六个符号；库内无 anyhow；`BindError/RunError` 公开且保留 source（引用 C5）。

## Owns

- `Server` 的 bind/run 与错误类型、run 内监督与统一收尾编排、bootstrap 装配层重构（assemble/AssembledNode/BootstrapError 裁剪）、`store_heartbeat_loop` 健康检查接线、`lib.rs`/`bin/server.rs` 出口切换、保持编译所需的调用方与测试最小迁移。

## Does Not Own

- Router/NodeStorage/Peer 内部语义与身份门禁（TASK-004）；context、TaskSet、RaftGroup 窄接口（TASK-001～003）。
- 测试系统性迁移、raw getter/实现形状断言清理、活文档同步与统一验证（TASK-006）。
- 新配置字段、协议、KV/TSO/MVCC/Raft 算法或心跳常数调整。

## Invariants

- ADR-061 D3/D4/D5：bind 只保留 socket；run 覆盖启动、监督、停止与错误报告；启动失败由 run 对已接管的 NodeStorage 执行共同停止；停止顺序固定；`anyhow` 只存在于二进制最终报告出口。
- ADR-061 D6/Spec R8：crate 根最小导出面；server::raft 只经 NodeStorage 复制窄入口。
- Spec R3/R7/R9：bind/run/bootstrap/plan 的目标行为与签名；`region_has_state` 失败进入启动错误。
- `error-handling.md`：类型化传播、来源保真、不以 `Box<dyn Error>` 迫使常规分类。
- `invariants.md`：受信部署前提与三阶段身份门禁不因切换放松。

## Interfaces

- Consumes：TASK-004 的 `NodeStorage::{start, stop, finish_stop, check_raft_groups, tasks}`、`Peer::{close, stop}`、`PeerStartMode`；TASK-003 的 `region_has_state`/`RaftStateError`；现有 `PeerServer::{serve, into_parts}`、`HeartbeatConfig::new`、心跳循环与门禁函数、`KvStore`。
- Produces：`Server::{bind, client_addr, run}`（`pub`）、`BindError`/`RunError`（`pub` 不透明保 source）、`bootstrap::assemble`/`AssembledNode`（`pub(crate)`）、裁剪后的 `BootstrapError`（crate 内部）。
- C1 Changes：`Server::new`（`pub(crate)`）删除；`Server` 字段私有化重排；`bind` 目标签名按 Spec R9。
- C2 Changes：`Server::serve` 删除并由 `run` 取代（目标签名按 Spec R9）；`RunError` 公开面只有 Display/source。
- C3 Changes：`bootstrap::start` 删除；`assemble` 与 `bootstrap_node` 新签名如 C3；`BootstrapError` 变体集合裁剪为 `{PrepareDirectory, RocksDb, RaftState, Scheduler, Topology}`。
- C4 Changes：`store_heartbeat_loop` 返回受控失败类型（私有），心跳频率与常数不变。
- C5 Changes：`lib.rs` 导出面替换为六个符号；`bin/server.rs` 入口改为 bind+run。
- C1 Callers：`bin/server.rs::main` 与全部原 `bootstrap::start` 测试调用点（随 C6 迁移）。
- C2 Callers：`bin/server.rs::main` 与 `server/tests/**` 中原 `serve` 调用点（随 C6/TASK-006 迁移）。
- C3 Callers：`Server::run`（唯一生产调用方）；`tests/unit/service/kv.rs` 的 `bootstrap_node` 调用点随签名变化迁移。
- C5 Callers：外部仅 `bin/server.rs`；workspace 内无其他 crate 依赖 server 公共导出（以 `grep` 复核为零后切换）。

## Allowed

- 编辑 C1～C6 列出的文件与符号；run 内部监督 select 结构、私有收尾 helper、`RunError` 私有内部枚举组织由执行者决定。
- 在 C6 范围内对引用已删除符号的测试做保持编译与既有断言的最小迁移。
- 运行 `cargo test --locked -p server`、`cargo check` 佐证（统一验证归 TASK-006）。

## Ask First

- 迁移测试确需调整心跳固定常数（`HEARTBEAT_ACK_DEADLINE` 等）或新增 config 字段时。
- `RunError` 需要暴露内部类型或变体才能满足测试时。
- 发现 workspace 其他 crate 依赖 server 现有公共导出时。
- 需要修改 TASK-004 冻结的 Router/NodeStorage/Peer 语义时。

## Forbidden

- 保留或新增旧公共入口（`bootstrap::start`、`Server::serve`、双入口并存）、兼容 alias/shim。
- 在 TASK-005 完成前发布旧新双公共入口；切换后保留任何旧路径残留。
- 修改 Router/Peer 内部语义、心跳门禁逻辑、KvStore 行为、协议与错误分类；新增注释、依赖、故障注入、mock、冒烟测试。
- 承担 TASK-006 的系统性测试迁移或活文档修改。

## Verification

- V1：C1 → bind 行为：集成测试 `server/tests/server.rs` 断言占用端口时 `Server::bind` 返回 `BindError`、source 链含 `io::ErrorKind::AddrInUse`，且不创建目录/不触碰 Scheduler；`bind` 后 `client_addr` 反映实际端口；bind-only 丢弃无副作用。同模块树单元测试可核对私有 Client/Peer/Network 分类；不得在独立 crate 匹配内部变体。
- V2：C2/C4 → run 生命周期：正常 shutdown 后 `run` 返回 `Ok` 且 client/listener 停止；启动失败（真实拓扑超时/不可达成员）经统一收尾后返回 `RunError`（source 链可辨类别）；`NodeStorage::start` 失败路径复用同一收尾；store 心跳无业务请求时仍检查组故障（以真实组停止场景或代码审查核验）。
- V3：C5 → `grep`：`server/src` 除 `bin/server.rs` 外无 anyhow；`lib.rs` 导出面恰为六符号；`bootstrap::start`/`Server::serve`/`BootstrapError` 公共引用零残留。
- V4：C3 → bootstrap 单测迁移后全部通过：Initialize/Join 分流按 `config.cluster.bootstrap` 与本地持久化事实（重启恢复场景用真实已有目录构造 `region_has_state=true`）；装配失败保留来源。
- V5：架构合规 → 源码检查：bootstrap 内无 Peer 启动/PeerServer/Raft 操作；`NodeStorage::start` 是唯一 Peer 启动入口；run 在任何 Peer 创建前取得 NodeStorage；统一收尾路径唯一。
- V6：`cargo test --locked -p server` 全部通过（过渡迁移后）。

## Required Evidence

- 修改文件与符号列表（2026-10-21 实施）：
  - `server.rs`：`BindError`/私有 `BindErrorSource`、`RunError`/私有 `RunFailure`、`ExitEvent`、`Server::{bind, client_addr, run}`、私有 `finalize_stop/heartbeat_exit/peer_exit`、心跳健康检查、bind/advertise helper；删除 `Server::new/serve` 与库内 anyhow。
  - `bootstrap.rs`/`bootstrap/node.rs`：`AssembledNode`、`assemble`、裁剪后的 `BootstrapError`、只构造资源与 `region_has_state` 启动计划的 `bootstrap_node`；删除 `bootstrap::start` 的启动编排。
  - `lib.rs` 六符号导出；`bin/server.rs` 改 `Config::load → Server::bind → run(ctrl_c)`。
  - C6 测试最小迁移：`tests/server.rs` 与 `tests/unit/{bootstrap,server,server/cluster,service/kv,server/raft,context,node,peer}.rs`。
- 执行的命令与结果：
  - V1：集成 bind 冲突/ephemeral port/network rejection 通过；bind 不建目录、不触发 Scheduler，公开面不匹配内部变体。
  - V2/V4/V6：主模型最终复跑 `cargo test --locked -p server && cargo clippy --locked --workspace --all-targets -- -D warnings && cargo +nightly fmt -p server -- --check`，198 passed/0 failed（4 suites）、clippy 0 warnings、fmt 通过。正常 shutdown、启动失败统一收尾、Initialize/Join、TaskSet 监督与心跳健康路径均由测试/源码审阅覆盖。
  - V3/V5：主模型检索 `server/src` 无 anyhow、无 `expect(dead_code/unused_imports)` 残留；`lib.rs` 恰导出六符号；无 `bootstrap::start`、`crate::start`、`Server::serve/new` 旧公共入口；bootstrap 无 PeerServer/listen/Raft 操作，run 收尾路径唯一。
- Contract deviation：
  1. C6 初稿遗漏 `tests/unit/context.rs`、`tests/unit/node.rs`、`tests/unit/server/raft.rs` 三个编译必需调用方，已补入 C6。
  2. 旧“外部预杀 PeerServer 再交给 Server”的测试依赖已消失注入点；改为真实 PeerServer 正常退出 + `peer_exit` 监督映射测试，新增真实任务取消映射 `RunFailure::PeerCancelled`；transport 分支以源码审阅验证。
  3. `cluster.rs` 中需直接消费 `NodeStorage::{txn,range}`/组级测试能力的用例走显式 Node fixture；服务级 bind/run 语义由集成测试覆盖，最终清理归 TASK-006。
  4. bootstrap retry/identity 测试完成信号按新 run 心跳时序改为真实 proxy 心跳/前缀与本地 leader 语义断言；两个慢响应用例等待预算 5s→30s，生产常数不变。
  5. 主模型验收发现运行期 PeerServer transport/cancel 退出首版仍 panic，已修复为 `RunError::{PeerTransport,PeerCancelled}` 来源链并复跑全量验证。
- 与真实代码冲突的上游假设：none。

## Stop Conditions

- TASK-004 交付的前置（start/stop/check_raft_groups/tasks、PeerStartMode、过渡路径）在源码中不存在或行为不符。
- 切换公共入口需要 workspace 内其他 crate 的连带修改（超出本契约 Allowed）。
- `RunError` 不透明性与既有测试的类别断言出现不可调和冲突。
- ADR-061、Spec、`error-handling.md` 或 invariants 对同一行为出现来源冲突。
