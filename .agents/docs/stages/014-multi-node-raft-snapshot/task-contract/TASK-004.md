# Task Contract：Config、双 socket 与通告

## Status

COMPLETED

已通过 READY 门禁。

## Task

- ID：TASK-004
- Source：[任务列表 TASK-004](../tasks/todo.md#task-004)，修订 1。
- Result：节点在任何 Scheduler 副作用前 bind client/peer 两个 socket，并正确通告 peer_url。

## Authority Sources

- Repository policy：`/home/zmy/work/k8s/KubeMeta/AGENTS.md`。
- ADR：[ADR-054](../docs/adr/ADR-054-multi-node-raft-network-snapshot.md) D02、D03、D07。
- Spec：[Spec](../spec/multi-node-raft-snapshot.md) R01/R03、AC01、AC04。
- Interfaces：[interfaces](../spec/interfaces.md) S1.1、S1.2。
- Depends on：TASK-001。
- Input Revisions：ADR-054 2026-10-18；Spec 修订 1；interfaces 修订 1；Plan 修订 1；Task 修订 1。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-004/AC-01 | C1 / P1 | V1 |
| TASK-004/AC-02 | C2 / P2 | V2 |
| TASK-004/AC-03 | C3 / P3 | V3 |
| TASK-004/AC-04 | C1、C2 / P4 | V4 |
| TASK-004/AC-05 | C2 / P5 | V5 |

## Change Targets

### C1：配置 schema 与兼容入口

- File：`server/src/config.rs`（修改）、`server/config/config.toml`（修改）。
- Type / Structure：`NetworkConfig` 新增 `peer_listen_address: SocketAddr`；`Config` 新增 `ClusterConfig { replicas: u32, bootstrap: bool }` 与 `RaftConfig { snapshot_logs, snapshot_chunk_bytes, max_payload_entries, install_snapshot_timeout_ms, region_start_timeout_ms }`（默认 1000、1 MiB、64、30000、60000）；`Config::new` 保持现有 6 参数签名与单节点默认；新增 `pub(crate) fn new_cluster(...)`；`Config::load` 读取 `[network].peer_listen_address`、`[cluster]`、`[raft]`。
- Function / Method：`Config::new`、`Config::new_cluster`、`Config::from_toml`、`Config::load`。
- Current Behavior：只有 client listener 与 `peer_url` 字符串；无 cluster 拓扑配置。
- Target Behavior：旧单节点 TOML 可加载（`cluster` 缺省 `{replicas:1,bootstrap:true}`、`peer_listen_address` 缺省 `127.0.0.1:0`、`[raft]` 缺省按上述值）；多节点通过 `new_cluster`/TOML 配置；`replicas >= 1`；`RaftConfig` 是唯一 schema 来源，TASK-006/008/010 只消费，不重复定义配置键；不改变 `Config::with_heartbeat_intervals`。
- Interface：I1。

### C2：双 socket bind 与 peer 通告

- File：`server/src/bootstrap.rs`（修改）。
- Type / Structure：新增 `bind_peer_socket(network) -> std::io::Result<TcpSocket>`、`advertised_peer_url(network, local_addr) -> String`；修改 `network_violation`、`start`。
- Function / Method：`bind_peer_socket`、`advertised_peer_url`、`network_violation`、`start`。
- Current Behavior：只 bind client socket；`peer_url` 只用于 `PutStore`；端口 0 一律拒绝。
- Target Behavior：`start` 在 Scheduler 发现/分配/PutStore 前 bind client 与 peer socket；双 0 时按 peer listener 实际绑定端口生成 peer_url；`peer_url=0` 且 `peer_listen_address` 非 0 时拒绝；保留 http scheme/URL 检查；不 listen。过渡态：B 波次只 bind，peer socket 由 `bootstrap::start` 持有并交给 TASK-007 接线，禁止丢弃/重建；TASK-007 完成前该 socket 不 listen、不作为可运行交付。
- Interface：I2。

### C3：启动错误

- File：`server/src/bootstrap.rs`（修改）。
- Type / Structure：`BootstrapError` 新增 `BindPeer { address, source }`、`ListenPeer { address, source }`、`Topology { reason }`。
- Function / Method：不适用。
- Current Behavior：只有 `BindClient`/`PrepareDirectory`/`RocksDb`/`Region`/`RegionTimeout`/`Network`/`Scheduler`。
- Target Behavior：bind/配置推导失败保留地址与来源；拓扑失败由 TASK-005 使用 `Topology`；不把 peer server 运行期错误塞进 `BootstrapError`。
- Interface：I3。

### C4：测试与装配迁移

- File：`server/tests/unit/config.rs`、`server/tests/unit/bootstrap.rs`、`server/src/node.rs` 的 `test_support::configs`（修改）；`server/tests/server.rs::test_network_rejections` 仅删除失效的旧端口 0 文案绑定用例。
- Type / Structure：不适用。
- Function / Method：测试 fixture。
- Current Behavior：测试使用 `Config::new` 单节点配置。
- Target Behavior：单节点 fixture 继续使用 `Config::new`；多节点 fixture 使用 `new_cluster`；不提前 listen。
- Interface：I4。

## Preconditions

- TASK-001 完成；ADR/Spec 已接受。
- 现有 `Config::load`/`Config::new` 调用方可定位；`server/config/config.toml` 是部署输入。
- `peer_url` 的 Scheduler 注册/校验仍由 TASK-005 负责。

## Postconditions

- P1：配置 schema 支持单/多节点；旧单节点 TOML 默认可用；`Config::new` 公开签名不变。
- P2：client/peer socket 在任何 Scheduler 副作用前 bind；双 0 动态端口可推导；非法组合具名拒绝。
- P3：新增错误变体保留来源；不改变现有错误优先级。
- P4：单节点测试装配回归；不提前 listen。
- P5：`network_violation` 不再一律拒绝 peer_url 端口 0。

## Owns

- `server/src/config.rs`、`server/config/config.toml`、`server/src/bootstrap.rs` 的 bind/start 顶层、`server/tests/unit/config.rs`、`server/tests/unit/bootstrap.rs`、`server/src/node.rs::test_support::configs`；`server/tests/server.rs::test_network_rejections` 仅限 C4 指定的旧用例删除。

## Does Not Own

- Scheduler 发现/PutStore/Bootstrap（TASK-005）；peer listener 启动与 Raft 服务（TASK-007）；Raft 成形（TASK-008）；Server 心跳/客户端 listener（TASK-012）。

## Invariants

- bind 先于任何 Scheduler 副作用；listen 不得在本任务发生。
- 动态端口只由实际 bind 结果推导；不允许猜测或替换为其他端口。
- 旧单节点 `Config::new` 公开签名与默认行为保持。
- 配置解析错误保留 TOML 原生错误；不新增命令行/环境变量覆盖。

## Interfaces

- Consumes：现有 `ConfigLoadError`、`TcpSocket`、`BootstrapError`。
- Produces：`peer_listen_address`、`ClusterConfig`、`new_cluster`、`bind_peer_socket`、`advertised_peer_url`。
- I1 Changes：`Config` 新增私有 `cluster` 字段与 `new_cluster`；`NetworkConfig` 新增字段；`Config::new` 不变。
- I2 Changes：`start` 增加 peer bind；`network_violation` 规则按 S1.1。
- I3 Changes：新增错误变体；`BootstrapError::Region` 等保持。
- I4 Changes：测试 fixture 迁移；不修改生产 `start` 的 Scheduler 调用顺序。

## Allowed

- 修改 C1～C4；私有 helper、错误消息和测试组织由执行者决定。
- 为保持配置兼容所需的最小 `node::test_support` 调整。

## Ask First

- 需要修改 `Config::new` 公开签名、新增公共配置类型、改变旧 TOML 兼容策略。
- 需要在本任务 listen peer 或启动 Raft/Server 任务。

## Forbidden

- 在 Scheduler 副作用后 bind；提前 listen peer；把 peer listener 启动放进本任务。
- 一律拒绝 peer_url 端口 0；用 client listener 端口冒充 peer 端口。
- 修改 scheduler、raft、service、client/go 或生成物。
- 新增命令行/环境变量配置来源。

## Verification

- V1：C1 → `server/tests/unit/config.rs` 的单节点旧 TOML、`[cluster]` 缺省、多节点 `new_cluster`、`replicas=0` 拒绝。
- V2：C2 → `server/tests/unit/bootstrap.rs` 的双 0 动态端口、`peer_url=0` + 非 0 listener 拒绝、http scheme 检查、client/peer bind 顺序。
- V3：C3 → bind 失败保留地址/来源；`Topology` 可由 TASK-005 构造；运行期错误不进 BootstrapError。
- V4：C4 → 现有单节点测试装配通过；不 listen。
- V5：C2 → `network_violation` 不再拒绝 peer_url 端口 0；相关旧测试更新为行为断言。
- 集成后运行 `cargo test -p server`。

## Required Evidence

- 修改：config.rs 的 ClusterConfig/RaftConfig/NetworkConfig 与 new_cluster/from_parts/默认反序列化 helpers；bootstrap.rs 的 bind_peer_socket/advertised_peer_url/network_violation/start/BootstrapError；config.toml；授权 config/bootstrap 测试与失效集成用例删除。Config::new 签名不变，node.rs fixture 无需修改。
- V1～V5：2026-10-18 `cargo test -p server` 退出0，120库+12真实socket集成（132项）通过，artifact://41；覆盖部分配置覆盖/未知字段/replicas=0、双动态端口推导、绑定失败保留来源且先于Scheduler副作用、单节点行为。R1Reviewer 最终合并审查通过。
- Contract deviation：最小补纳入 tests/server.rs 旧端口0文案绑定用例删除，已获主 agent 写集授权并同步差异表；new_cluster 的 cfg(test) 符合生产Config::load/测试构造边界。错误上游假设：none。

## Stop Conditions

- 旧单节点 TOML 无法在保持 `Config::new` 的情况下兼容。
- 动态端口推导与 Scheduler `PutStore` 的 URL 校验冲突。
- 需要修改 Scheduler/Raft/Server 生命周期才能完成 bind 顺序。
