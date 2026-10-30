# 启动模块清理规范

## 1. 范围

本规范约束 Server 启动装配路径及其 meta 领域类型：

- `server/src/command/meta.rs`
- `server/src/command.rs`
- `server/src/command/control.rs`
- `server/src/command/heartbeat.rs`
- `server/src/command/codec/control.rs`
- `server/src/command/codec/heartbeat.rs`
- `server/src/bootstrap.rs`
- `server/src/bootstrap/{identity,node,topology}.rs`
- 受类型迁移影响的 `server/src/{bootstrap,scheduler,node,peer,context}.rs`
- `server/tests/unit/**` 与 `server/tests/server.rs` 中引用旧类型或模块路径的测试

不涉及 `protos/`、`scheduler/`、`client/go/`、配置 schema、服务响应字段或持久化身份文件格式。

## 2. 类型单一正本

### R1：meta 类型只保留一份定义

`command/meta.rs` 必须提供与 `protos/kubemeta/meta.proto` 同名的类型，字段名与 proto 一致：

| proto | Rust |
|---|---|
| `RegionEpoch` | `RegionEpoch { version, conf_ver }` |
| `Interval` | `Interval { start_key, end_key }` |
| `Peer` | `Peer { peer_id, store_id }` |
| `Store` | `Store { store_id, client_address, peer_address }` |
| `StoreState` | `enum StoreState { Unspecified, Up }` |
| `Region` | `Region { region_id, range, epoch, peers }` |
| `RegionRoute` | `RegionRoute { region, leader, leader_term }` |
| `RegionContext` | `RegionContext { region_id, epoch }` |
| `KeyInterval` | `KeyInterval { start_key, end_key: Option<Bytes> }` |
| `KeyRange` | `enum KeyRange { PointKey(Bytes), Interval(KeyInterval) }` |

必需 message 字段非 `Option`；`leader`、`leader_term`、`end_key` 按 proto 可缺省。`RegionEpoch::default()` 保持 `{1,1}`。

### R2：删除重复表示

生产代码与测试不得再引用：

- `command::PeerIdentity`
- `command::StoreRecord`
- `command::CommandMeta`
- 扁平 `command::RegionRoute`
- `kv::KeyRange` 与 `kv::KeyRange::{Point, Interval{start,end}}`

`KeyRange` 只保留 `command/meta.rs` 的 `PointKey`/`Interval(KeyInterval)`。`Peer` 与 `crate::peer::Peer` 的命名冲突只允许在导入处使用局部别名；不在 `command` 增加第二个名字。

### R3：字段路径

`RegionRoute` 消费方使用 `route.region.region_id`、`route.region.range`、`route.region.epoch`、`route.region.peers`；leader 与 term 仍为 `route.leader`、`route.leader_term`。不得为扁平访问增加转发方法。

### R4：codec 边界

`decode_route` 在构造 `RegionRoute` 前完成现有校验：region/range/epoch 必须存在；区间非空；peer 与 store id 唯一；leader 属于成员。`decode_store`、`encode_bootstrap`、心跳编码与控制面解码只替换类型名，不放宽字段校验。`StoreState` 解码继续只接受 `Up`，`Unspecified` 与未知值都拒绝。

### R5：KeyRange 唯一正本与日志编码

`KeyRange`/`KeyInterval` 只保留 `command/meta.rs` 定义；旧 `kv::KeyRange`、旧 re-export 与 `#[allow(dead_code)]` 删除。`RangeCommand`/`ValidatedRange` 的正规化、点读/区间语义、资源边界与错误判定不变。新增回归测试证明三点：

1. 点读、有界区间、无界区间的新旧 bincode 编码字节一致；
2. 旧字节可由新类型解码；
3. 新字节可由旧镜像类型解码。

若编码不一致，迁移停止，不得以“beta 不兼容”放行。

## 3. bootstrap 分层

### R6：根模块职责

`bootstrap.rs` 只保留：

- `prepare_bind`、`restore_address`、`reject_existing_business_data`
- `assemble` 的编排
- `AssembledNode`、`PreparedBind`
- `BootstrapError`、`CONTROL_PLANE_DEADLINE`、`STORE_ID_COUNT`
- `check_cancelled`、`blocking`、`persist_identity_async`
- 测试模块声明

### R7：拓扑子模块

`bootstrap/topology.rs` 拥有：

- `DiscoveredRegion`
- `bootstrap_topology`、`adopt_existing`、`join_topology`
- `discover_route`、`verify_allocated_store`、`verify_bound`
- `wait_for_stores`、`wait_for_region`
- `REGION_START`、`REGION_END`、`INITIAL_EPOCH`、`TOPOLOGY_WAIT_TIMEOUT`、`TOPOLOGY_POLL_INTERVAL`

子模块只通过 `super::{blocking,check_cancelled,BootstrapError}` 与 crate 白名单依赖访问父级；不得依赖 `server`，不得 spawn 或 listen。

### R8：身份与资源子模块

`bootstrap/identity.rs` 与 `bootstrap/node.rs` 职责不变。身份文件字段顺序、magic/version、原子写顺序不变；`bootstrap_node` 的目录准备、`SharedStorage::open`、`region_has_state` 与启动计划规则不变。

## 4. 行为冻结

以下语义必须保持：

1. `CONTROL_PLANE_DEADLINE=10s`；拓扑等待上限 `5s`、轮询 `50ms`，不得续期。
2. 无身份且业务目录非空时拒绝；仅允许残留 `store-identity.bin.tmp`。
3. 首次身份先持久化 `Allocated`，确认拓扑后持久化 `Bound`；`Bound` 重启先核对 cluster、完整 Region/Store/peer/地址映射。
4. `PutStore` 同 ID 同地址幂等；冲突具名失败。
5. `Bootstrap` 返回 `AlreadyBootstrapped` 时仅在匹配校验通过后采纳；不匹配拒绝。
6. peer listener 先于 Raft 组启动；`NodeStorage::start` 先 stage 全部组，再逐组 start/register。
7. 所有等待路径保持取消优先；取消产生 `BootstrapError::Canceled`，不转成拓扑错误。
8. `BindError`/`RunError`/`BootstrapError` 的公开分类与 source 链不变。

## 5. 测试与验证

- 迁移测试导入与字段路径，不放宽断言。
- 不新增注入、模拟或冒烟测试。
- 必须通过：
  - `cargo fmt --all -- --check`
  - `cargo clippy --workspace --all-targets -- -D warnings`
  - `cargo test -p server`
  - `cargo test -p scheduler`
  - `go test ./...`（client/go）
- 文档链接与 INDEX 检查按仓库规则执行并记录本次结果。

## 6. 非目标

- 不改变 Raft 日志字节；若兼容测试失败，迁移停止。
- 不改变 etcd/native API 子集、Scheduler 行为、proto 字段或 Go 客户端。
- 不新增启动校验、重试、缓存或状态机。
- 不拆分 `server.rs` 的监听、readiness 或停止流程。
