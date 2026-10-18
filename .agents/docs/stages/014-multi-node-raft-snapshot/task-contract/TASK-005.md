# Task Contract：拓扑发现、PeerNode 与 StoreMeta 成员

## Status

COMPLETED

已通过 READY 门禁。

## Task

- ID：TASK-005
- Source：[任务列表 TASK-005](../tasks/todo.md#task-005)，修订 1。
- Result：每个节点从 Scheduler 获得一致的目标拓扑，并以 PeerNode 映射描述 Region 成员。

## Authority Sources

- Repository policy：`/home/zmy/work/k8s/KubeMeta/AGENTS.md`。
- ADR：[ADR-054](../docs/adr/ADR-054-multi-node-raft-network-snapshot.md) D02、D03、D07。
- Spec：[Spec](../spec/multi-node-raft-snapshot.md) R01、AC01、AC02、AC06。
- Interfaces：[interfaces](../spec/interfaces.md) S2.1、S2.2、S4.1（PeerNode 定义）、S4.3。
- Depends on：TASK-003（N peer Bootstrap/GetRegion 服务）、TASK-004（双 socket/配置）。
- Input Revisions：ADR-054 2026-10-18；Spec 修订 1；interfaces 修订 1；Plan 修订 1；Task 修订 1。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-005/AC-01 | C2、C3 / P1 | V1 |
| TASK-005/AC-02 | C2 / P2 | V2 |
| TASK-005/AC-03 | C2、C3 / P3 | V3 |
| TASK-005/AC-04 | C1、C4 / P4 | V4 |
| TASK-005/AC-05 | C2～C4 / P5 | V5 |
| TASK-005/AC-06 | C1 / P6 | V6 |

## Change Targets

### C1：PeerNode 类型与出口

- File：`server/src/raft.rs`（修改）、`server/src/lib.rs`（修改）。
- Type / Structure：新增 `pub struct PeerNode { pub(crate) store_id: u64, pub(crate) peer_url: String }`，derive `Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize`；`server/src/lib.rs` 增加 `pub use raft::{PeerNode, RaftStartError};`。
- Function / Method：不适用。
- Current Behavior：`TypeConfig::Node = openraft::BasicNode`；无 PeerNode。
- Target Behavior：PeerNode 可 serde 往返，作为后续 TypeConfig::Node 与成员映射的共同类型；字段保持 crate 内可见；不改变 `RaftStartError` 现有变体（由 TASK-008 迁移）。
- Interface：I1。

### C2：Scheduler 控制面查询

- File：`server/src/scheduler.rs`（修改）。
- Type / Structure：新增 `PeerInput { peer_id, store_id }`、`StoreRecord { store_id, client_url, peer_url }`、`RegionRoute { region_id, start_key, end_key, epoch, peers, leader, leader_term }`；`BootstrapInput` 改为 `{ store_id, region_id, peers, start_key, end_key, epoch }`。
- Function / Method：新增 `Client::get_region`、`get_region_by_id`、`get_all_stores`、`get_store`、`is_bootstrapped`；`Client::bootstrap` 发送完整 peers。
- 补充对象：`ControlPlaneOperation` 增加 GetRegion/GetAllStores 变体与 Display 分支；Error 增加 is_region_not_found/already_bootstrapped_region_id 结构化访问，保留查询失败操作上下文，不改变错误分类。
- Current Behavior：无这些查询方法；`BootstrapInput` 单 peer；`bootstrap` 只发送一个 peer。
- Target Behavior：查询携带 cluster header，校验 envelope/route/store；bootstrap peers 按 peer_id 升序；`AlreadyBootstrapped` 可识别并由调用方走 GetRegion 恢复；错误保留现有 `Error` 分类。
- Interface：I2。

### C3：启动发现与拓扑成形

- File：`server/src/bootstrap.rs`（修改）。
- Type / Structure：`start` 的 Scheduler 段；新增私有拓扑选择/等待 helper。
- Function / Method：`start`。
- Current Behavior：每节点自行 `AllocId(2)` 取得 region+peer，单 peer Bootstrap；`AlreadyBootstrapped` panic。
- Target Behavior：所有节点先 `GetMembers`/`AllocId(1)`/`PutStore`；bootstrap 节点等待 `GetAllStores` 恰好 `replicas` 个 Store，`AllocId(1 + replicas)`，按 store_id 升序配对，Bootstrap 完整 N peers（按 peer_id 升序）；非 bootstrap 节点轮询 GetRegion 找到自己的 store_id/peer_id，用 GetAllStores 构造完整 PeerNode 映射；找不到自己、多余/缺少 Store 返回 `BootstrapError::Topology`；`AlreadyBootstrapped` 时用 GetRegion 校验 store 集合与 range/epoch，匹配采纳既有映射，不匹配失败且不覆盖。
- Interface：I3。

### C4：RegionMeta/StoreMeta 成员

- File：`server/src/node/global_ctx.rs`（修改）、`server/src/node.rs`（必要的构造/测试支持）。
- Type / Structure：`RegionMeta` 新增 `peers: BTreeMap<u64, PeerNode>`；新增 `RegionMeta::with_peers(...)`；`RegionMeta::interval` 保持单 peer 测试默认（`PeerNode { store_id: 0, peer_url: "" }`）。
- Function / Method：`RegionMeta::with_peers`、`RegionMeta::interval`、`StoreMeta::add_region`。
- Current Behavior：RegionMeta 只有 `peer_id`；StoreMeta 只校验区间。
- Target Behavior：`add_region` 校验 peers 非空、包含本地 peer_id、peer_id/store_id 唯一、多 peer URL 非空；真实本地 PeerNode 的 store_id 必须等于 StoreMeta.store_id，校验全部先于写入。保留单 peer 默认 PeerNode 的既有显式测试描述；生产真实映射不得借此绕过归属一致性。
- Interface：I4。

## Preconditions

- TASK-003 已提供 N peer Bootstrap/GetRegion 服务；TASK-004 已提供双 socket 与配置。
- Scheduler `GetAllStores`/`GetStore`/`GetRegion`/`IsBootstrapped` schema 存在；`Store.peer_url` 由 `PutStore` 登记。
- 本任务不启动 Raft；`Peer::start` 由 TASK-008 迁移。

## Postconditions

- P1：bootstrap 节点等待 N Store、分配 1+N ID、写入完整 peers。
- P2：非 bootstrap 节点得到相同 PeerNode 映射；缺失/多余/找不到自己具名失败。
- P3：AlreadyBootstrapped 可恢复且不覆盖；拓扑不匹配失败。
- P4：PeerNode 可 serde 往返；RegionMeta/StoreMeta 成员校验通过。
- P5：bootstrap/join 的 StoreMeta 与 Scheduler 记录一致。
- P6：PeerNode 为 crate 可达公共类型；不引入 node→scheduler DTO 依赖。

## Owns

- C1～C4；`server/tests/unit/bootstrap.rs`、`server/tests/unit/node/global_ctx.rs`、`server/tests/unit/scheduler.rs` 的受影响 fixture；`server/tests/unit/scheduler/test_support.rs` 仅补既有真实 Scheduler Proxy 的 get_all_stores 转发与调用记录。

## Does Not Own

- `TypeConfig::Node`/NetworkFactory（TASK-006）；Raft 启动/成形（TASK-008）；peer listener（TASK-007）；心跳/NotLeader（TASK-012/013）。
- Scheduler 服务/持久化（TASK-002/003）；Config schema（TASK-004）。

## Invariants

- Scheduler 是拓扑与 ID 分配权威；`peer_id`/`store_id` 唯一且有效。
- Peers 按 peer_id 升序规范化；Range/epoch 固定 `[/registry/, /registry0)`、`(1,1)`。
- 单节点 `replicas=1` 与现有测试装配保持；fresh-start 不恢复旧数据。
- `PeerNode` 字段保持 crate 内可见；不新增 Scheduler DTO 到 node 的依赖。

## Interfaces

- Consumes：TASK-003 的完整 peers 服务；TASK-004 的 `Config.cluster`/peer socket；Scheduler `Store.peer_url`。
- Produces：`PeerNode`、`StoreRecord`、`RegionRoute`、`BootstrapInput.peers`、`RegionMeta.peers`。
- I1 Changes：新增 PeerNode；`server/src/lib.rs` re-export。
- I2 Changes：新增查询方法与领域映射；`BootstrapInput` 改多 peer。
- I2 补充：ControlPlaneOperation 新增 GetRegion/GetAllStores；既有错误返回类型不变。bootstrap 查询失败使用对应 operation；公开枚举实际调用由 rust-analyzer references 核对，涉及 bootstrap.rs、lib.rs re-export 与 bootstrap 测试，无其他匹配调用方。
- I3 Changes：启动发现流程与 `BootstrapError::Topology` 使用。
- I4 Changes：`RegionMeta` 增加 peers；`StoreMeta::add_region` 校验。
- I4 Callers：`NodeStorage::create_peer` 消费 RegionMeta；`Peer::new`/`Peer::start` 由 TASK-008 迁移；测试 fixture 同步。

## Allowed

- 修改 C1～C4 及对应测试；私有 helper、等待/退避实现由执行者决定（必须有界、具名错误）。
- 在 `node.rs` 中做保持编译所需的最小构造/测试支持调整。

## Ask First

- 需要修改 `TypeConfig`、Raft 启动、peer listener 或心跳。
- 需要新增 Scheduler proto/RPC 或改变 `GetRegion`/`GetAllStores` 响应。
- 需要让 node 依赖 Scheduler DTO。

## Forbidden

- 用静态配置文件替代 Scheduler 拓扑；每节点自行分配 region/peer。
- 在 store 集合不匹配时静默选择子集或覆盖 Bootstrap。
- 让 `RegionMeta` 保存不完整 peers；允许重复 peer_id/store_id。
- 启动 Raft、listen peer、发送心跳或修改 TypeConfig。
- 修改 Scheduler 持久化/服务实现。

## Verification

- V1：C2/C3 → `server/tests/unit/bootstrap.rs` 的 N=3 等待/分配/配对/peer 顺序；缺少/多余 Store 失败。
- V2：C2 → 非 bootstrap 发现、找不到自己、完整 PeerNode 映射；N=1 回归。
- V3：C2/C3 → AlreadyBootstrapped 采纳匹配记录、拒绝不匹配；不覆盖。
- V4：C1/C4 → PeerNode serde、`RegionMeta::with_peers`、重复/缺失/空 URL 校验、单 peer 默认。
- V5：C2～C4 → bootstrap/join 映射与 Scheduler 记录一致；集成后 `cargo test -p server`。
- V6：C1 → `PeerNode` 从 crate 根可达；node 不引用 `scheduler::PeerInput`。

## Required Evidence

- 修改：raft.rs PeerNode、lib.rs re-export；scheduler.rs 的 Client查询/BootstrapInput/PeerInput/StoreRecord/RegionRoute/ControlPlaneOperation 与 decode_store/decode_route/结构化错误访问；bootstrap.rs 的 DiscoveredRegion、bootstrap_topology/adopt_existing/join_topology/wait_for_stores/wait_for_region；global_ctx.rs 的 RegionMeta/StoreMeta 校验；授权 bootstrap/global_ctx/scheduler 测试与最小代理转发。
- V1～V6：2026-10-18 `cargo test -p server` 退出0，120库+12真实socket集成通过（artifact://41）；N=3完整拓扑、缺少/超出Store、join/N=1、AlreadyBootstrapped匹配采纳/不匹配拒绝、真实serde与本地成员归属门禁均通过。主 agent 已读成员装配与启动流程，node 未引入 Scheduler DTO；公开枚举引用经 rust-analyzer 核对。
- R1Reviewer 最终合并审查通过；导入误删与本地Store归属漏洞均已修复并定向复核。执行者按用户要求从 TopologyDiscovery 更换为 TopologyReassigned，前者无写入。
- Contract deviation：补纳入既有真实Scheduler代理GetAllStores转发、公开错误操作上下文枚举，已补齐契约与差异表；无协议/错误分类变化。错误上游假设：none。

## Stop Conditions

- Scheduler 现有 GetRegion/GetAllStores 响应无法表达完整 peers。
- Store 集合等待/AlreadyBootstrapped 恢复存在无法确定的竞态，需要上游语义。
- 需要修改 TypeConfig/Raft 启动/listener 才能完成。
