# Task Contract：Raft wire proto 与出站网络

## Status

COMPLETED

已通过 READY 门禁。

## Task

- ID：TASK-006
- Source：[任务列表 TASK-006](../tasks/todo.md#task-006)，修订 1。
- Result：OpenRaft 可通过真实 gRPC 向 PeerNode 发送 vote/append/install_snapshot，并正确映射错误。

## Authority Sources

- Repository policy：`/home/zmy/work/k8s/KubeMeta/AGENTS.md`。
- ADR：[ADR-054](../docs/adr/ADR-054-multi-node-raft-network-snapshot.md) D04、D07。
- Spec：[Spec](../spec/multi-node-raft-snapshot.md) R05、AC06～AC08。
- Interfaces：[interfaces](../spec/interfaces.md) S4.1、S4.2、S5.1、S5.2。
- Depends on：TASK-005（PeerNode、StoreMeta 成员）。
- Input Revisions：ADR-054 2026-10-18（含用户批准 D09/D10）；Spec 修订1附AC08受信前提；interfaces修订2附S5.2受信前提；Plan/Task修订1。按用户“负载保证不会超出16MiB”重新核验READY，保留多entry拆分、配置输入与线格式。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-006/AC-01 | C1 / P1 | V1 |
| TASK-006/AC-02 | C2 / P2 | V2 |
| TASK-006/AC-03 | C3 / P3 | V3 |
| TASK-006/AC-04 | C4 / P4 | V4 |
| TASK-006/AC-05 | C5 / P5 | V5 |
| TASK-006/AC-06 | C1～C5 / P6 | V6 |

## Change Targets

### C1：Raft proto 与生成

- File：`protos/kubemeta/raft.proto`（新增）、`crates/kubemeta-proto/build.rs`（修改）。
- Type / Structure：`kubemeta.Raft` 服务；`RaftEnvelope { cluster_id, region_id, from_peer_id, to_peer_id }`；三组 Request/Response，均含 envelope + bytes payload。
- Function / Method：Vote/AppendEntries/InstallSnapshot 三 unary RPC。
- Current Behavior：无 Raft 数据面 proto。
- Target Behavior：生成 Rust Raft server/client；Go 生成列表不加入；proto 字段编号按 interfaces S5.1。
- Interface：I1。

### C2：PeerNode TypeConfig 与工厂

- File：`server/src/raft.rs`（修改）。
- Type / Structure：`TypeConfig::Node = PeerNode`；`NetworkFactory` 持有 `cluster_id`、`region_id`、`self_peer_id`；`create_raft` 增加 `cluster_id` 与 `raft_config: &crate::config::RaftConfig` 参数；SnapshotData 保持 tokio::fs::File（由 TASK-010 切换）。
- Function / Method：`create_raft`、`RaftGroup::raft` 保持；`start_single_voter` 不在本任务迁移。
- Current Behavior：`BasicNode`；unit `NetworkFactory`；`create_raft(peer_id, region_id, storage)`。
- Target Behavior：NetworkFactory 可构造带真实信封的 Network；所有 `create_raft` 调用方迁移到新签名；不改变 Raft 启动/成形。
- Interface：I2。

### C3：出站 RPC 与远端错误

- File：`server/src/raft/net.rs`（修改）。
- Type / Structure：`RaftNetworkFactory<TypeConfig>`、`RaftNetwork<TypeConfig>` 实现。
- Function / Method：`new_client`、`vote`、`append_entries`、`install_snapshot`。
- Current Behavior：三个 RPC 返回 `NetworkError`/不可达。
- Target Behavior：构造 envelope（cluster/region/from/to），bincode 请求；vote/append 响应编码 `Result<Response, Fatal<u64>>`，客户端重建 `RaftError::Fatal` 后包 `RemoteError`；install_snapshot 响应编码 `RaftError<u64, InstallSnapshotError>`；连接/超时/解码错误按 C4。
- Interface：I3。

### C4：错误映射与 PayloadTooLarge

- File：`server/src/raft/net.rs`（修改）。
- Type / Structure：不适用。
- Function / Method：`RaftNetwork` 三个方法。
- Current Behavior：无分类。
- Target Behavior：连接拒绝/reset/Unavailable → `Unreachable`；deadline → `Timeout`（带 RPCTypes/self id/target/hard TTL）；解码/错投 → `Network`；append 编码后的实际发送长度（bincode + prost 信封）超限 → `PayloadTooLarge` + entries hint；每次 RPC 使用 `RPCOption.hard_ttl`。
- 受信前提：用户保证单条日志完整编码请求含信封不超16MiB；C4超限拆分对应多entry请求，不新增单条违规输入的退避/fail-fast分支，不编写违反该前提的单条测试。
- Interface：I3。

### C5：出站限额

- File：`server/src/raft/net.rs`、`server/src/raft.rs`（修改）。
- Type / Structure：消费 TASK-004 的 `RaftConfig` 字段（`snapshot_chunk_bytes`、`max_payload_entries`、`install_snapshot_timeout_ms`），映射到 `openraft::Config` 的 `snapshot_max_chunk_size`、`max_payload_entries`、`install_snapshot_timeout`；tonic client 的 max encoding/decoding。
- Function / Method：`create_raft` 的 Config 构造；Network client 构造。
- Current Behavior：`SnapshotPolicy::Never`、默认 chunk/entries/timeout。
- Target Behavior：16 MiB 消息上限、`max_payload_entries = 64`、1 MiB chunk、`install_snapshot_timeout = 30 s`；不新增配置键，只消费 `RaftConfig`；出站 client 显式设置 max encoding/decoding；不改变 SnapshotPolicy（TASK-010）。
- Interface：I3/I4。

### C6：测试

- File：`server/tests/unit/raft.rs`、`server/tests/unit/raft/net.rs`（新增/修改）。
- Type / Structure：不适用。
- Function / Method：不适用。
- Current Behavior：网络 stub 测试。
- Target Behavior：PeerNode serde、envelope 构造、Fatal 编码/解码、错误映射、PayloadTooLarge 自检单测；真实 tonic 往返与 TASK-007 的入站服务联调（同批次）。
- Interface：I5。

## Preconditions

- TASK-005 已提供 `PeerNode`、RegionMeta peers、Scheduler 拓扑。
- `kubemeta-proto` 构建链可用；Go 生成脚本不加入 Raft proto。
- 入站 `RaftService` 由 TASK-007 提供；本任务不实现入站。

## Postconditions

- P1：Raft proto 生成成功；Go 绑定不受影响。
- P2：PeerNode 接入 TypeConfig；NetworkFactory 携带身份；`create_raft` 调用方闭合。
- P3：三个出站 RPC 可发送；vote/append Fatal 投影与 install_snapshot 错误可还原。
- P4：错误分类、PayloadTooLarge、hard TTL 正确。
- P5：出站限额生效；SnapshotData 仍为 `tokio::fs::File`。
- P6：真实往返与单元测试通过（入站由 TASK-007 提供）。

## Owns

- C1～C6；`server/src/raft.rs` 的 TypeConfig::Node/NetworkFactory/create_raft 参数；`server/src/raft/net.rs`；`server/tests/unit/raft.rs`、`server/tests/unit/raft/net.rs`。

## Does Not Own

- 入站 RaftService/注册表/peer listener（TASK-007）；Peer::start/成形（TASK-008）；SnapshotFile/策略（TASK-010）；Scheduler/Node/Server 心跳与 NotLeader（TASK-012/013）。

## Invariants

- `PeerNode` 是成员/路由/心跳的共同类型；不退回 BasicNode。
- `Fatal` 投影是线格式选择；`APIError(Infallible)` 不可构造，不能引入其他 envelope。
- 快照 chunk 与消息上限必须小于/等于服务端实际生效值；不能依赖 tonic 默认 4 MiB。
- `SnapshotData` 在本任务保持 `tokio::fs::File`；不得提前切到 SnapshotFile。
- raft 不依赖 Scheduler/node/service；只依赖 proto/tonic 与自身类型。

## Interfaces

- Consumes：TASK-005 的 PeerNode；OpenRaft `RaftNetworkFactory`/`RaftNetwork`/`RPCError`/`RPCOption`。
- Produces：`kubemeta.Raft` proto；`NetworkFactory`；出站三 RPC。
- I1 Changes：新增 proto 服务/消息。
- I2 Changes：`TypeConfig::Node = PeerNode`；`create_raft(peer_id, region_id, cluster_id, raft_config: &crate::config::RaftConfig, storage: &SharedStorage)`；node 从共享 Config 借用配置，raft 统一映射。
- I3 Changes：`RaftNetwork` 实现与错误映射。
- I4 Changes：Config 的 chunk/entries/timeout；tonic client 限额。
- I5 Changes：测试覆盖；不改生产入站。
- Callers：`node::create_peer` 由本任务迁移 `create_raft` 调用；TASK-007 消费 NetworkFactory；TASK-010 再扩展 SnapshotData/snap_dir。

## Allowed

- 修改 C1～C6；proto 字段按 S5.1 固定；私有 helper、编码函数与错误消息由执行者决定。
- 迁移 `server/src/node.rs::NodeStorage::create_peer`、`node.rs::test_support::raft_group`、`server/tests/unit/peer.rs`、`server/tests/unit/node/global_ctx.rs` 的全部 create_raft 调用点；不修改这些模块的其他行为。

## Ask First

- 需要改变 proto 字段/服务名、引入 `generic-snapshot-data`、改变错误 envelope 或新增公共配置。
- 需要提前实现入站、SnapshotFile 或成员成形。

## Forbidden

- 修改 SnapshotData 为 SnapshotFile；修改 SnapshotPolicy；实现入站服务。
- 用 protobuf 镜像 OpenRaft 消息替代 bincode 信封。
- 编码 `RaftError<Infallible>` 或改变 Fatal 投影。
- 依赖 tonic 默认 4 MiB；忽略 PayloadTooLarge。
- 修改 Server 心跳/NotLeader/client、Scheduler 或 MVCC。

## Verification

- V1：C1 → `cargo build -p kubemeta-proto`；proto 生成；Go 生成列表未变。
- V2：C2 → `server/tests/unit/raft.rs` 的 PeerNode/TypeConfig/create_raft 调用方编译；`cargo test -p server`。
- V3：C3 → vote/append Fatal 编码/解码、install_snapshot 错误往返；TASK-007 入站联调。
- V4：C4 → Unreachable/Timeout/Network/PayloadTooLarge 单测；append 超限带 entries hint。
- V5：C5 → 出站限额配置检查；chunk 1 MiB/entries 64/16 MiB/30 s。
- V7：C2/C5 → 使用非默认 RaftConfig 创建真实组，观察 chunk/entries/timeout 在组配置与真实请求边界生效；禁止以默认值清单或参数转发 mock 替代。
- V6：C1～C5 → 真实 tonic 往返（TASK-007 提供入站）；无 mock 回声。
- 架构检查：raft 未 import scheduler/node；SnapshotData 未提前切换。

## Required Evidence

- 修改：raft.proto与Rust build列表；raft.rs PeerNode/TypeConfig/NetworkFactory配置与全部创建调用方；net.rs的Network::{dispatch,check_response_envelope,transport_rpc_error}、TransportFailure::into_rpc_error、encode_payload/decode_payload/append_payload_hint；授权raft/net/server入站联调测试。无Go Raft生成物。
- V1～V6：proto构建成功（artifact://172）；第四次 `cargo test -p server`退出0，153库+12真实socket集成（165项）通过（artifact://178）。含真实三RPC、FatalStopped/SnapshotMismatch完整RemoteError、多entry实际超限拆分、>4MiB合法消息、拒连/hardTTL/错投、非默认entries=2复制与完整应用。
- V7完成：`cargo test -p server -p scheduler`退出0，365项通过（artifact://383），含默认fullSnapshot驱动的非默认chunk=5MiB+17真实传输与实际stalled-connection hardTTL。installtimeout=7321ms配置消费链已按固定库核对，未声称观测到7321ms超时；R3Reviewer明确认可该联合证据。
- 架构：raft保持专用数据面，无node/Scheduler依赖；R2时SnapshotData仍File，R3由010切换为SnapshotFile。D09配置借用/D10负载前提与证据窗口偏离已同步，目标全部保留且闭合；错误上游假设none。当前已具备全部AC/V1～V7证据。

## Stop Conditions

- OpenRaft 0.9.25 的 NetworkFactory/RPCError/PayloadTooLarge 签名与 interfaces 不一致。
- 现有 `kubemeta-proto` 构建链无法加入新 proto。
- 需要提前切换 SnapshotData/入站/成形才能继续。
