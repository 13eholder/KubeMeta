# 多节点 Raft 与快照共享接口输入

**版本**：修订 2（仅 S4.2 补 RaftConfig 显式输入；其余接口沿用修订 1）。
**状态**：已通过 reviewer 审查并随计划获用户批准；作为冻结目标接口供实施任务消费，实际完成状态以 Contract 为准。

本文件把 [ADR-054](../docs/adr/ADR-054-multi-node-raft-network-snapshot.md) 与 [Spec](./multi-node-raft-snapshot.md) 投影为具体 Rust/proto 出口和装配输入，不改变已批准语义。新增符号标为“拟新增”；签名是目标契约，不是实现占位代码。实现者可自由选择私有 helper 与函数体内组织，但消费者不得各自猜测不同签名。

所有 Rust 出口默认限 `pub(crate)`，除非当前代码已是公开 API。

## S1：配置与双 socket 启动

所属：`server/src/config.rs`、`server/src/bootstrap.rs`、`server/src/bootstrap/node.rs`、`server/src/server.rs`。

### S1.1 配置

`NetworkConfig` 拟新增：

```rust
pub(crate) peer_listen_address: SocketAddr,
```

`Config` 拟新增：

```rust
pub(crate) struct ClusterConfig {
    pub(crate) replicas: u32,
    pub(crate) bootstrap: bool,
}
```

`Config::new` 保持现有 6 参数签名与单节点默认（`replicas = 1`、`bootstrap = true`、`peer_listen_address` 取回环 0 端口的测试默认），避免破坏现有公开调用方。测试专用多节点构造入口复用已有 `NetworkConfig`，将网络输入归为一组：

```rust
pub(crate) fn new_cluster(
    network: NetworkConfig,
    scheduler_endpoint: String,
    cluster: ClusterConfig,
    data_dir: PathBuf,
    snap_dir: PathBuf,
) -> Self;
```

生产路径使用 `Config::load` 读取 TOML 新字段；测试按需使用 `new` 或 `new_cluster`。`Config::with_heartbeat_intervals` 保持。新增配置校验：

- `replicas >= 1`。
- `peer_listen_address` 与 `peer_url` 同时为端口 0 时允许，按 peer listener 实际绑定端口生成通告 `peer_url`。
- `peer_url` 端口为 0 而 `peer_listen_address` 端口非 0 时拒绝（无法从实际绑定端口推导）。
- 兼容旧单节点 TOML：`cluster` 缺省为 `{ replicas: 1, bootstrap: true }`，`peer_listen_address` 缺省为 `127.0.0.1:0`。
- `bootstrap` 只表示本进程是否承担拓扑写入；集群恰好一个为 true 的约束由部署/启动流程保证，Scheduler 不推断。

### S1.2 绑定与通告

拟新增：

```rust
fn bind_peer_socket(network: &NetworkConfig) -> std::io::Result<TcpSocket>;
fn advertised_peer_url(network: &NetworkConfig, local_addr: SocketAddr) -> String;
```

`bind_client_socket`、`advertised_client_url`、`replace_zero_port` 保持；`network_violation` 移除“peer_url 端口 0 一律拒绝”，改为按 S1.1 推导规则检查。

`BootstrapError` 拟新增：

```rust
BindPeer { address: SocketAddr, source: std::io::Error },
ListenPeer { address: SocketAddr, source: std::io::Error },
Topology { reason: String },
```

peer server 的运行期错误由 `Server::serve` 的 `anyhow::Result` 收束，不进入 `BootstrapError`；若启动阶段必须等待 listener 就绪，其 tonic 错误由 Contract 冻结为具名包装，不复用 `std::io::Error`。

### S1.3 启动函数

`bootstrap::start(config: Config) -> Result<Server, BootstrapError>` 签名保持，内部目标顺序：

```text
validate network
bind_client_socket
bind_peer_socket
GetMembers / AllocId(store) / PutStore(client_url, peer_url)
bootstrap 或 discover topology
open DB / NodeStorage
listen peer + spawn supervised Raft service
Peer::start per region
Server::new(client_socket, local_addr, node, scheduler, heartbeats, peer_server_handle)
```

`bootstrap_node` 目标签名（拟新增参数；确切句柄类型由实现决定，但必须在 `Peer::start` 前可入站）：

```rust
pub(crate) async fn bootstrap_node(
    config: Config,
    store_meta: StoreMeta,
    tso: crate::scheduler::TsoClient,
    peer_socket: tokio::net::TcpSocket,
) -> Result<(Arc<NodeStorage>, PeerServerHandle), BootstrapError>;
```

`bootstrap_node` 负责 `peer_socket.listen(...)`、启动 Raft 服务并返回可监督的句柄；listen 失败映射 `BootstrapError::ListenPeer`。`PeerServerHandle` 的精确类型由 Contract 冻结，但必须支持 `Server::serve` 监督异常退出与 shutdown。

## S2：Scheduler 控制面客户端

所属：`server/src/scheduler.rs`。

### S2.1 拓扑输入

`BootstrapInput` 目标形状（替换单 peer）：

```rust
pub(crate) struct PeerInput {
    pub(crate) peer_id: u64,
    pub(crate) store_id: u64,
}

pub(crate) struct BootstrapInput {
    pub(crate) store_id: u64,
    pub(crate) region_id: u64,
    pub(crate) peers: Vec<PeerInput>,
    pub(crate) start_key: Bytes,
    pub(crate) end_key: Bytes,
    pub(crate) epoch: Epoch,
}
```

`Client::bootstrap(&BootstrapInput)` 保持名称，内部发送 `BootstrapRequest.region.peers` 全量列表；peers 必须按 peer_id 升序。

### S2.2 发现与查询

拟新增：

```rust
pub(crate) async fn get_region(&mut self, key: Bytes) -> Result<RegionRoute, Error>;
pub(crate) async fn get_region_by_id(&mut self, region_id: u64) -> Result<RegionRoute, Error>;
pub(crate) async fn get_all_stores(&mut self) -> Result<Vec<StoreRecord>, Error>;
pub(crate) async fn get_store(&mut self, store_id: u64) -> Result<StoreRecord, Error>;
pub(crate) async fn is_bootstrapped(&mut self) -> Result<bool, Error>;
```

拟新增领域映射：

```rust
pub(crate) struct StoreRecord {
    pub(crate) store_id: u64,
    pub(crate) client_url: String,
    pub(crate) peer_url: String,
}

pub(crate) struct RegionRoute {
    pub(crate) region_id: u64,
    pub(crate) start_key: Bytes,
    pub(crate) end_key: Bytes,
    pub(crate) epoch: Epoch,
    pub(crate) peers: Vec<PeerInput>,
    pub(crate) leader: Option<PeerInput>,
    pub(crate) leader_term: Option<u64>,
}
```

协议校验：response header/cluster 正确；`get_region(key)` 校验 route range 包含 key，`get_region_by_id(id)` 校验 route.region_id 等于请求；region 范围/epoch/peers 自洽；store URL 原样保留；leader 若存在必须在 peers 内。

`Error::Protocol` 继续承载畸形响应。`BootstrapError::Topology` 承载“缺少/超出 Store、找不到本地 peer、peer 集合不一致、AlreadyBootstrapped 不匹配”。

### S2.3 心跳输入

`RegionHeartbeatInput` 目标形状：

```rust
pub(crate) struct RegionHeartbeatInput {
    pub(crate) region_id: u64,
    pub(crate) store_id: u64,
    pub(crate) start_key: Bytes,
    pub(crate) end_key: Bytes,
    pub(crate) peer_id: u64,
    pub(crate) epoch: Epoch,
    pub(crate) peers: Vec<PeerInput>,
    pub(crate) leader_id: Option<u64>,
    pub(crate) leader_store_id: Option<u64>,
    pub(crate) leader_term: u64,
    pub(crate) watermark: i64,
    pub(crate) leader_last_log_index: Option<u64>,
    pub(crate) progress: Vec<PeerProgressInput>,
}

pub(crate) struct PeerProgressInput {
    pub(crate) peer_id: u64,
    pub(crate) matched_index: Option<u64>,
}
```

`encode_region_heartbeat` 仅由 leader 调用；`peers` 按 peer_id 升序；`progress` 来自 `metrics.replication`，不含自身。

## S3：Scheduler 持久化与服务

所属：`scheduler/src/meta_store.rs`、`scheduler/src/model.rs`、`scheduler/src/metadata.rs`、`scheduler/src/service.rs`。

### S3.1 持久化 V2

拟新增：

```rust
const BOOTSTRAP_V2_KEY: u8 = 0x06;

pub(crate) struct PersistedPeerV1 {
    pub(crate) peer_id: u64,
    pub(crate) store_id: u64,
}

pub(crate) struct PersistedBootstrapV2 {
    pub(crate) store_id: u64,
    pub(crate) region_id: u64,
    pub(crate) start_key: Vec<u8>,
    pub(crate) end_key: Vec<u8>,
    pub(crate) version: u64,
    pub(crate) conf_ver: u64,
    pub(crate) peers: Vec<PersistedPeerV1>,
}
```

`LoadedMetadata.bootstrap` 类型改为 `Option<PersistedBootstrapV2>`。`EntryKey` 新增 `BootstrapV2` 与 `BootstrapV1`；`classify_key` 识别 `0x03` 为 V1、`0x06` 为 V2。读取到 V1 时返回明确“不兼容/损坏”错误，不能静默忽略或猜成空。`commit_bootstrap` 写 V2 key。

`PersistedBootstrapV1` 保留为只读识别类型，不用于新写入。

### S3.2 模型与协调

`BootstrapInput` 目标形状（Scheduler 侧；保留已分配 ID proof）：

```rust
pub(crate) struct BootstrapInput {
    pub(crate) store_id: StoreId,
    pub(crate) region: RegionRecord,
    pub(crate) region_id: IssuedId,
    pub(crate) peer_ids: Vec<IssuedId>,
}
```

`RegionRecord.peers: Vec<PeerRecord>` 已存在，保持。`BootstrapRecord` 保持 `store_id + region`。`BootstrapPlan::Commit` 的 `peer_id: PeerId` 改为 `peer_ids: Vec<PeerId>`；`publish_bootstrap` 接收全部 peer proof 并一次 claim。`decode_bootstrap` 对每个 peer 调用 `allocator.require_issued`，按 peer_id 升序构造 `peer_ids`。

`Metadata::plan_bootstrap` 目标：

- 调用方 store 必须在 `region.peers` 中；不再要求唯一 peer 等于 store_id。
- 有效 ID 满足 `id < allocator.issued_end`，`id >= issued_end` 拒绝（等值也必须拒绝）；运行期由 `decode_bootstrap` 对每个 ID 调用 `Allocator::require_issued`，`plan_bootstrap` 只消费 proof 并检查 claim，不直接读取 Allocator；恢复路径按 `< issued_end` 校验。
- region_id 与所有 peer_id 均为已分配 ID；范围/epoch 固定值校验保持。
- `publish_bootstrap` 一次 claim region_id 与全部 peer_id。

`Metadata::region_heartbeat` 保持静态 peers/leader/term/watermark 校验；peers 比较改为集合比较或先按 peer_id 规范化。follower 不发送心跳的约束由 Server 侧执行，Scheduler 不新增发送方字段。

### S3.3 服务解码

`scheduler/src/service.rs::decode_bootstrap` 目标：接受 `1..=N` peers，按 peer_id 升序规范化后构造 `RegionRecord`；每个 peer 的 ID 必须已分配。`decode_region_heartbeat` 目标：构造完整 `RegionHeartbeat`（已存在字段），peers/progress 顺序规范化。`AlreadyBootstrapped` 响应保持现有字段；需要完整拓扑时客户端走 `GetRegion`。

## S4：Raft 类型、启动与 NodeMetadata

所属：`server/src/raft.rs`、`server/src/raft/net.rs`、`server/src/raft/snapshot.rs`、`server/src/peer.rs`、`server/src/node/global_ctx.rs`、`server/src/node.rs`。

### S4.1 PeerNode 与 TypeConfig

拟新增：

```rust
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PeerNode {
    pub(crate) store_id: u64,
    pub(crate) peer_url: String,
}
```

`PeerNode` 必须为 `pub`：`RaftStartError` 是公开导出，其 `Initialize`/`Linearizable`/成员变更错误字段会引用 `Node` 类型；`pub(crate)` 会触发 private-in-public。字段保持 `pub(crate)`，并由 TASK-005 在 `server/src/lib.rs` re-export，使其成为可达公共类型。

`TypeConfig` 目标：

```text
D = RaftCommand
R = RaftOutcome
NodeId = u64
Node = PeerNode
Entry = openraft::Entry<TypeConfig>
SnapshotData = SnapshotFile
AsyncRuntime = openraft::TokioRuntime
```

本表是最终态。分阶段落地：TASK-006 先切 `Node = PeerNode`/NetworkFactory，`SnapshotData` 仍为 `tokio::fs::File`；TASK-010 再切 `SnapshotData = SnapshotFile` 并加 `snap_dir`。

`RaftStartError::Initialize`/`Linearizable` 的 `BasicNode` 同步改为 `PeerNode`。拟新增变体不使用重复的 `#[from]`：

```rust
AddLearner {
    peer_id: u64,
    #[source]
    source: openraft::error::RaftError<u64, openraft::error::ClientWriteError<u64, PeerNode>>,
},
ChangeMembership {
    #[source]
    source: openraft::error::RaftError<u64, openraft::error::ClientWriteError<u64, PeerNode>>,
},
CatchUp { peer_id: u64 },
MembershipWait {
    peer_id: u64,
    #[source]
    source: openraft::metrics::WaitError,
},
Deadline { peer_id: u64 },
```

`add_learner` 与 `change_membership` 的错误类型相同，两个 `#[from]` 会生成冲突的 `From` 实现；`MembershipWait(#[from] WaitError)` 也会与现有 `LeaderWait(#[from] WaitError)` 冲突。各调用点显式 `map_err` 构造带操作上下文的变体。实际泛型以 OpenRaft 0.9.25 签名为准，契约实现前再核对。
外层共享启动预算到期使用 `Deadline { peer_id }`，不构造虚假的 OpenRaft source；已观察到的原生失败保留原来源。

`PeerNode` 定义由 TASK-005 引入并在 `server/src/lib.rs` 增加 `pub use raft::{PeerNode, RaftStartError};`，使其成为可达公共类型；TASK-005 写集包含 `server/src/lib.rs`。

### S4.2 create_raft 与角色启动

`create_raft` 目标签名：

```rust
pub(crate) async fn create_raft(
    peer_id: u64,
    region_id: u64,
    cluster_id: u64,
    snap_dir: &std::path::Path,
    raft_config: &crate::config::RaftConfig,
    storage: &SharedStorage,
) -> Result<RaftGroup, RaftStartError>;
```

`NetworkFactory` 从 unit struct 改为持有 `cluster_id`、`region_id`、`self_peer_id`。`create_raft` 分两阶段：TASK-006 增加 `cluster_id` 和 `raft_config: &RaftConfig` 并保持 `SnapshotData = tokio::fs::File`；TASK-010 再增加 `snap_dir` 并切换 `SnapshotData = SnapshotFile`。RaftConfig 只读借用来自共享 Config，raft 层完成 OpenRaft 配置映射，不读取文件或复制整份配置；node 与所有测试调用方同步迁移。此补充由用户明确选择，见 ADR D09。

拟新增（替换 `start_single_voter` 的生产入口，测试保留单 voter 兼容包装）：

```rust
pub(crate) async fn start_bootstrap(
    group: &RaftGroup,
    self_id: u64,
    peers: &std::collections::BTreeMap<u64, PeerNode>,
    deadline: tokio::time::Instant,
) -> Result<(), RaftStartError>;

pub(crate) async fn start_join(
    group: &RaftGroup,
    self_id: u64,
    expected_peers: &std::collections::BTreeMap<u64, PeerNode>,
    deadline: tokio::time::Instant,
) -> Result<(), RaftStartError>;
```

`Peer::start` 目标签名：

```rust
pub(crate) async fn start(&self, deadline: tokio::time::Instant) -> Result<(), RaftStartError>;
```

角色由 `ctx.config.cluster.bootstrap` 决定；`Peer` 从 `RegionMeta.peers` 读取目标成员。

### S4.3 RegionMeta/StoreMeta

`RegionMeta` 拟新增：

```rust
pub(crate) peers: std::collections::BTreeMap<u64, PeerNode>,
```

拟新增构造函数：

```rust
pub(crate) fn with_peers(
    start: Bytes,
    end: Bytes,
    peer_id: u64,
    peers: std::collections::BTreeMap<u64, PeerNode>,
) -> Self;
```

`RegionMeta::interval` 保持现有签名，单 peer 使用 `PeerNode { store_id: 0, peer_url: String::new() }`（仅单节点测试；多节点装配必须用 `with_peers`）。`StoreMeta::add_region` 新增校验：`peers` 非空、包含本地 `peer_id`、peer_id/store_id 唯一、每个 `PeerNode` 的 URL 为空只允许单 peer 场景。校验先于写入。

### S4.4 Raft 实例注册表

`NodeStorage` 拟新增私有字段与出口：

```rust
pub(crate) fn raft_group(&self, region_id: u64) -> Option<RaftGroup>;
```

`create_peer` 在 `create_raft` 成功后、`Peer::start` 前把 `RaftGroup` 登记到独立注册表；`add_peer` 仍只登记 Router。注册表生命周期与 NodeStorage 相同；入站服务只读访问。

## S5：Raft wire 与入站服务

所属：`protos/kubemeta/raft.proto`（拟新增）、`crates/kubemeta-proto/build.rs`、`server/src/raft/net.rs`、`server/src/server/raft.rs`（拟新增）或 `server/src/raft_service.rs`。

### S5.1 proto

```proto
syntax = "proto3";
package kubemeta;

service Raft {
  rpc Vote(RaftVoteRequest) returns (RaftVoteResponse);
  rpc AppendEntries(RaftAppendEntriesRequest) returns (RaftAppendEntriesResponse);
  rpc InstallSnapshot(RaftInstallSnapshotRequest) returns (RaftInstallSnapshotResponse);
}

message RaftEnvelope {
  uint64 cluster_id = 1;
  uint64 region_id = 2;
  uint64 from_peer_id = 3;
  uint64 to_peer_id = 4;
}

message RaftVoteRequest { RaftEnvelope envelope = 1; bytes payload = 2; }
message RaftVoteResponse { RaftEnvelope envelope = 1; bytes payload = 2; }
// AppendEntries / InstallSnapshot 同形。
```

Go 生成列表不加入该 proto（客户端不消费 Raft 数据面）；Rust 生成加入 `crates/kubemeta-proto/build.rs`。

### S5.2 出站

`raft/net.rs` 实现 `RaftNetworkFactory<TypeConfig>` 与 `RaftNetwork<TypeConfig>`：

- `new_client(target, node: &PeerNode)` 用 `peer_url` 建 lazy `Channel`；URL 非法时在调用处返回 `Network`。
- 请求 payload bincode；vote/append 响应按 `Fatal<u64>` 编码；install_snapshot 响应按 `RaftError<u64, InstallSnapshotError>` 编码。`Fatal` 投影是线格式收窄选择：`openraft::error::Infallible` 在 serde feature 下可序列化，但 `APIError(Infallible)` 不可构造；`into_fatal().unwrap()` 只投影真实可能发生的 Fatal。
- 固定数值：gRPC 单条消息上限 16 MiB、`max_payload_entries = 64`、快照 chunk 1 MiB、`install_snapshot_timeout = 30 s`。`PayloadTooLarge` 自检按 bincode payload 加 prost 信封开销的实际发送长度计算，取客户端/服务端实际生效的最小值。
- 用户批准的负载前提：单条日志完整编码请求（含信封）不超16MiB；PayloadTooLarge 拆分验收面向多entry，不新增不可拆分超限时的容错分支。
- 每次 RPC 使用 `RPCOption` 的 hard TTL；出站 client 由 TASK-006 显式设置 tonic 消息上限，生产入站 `RaftServer` 由 TASK-007 显式设置 max encoding/decoding。

### S5.3 入站

拟新增 `RaftService`，实现 `kubemeta_proto::kubemeta::raft_server::Raft`。处理：

```text
validate envelope.cluster_id == StoreMeta.cluster_id
validate envelope.region_id exists in NodeStorage::raft_group
validate envelope.to_peer_id == local peer_id
dispatch vote/append_entries/install_snapshot
encode result; unknown region -> Status::unavailable
```

`Server` 持有 peer listener 任务句柄；异常退出必须终止节点，正常 shutdown 与 client listener 一并收束。

## S6：快照

所属：`server/src/raft/snapshot.rs`、`server/src/raft/state_machine.rs`、`server/src/mvcc/*`。

### S6.1 SnapshotFile 与 SnapshotStore

拟新增：

```rust
pub(crate) struct SnapshotFile {
    file: Option<tokio::fs::File>,
    path: std::path::PathBuf,
    remove_on_drop: bool,
}

impl SnapshotFile {
    pub(crate) fn path(&self) -> &std::path::Path;
    pub(crate) fn into_std(self) -> std::io::Result<std::fs::File>; // 可选
}
```

实现 `AsyncRead + AsyncWrite + AsyncSeek + Unpin`。`begin_receiving_snapshot` 创建 `incoming-<snapshot_id>.snap` 并设 `remove_on_drop = true`；`get_current_snapshot` 打开正式文件并设 `false`；install 成功后 rename 并清零。
内部句柄仅在codec拥有fd期间暂空；所有对外返回的SnapshotFile均持有有效句柄，临时路径的清理guard跨blocking任务等待保留。该私有表示调整支持安全移动Drop类型，不改变SnapshotData或快照格式。

### S6.2 MVCC 出口

拟新增（`server/src/mvcc.rs` 根导出，内部仍在 `mvcc/state.rs`/`backend`）：

```rust
pub(crate) struct MvccSnapshotView(/* private State clone */);
pub(crate) struct MvccSnapshot {
    pub(crate) records: Vec<crate::command::KeyValue>,
}

impl MvccStateMachine {
    pub(crate) fn snapshot_view(&self) -> MvccSnapshotView;
}

impl MvccSnapshotView {
    pub(crate) fn into_snapshot(self) -> MvccSnapshot;
}

impl MvccStateMachine {
    pub(crate) fn restore(snapshot: MvccSnapshot) -> Self;
}
```

`MvccSnapshot.records` 必须按全局 `mod_revision` 升序；`MvccStateMachine::restore` 重建 `RevisionValueStore` 与 `KeyIndex`。`State`/`KeyIndex`/`Backend::restore` 不在 mvcc 根之外可见。

### S6.3 StateMachine 与策略

`SnapshotStore` 负责非空目录检查，`StateMachine::new` 只接收已构造的 store：

```rust
pub(crate) struct SnapshotStore;
impl SnapshotStore {
    pub(crate) fn new(
        region_id: u64,
        snap_dir: std::path::PathBuf,
    ) -> Result<Self, SnapshotStoreError>;
}

impl StateMachine {
    pub(crate) fn new(store: SnapshotStore) -> Self;
}
```

`create_raft` 构造 `SnapshotStore` 并把 `SnapshotStoreError` 映射为 `RaftStartError` 具名变体；`StateMachine::new` 不再承担目录检查，也不 panic。

`RaftStateMachine` 方法保持 OpenRaft 0.9.25 签名；`build_snapshot` 使用：

```rust
type SnapshotData = SnapshotFile;
type Snapshot = openraft::Snapshot<TypeConfig>;
```

快照 payload 目标：

```rust
#[derive(serde::Serialize, serde::Deserialize)]
struct SnapshotPayload {
    format_version: u32,
    region_id: u64,
    watermark: i64,
    records: Vec<crate::command::KeyValue>,
}
```

`Config` 拟新增 `[raft]` 或等价私有常量：`snapshot_logs`、`snapshot_chunk_bytes`、`max_payload_entries`、`install_snapshot_timeout_ms`、`region_start_timeout_ms`。精确配置键在 Plan/Contract 中冻结。

## S7：心跳与 NotLeader

所属：`server/src/node.rs`、`server/src/peer.rs`、`server/src/peer/execution.rs`、`server/src/service.rs`、`protos/kubemeta/error.proto`、`client/go/*`。

### S7.1 HeartbeatSnapshot

目标形状：

```rust
pub(crate) struct HeartbeatPeer {
    pub(crate) peer_id: u64,
    pub(crate) store_id: u64,
}

pub(crate) struct HeartbeatProgress {
    pub(crate) peer_id: u64,
    pub(crate) matched_index: Option<u64>,
}

pub(crate) struct HeartbeatSnapshot {
    pub(crate) region_id: u64,
    pub(crate) peer_id: u64,
    pub(crate) store_id: u64,
    pub(crate) epoch: RegionEpoch,
    pub(crate) peers: Vec<HeartbeatPeer>,
    pub(crate) leader_id: Option<u64>,
    pub(crate) leader_store_id: Option<u64>,
    pub(crate) leader_term: u64,
    pub(crate) watermark: i64,
    pub(crate) leader_last_log_index: Option<u64>,
    pub(crate) progress: Vec<HeartbeatProgress>,
}
```

`HeartbeatPeer`/`HeartbeatProgress` 是 node 侧的协议无关类型，不引用 `server/src/scheduler.rs` 的 `PeerInput`/`PeerProgressInput`；`server::region_heartbeat_input` 负责转换。`Peer::heartbeat_snapshot` 从 `RaftMetrics.membership_config` 与 `replication` 构造；`watermark` 使用 `AppliedView::watermark()`，不再使用 `last_applied().index`。

### S7.2 PeerError 与错误信封

`PeerError` 拟新增：

```rust
NotLeader {
    leader_peer_id: Option<u64>,
    leader_store_id: Option<u64>,
},
```

`PeerExecution` 写/读屏障在 `ClientWriteError::ForwardToLeader` 时返回该变体；`Peer::start` 不因此失败。

`error.proto` 拟新增 oneof 变体：

```proto
message NotLeader {
  optional uint64 leader_store_id = 1;
  optional uint64 leader_peer_id = 2;
}
```

`Error.kind` 的既有 tag 为2～14，新增 `NotLeader not_leader = 15`；保留所有原有编号和变体。

Go `compat` 分类为 `RefreshMetadata` + `NotApplied`；client route 可用 `leader_store_id` 更新。

## S8：devstart

所属：`client/go/cmd/devstart/main.go`。

目标：

```text
1 Scheduler + N Server（默认 3）
每 Server 独立 client/peer 端口、data_dir、snap_dir
仅一个 bootstrap=true
readiness: Scheduler GetRegion 出现 leader，并通过 leader client_url 完成 Range/CAS
退出: 终止全部子进程并删除自身临时目录
```

具体端口分配、配置模板与等待循环属于实现选择；必须保持现有单节点模式的默认可用性（N=1）。
