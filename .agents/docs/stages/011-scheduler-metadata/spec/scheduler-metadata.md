# Spec：Scheduler 集群元数据管理

**日期**：2026-10-15  
**状态**：最终设计已接受，待实现规划

> **跨模块前置关系**：[ADR-051](../docs/adr/ADR-051-shared-crates-and-server-bootstrap.md) 与[对应 Spec](./shared-crates-and-server-bootstrap.md)已获用户接受；本文使用其 `protos/`、`kubemeta_proto` 与 `kubemeta_rocksdb::Db` 合同，实施顺序由 Stage 011 Task Contract 约束。

## 1. 目标与范围

实现单节点 Scheduler 的 12 个元数据 RPC，为集群发现、Store 身份申请与注册、唯一 Bootstrap、统一 ID 分配、心跳汇总和 Region 路由查询提供真实服务。Scheduler 本体实现 tonic service trait，同 crate 二进制只加载配置、启动服务和报告错误。

现有 `scheduler.proto` 共 13 个 RPC；`Tso` 仅保留 schema并返回 `UNIMPLEMENTED`。本轮不实现 RemoveStore、Store 生命周期、AskSplit／ReportSplit、Split、补副本、调度指令、TSO、Compact、Lease、Watch、Scheduler HA、Server 启动接入或 Go 客户端网络接入。

Scheduler 自身支持从非空元数据目录重启；该合同不覆盖 Store、Raft、MVCC 数据恢复、快照或备份。架构决定见 [ADR-050](../docs/adr/ADR-050-scheduler-runtime-identity-and-persistence.md)，并遵循[系统不变量](../../../architecture/invariants.md)和[错误处理规则](../../../conventions/error-handling.md)。

## 2. 身份与权威来源

| 信息 | 权威来源 | 合同 |
|---|---|---|
| cluster_id | Scheduler 必填配置 + 首次持久化值 | 首次同步落盘；重启配置必须严格相等 |
| Scheduler member_id | 常量 1 | 单成员和 leader 均为 1 |
| advertise URL | Scheduler 当前配置 | GetMembers 返回；重启允许改变，不落盘 |
| store_id | 统一 Allocator | Store 首次 `AllocId(count=1)`，身份文件由后续 Server 接入持久化 |
| 初始 region_id／peer_id | 统一 Allocator | Store `AllocId(count=2)`，初始 Region ID 不固定为 1 |
| Store 注册记录 | PutStore 获胜硬状态 | store_id、client_url、peer_url |
| Bootstrap | 唯一持久化获胜记录 | 完整 store_id + Region 描述 |
| Region 描述／Peer 归属 | Bootstrap 静态记录；RegionHeartbeat 观察 | 本轮不接纳未知 Region，不改变固定描述 |
| leader／term／心跳统计 | 内存软状态 | 重启清空，由心跳重建 |

Store 不保留 cluster_id 配置。首次加入流程由后续接入实现为：`GetMembers → AllocId(1) → durable identity file → PutStore`；已有身份只与 GetMembers 核对。集群初始化在注册后执行 `AllocId(2) → durable pending marker → Bootstrap`。本 Spec 只定义 Scheduler 端可消费的合同，不实现 Store 文件或启动编排。

StoreId、RegionId、PeerId 使用不同 Rust newtype，不能互相传递；底层数值还必须在三域间全局唯一。有效元数据 ID 为 `1..u64::MAX`，即拒绝 0 和 `u64::MAX`。

## 3. 协议变更

### 3.1 `meta.proto`

| 对象 | 最终定义 |
|---|---|
| Store | `store_id=1`；`address=2` 更名 `client_url=2`；新增 `peer_url=3` |
| RegionRange | 更名 `Interval`；`start_key=1`、`end_key=2` 都是普通 bytes |
| Region.range | 字段号 2 保留，类型改为 `Interval` |
| KeyOutOfRegion.current_range | 字段号 3 保留，类型改为 `Interval` |
| StoreState | 保留 `UNSPECIFIED=0`、`UP=1`，不增加生命周期状态 |

`Interval` 始终表示有限半开区间 `[start_key,end_key)` 且 `start_key < end_key`；空 bytes 不是无界语义。数据面 `KeyInterval`／`KeyRange` 不变。

迁移时删除 `RegionRange` 上“字段缺失表示无界限”的失效注释且不补写新注释；这是用户批准的一次性例外。Rust／Go 生成器随新 schema 自动产生的注释变化属于生成物，不视为手工新增注释。

### 3.2 `scheduler.proto`

- 保留现有 13 个 RPC 及编号。
- `BootstrapRequest`：保留 `header=1`、`region=3`；删除 `Store store=2` 并 `reserved 2`、`reserved "store"`；新增 `uint64 store_id=4`。
- `AllocIdRequest`：保留 `header=1`、`count=2`。
- `AllocIdResponse`：保留 `header=1`、`first_id=2`、`count=3`，返回区间 `[first_id,first_id+count)`。
- `PutStoreResponse`：保留 `header=1`，新增 `Store store=2`，成功时返回规范化且已持久化的记录。

### 3.3 `error.proto`

- 保留 `AddressOccupied address_occupied=12`。
- 新增 `StoreNotFound store_not_found=13`，消息为 `uint64 store_id=1`。
- 新增 `IdExhausted id_exhausted=14`，空消息。
- 非法／未发号 ID、重复 ID claim、非法 URL、非法 count 等使用 `InvalidRequest.argument`。
- 同一 StoreId 地址变化合法，不增加 `StoreConflict`。

业务错误放 `ResponseHeader.error` 且 gRPC 状态为 OK；错误响应不带成功载荷。transport／codec、Tso 未实现及 poisoned runtime 才使用 `tonic::Status`。

## 4. 依赖、布局与模块方向

工作区沿用 Rust edition 2024、Tokio 1、tonic/prost 0.14、thiserror 2、Serde、TOML 0.9.8、bincode 2.0.1、rust-rocksdb 0.25.0；新增 workspace `url = "2"`。框架事实及来源见[运行时依赖事实](../../../domain/scheduler-runtime-dependencies.md)。

```text
scheduler/src/
  lib.rs          对外导出 Config、Server、错误与 start
  config.rs       Config、CanonicalUrl、配置错误
  error.rs        Request/Operation/Fatal/Startup/Serve 错误
  model.rs        ID newtype、Store/Region/Bootstrap 内部模型
  meta_store.rs   Metadata 私有 RocksDB 键、编码和同步批写
  metadata.rs     Metadata、StoreRegistry、RegionView、claims
  allocator.rs    统一批量 ID 序列
  service.rs      Scheduler 本体的 tonic trait 实现与协议转换
  server.rs       socket 预留、tonic 生命周期和 poison 关闭
  main.rs         薄二进制
scheduler/config/config.toml
scheduler/tests/unit/       与 src 镜像的单元测试
scheduler/tests/scheduler.rs 真实 gRPC 集成测试
```

依赖方向固定为：

```text
service → allocator → metadata → meta_store
       └────────────→ metadata → model
server → service
config/model/error 不反向依赖 service/server
```

`MetaStore` 不定义 trait，不提供内存实现；Allocator 不持有 MetaStore。Config 是启动输入，不是 Scheduler 的第三个业务字段。

## 5. 配置和公共生命周期接口

```rust
pub const CONFIG_FILE: &str = "scheduler/config/config.toml";
pub(crate) const SCHEDULER_MEMBER_ID: u64 = 1;
pub(crate) const MAX_ALLOC_COUNT: u32 = 10_000;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    cluster_id: u64,
    listen_address: SocketAddr,
    advertise_url: String,
    data_dir: PathBuf,
    #[serde(default = "default_id_window")]
    id_window: u64,
}

fn default_id_window() -> u64 { 1_000 }

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Config {
    cluster_id: ClusterId,
    listen_address: SocketAddr,
    advertise_url: CanonicalUrl,
    data_dir: PathBuf,
    id_window: NonZeroU64,
}

impl Config {
    pub fn load() -> Result<Self, ConfigLoadError>;
    pub fn new(
        cluster_id: u64,
        listen_address: SocketAddr,
        advertise_url: &str,
        data_dir: PathBuf,
        id_window: u64,
    ) -> Result<Self, ConfigError>;
}

pub async fn start(config: Config) -> Result<Server, StartupError>;

pub struct Server {
    socket: tokio::net::TcpSocket,
    local_addr: SocketAddr,
    scheduler: Scheduler,
    fatal: Arc<FatalState>,
}

impl Server {
    pub fn local_addr(&self) -> SocketAddr;
    pub async fn serve<F>(self, shutdown: F) -> Result<(), ServeError>
    where
        F: Future<Output = ()> + Send + 'static;
}
```

TOML 使用平铺字段并 `deny_unknown_fields`：`cluster_id`、`listen_address`、`advertise_url`、`data_dir` 必填；`id_window` 缺省 1000。cluster_id 和 id_window 必须非零。`start` 按地址族创建并 bind `TcpSocket`，再打开 Metadata，避免绑定失败后产生新数据目录；此时 socket 尚未 listen。

`Server::serve` 先调用 `TcpSocket::listen`：失败返回 `ServeError::Listen`；外部 shutdown 正常停止返回 `Ok(())`；tonic 失败返回 `ServeError::Serve`；FatalState 触发时终止长流并关闭服务，返回 `ServeError::Fatal`。serve 收束后同时存在多个原因时固定按 Fatal → Serve → 外部 shutdown 判定；只有没有 Fatal 和 tonic 错误时，外部 shutdown 返回 `Ok(())`。main 打印可达 source 链并失败退出。`start` 不接收 shutdown，成功也不是 readiness 信号。

## 6. 基础类型和错误类型

```rust
#[repr(transparent)]
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct MetaId(NonZeroU64);

#[repr(transparent)]
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct StoreId(MetaId);

#[repr(transparent)]
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct RegionId(MetaId);

#[repr(transparent)]
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct PeerId(MetaId);

#[repr(transparent)]
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct ClusterId(NonZeroU64);

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct CanonicalUrl(Arc<str>);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum IdKind { Store, Region, Peer }

#[derive(Clone, Copy, Debug)]
pub(crate) struct IssuedId(MetaId);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct IdRange {
    first: MetaId,
    count: NonZeroU32,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct SchedulerMemberRecord {
    id: u64,
    url: CanonicalUrl,
}
```

`MetaId::try_from(u64)` 拒绝 0 和 `u64::MAX`。StoreId／RegionId／PeerId 只能显式从 MetaId 构造，不提供相互转换。

```rust
#[derive(Debug, thiserror::Error)]
pub enum UrlError {
    #[error(transparent)] Parse(#[from] url::ParseError),
    #[error("URL scheme must be http or https")] UnsupportedScheme,
    #[error("URL host is required")] MissingHost,
    #[error("URL must contain an explicit port")] MissingExplicitPort,
    #[error("URL port is invalid")] InvalidExplicitPort,
    #[error("URL user information is not allowed")] UserInfoNotAllowed,
    #[error("URL path must be empty or /")] PathNotAllowed,
    #[error("URL query is not allowed")] QueryNotAllowed,
    #[error("URL fragment is not allowed")] FragmentNotAllowed,
    #[error("IPv6 zone id is not allowed")] ZoneIdNotAllowed,
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("cluster_id must be non-zero")] InvalidClusterId,
    #[error("invalid advertise_url")] InvalidAdvertiseUrl(#[source] UrlError),
    #[error("id_window must be non-zero")] InvalidIdWindow,
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigLoadError {
    #[error("read scheduler config")] Io(#[from] std::io::Error),
    #[error("parse scheduler config")] Toml(#[from] toml::de::Error),
    #[error(transparent)] Invalid(#[from] ConfigError),
}

#[derive(Debug, thiserror::Error)]
pub enum MetaStoreError {
    #[error(transparent)] Db(#[from] kubemeta_rocksdb::Error),
    #[error("encode scheduler metadata")] Encode(#[source] bincode::error::EncodeError),
    #[error("decode scheduler metadata")] Decode(#[source] bincode::error::DecodeError),
    #[error("decoded scheduler metadata has trailing bytes")] TrailingBytes,
    #[error("scheduler blocking storage task failed")] Join(#[source] tokio::task::JoinError),
}

#[derive(Debug, thiserror::Error)]
#[error("corrupt scheduler hard state: {detail}")]
pub struct CorruptState { detail: String }

#[derive(Debug, thiserror::Error)]
pub enum StartupError {
    #[error(transparent)] Io(#[from] std::io::Error),
    #[error(transparent)] Storage(#[from] MetaStoreError),
    #[error(transparent)] CorruptState(#[from] CorruptState),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum HardStateOperation { Allocate, PutStore, Bootstrap }

#[derive(Debug, thiserror::Error)]
#[error("scheduler hard-state operation {operation:?} failed")]
pub struct FatalError {
    operation: HardStateOperation,
    #[source] source: MetaStoreError,
}

#[derive(Debug, thiserror::Error)]
pub enum ServeError {
    #[error("listen scheduler gRPC endpoint")] Listen(#[source] std::io::Error),
    #[error("serve scheduler gRPC endpoint")] Serve(#[source] tonic::transport::Error),
    #[error(transparent)] Fatal(Arc<FatalError>),
}
```

`CorruptState` 是启动期唯一的持久化不变量错误。公开错误中的来源类型保持具名，不装入 `anyhow`。

请求和运行错误：

```rust
pub(crate) enum RequestError {
    InvalidArgument { field: &'static str, reason: String },
    ClusterIdMismatch { expected: ClusterId, actual: u64 },
    StoreNotFound(StoreId),
    AddressOccupied { url: CanonicalUrl, owner: StoreId },
    AlreadyBootstrapped(BootstrapRecord),
    RegionNotFound(Option<RegionId>),
    EpochMismatch { requested: RegionEpoch, current: RegionEpoch },
    IdExhausted,
}

pub(crate) enum OperationError {
    Request(RequestError),
    Fatal(Arc<FatalError>),
}

pub(crate) struct FatalState {
    poisoned: AtomicBool,
    error: OnceLock<Arc<FatalError>>,
    signal: tokio::sync::watch::Sender<bool>,
}
```

```rust
impl CorruptState {
    pub(crate) fn new(detail: impl Into<String>) -> Self;
}

impl FatalState {
    pub(crate) fn new() -> Arc<Self>;
    pub(crate) fn ensure_serving(&self) -> Result<(), Arc<FatalError>>;
    pub(crate) fn subscribe(&self) -> tokio::sync::watch::Receiver<bool>;
    pub(crate) fn error(&self) -> Option<Arc<FatalError>>;
    pub(crate) fn poison(
        &self,
        operation: HardStateOperation,
        source: MetaStoreError,
    ) -> Arc<FatalError>;
}
```

`FatalState` 只保留首个硬状态错误。全部 12 个元数据 RPC 在入口检查 `ensure_serving`；RegionHeartbeat 逐消息重查。poisoned 后统一返回 `Status::unavailable`，不继续业务处理。

## 7. URL 规范化合同

```rust
impl CanonicalUrl {
    pub(crate) fn parse(input: &str) -> Result<Self, UrlError>;
    pub(crate) fn as_str(&self) -> &str;
}
```

解析顺序：

1. `Url::parse` 后仅接受 http/https、存在 host、空 username、无 password、`path()=="/"`、无 query/fragment。
2. 从原始输入的 authority 验证显式端口：IPv6 必须为 `[addr]:port`，其他 host 取最后一个 `:`；port 必须为十进制 `u16`。含 `%` 的 IPv6 zone-id 拒绝。
3. `port_or_known_default()` 用于恢复 url crate 消隐的显式默认端口；不能用 `port().is_some()` 判断原输入是否带端口。
4. Domain 使用 url crate 已小写／IDNA 规范化的 host；IPv4 标准化；IPv6 手工加 `[]`。规范串手工拼为 `scheme://host:port`，不使用 Url Display，不保留根尾斜杠。

持久化加载时重新 parse，并要求结果与原字节逐字相等；不一致是 CorruptState。client_url 与 peer_url 规范化后必须不同。不做 DNS 查询、别名识别或进程唯一性推断。

## 8. 持久化布局和恢复

MetaStore 只使用 Scheduler 独占 RocksDB 的具名 `meta` CF；default CF 不承载业务数据：

| Key | Value |
|---|---|
| `0x01` | cluster_id，8 字节大端 |
| `0x02` | `AllocatorRecord`，两个 u64 大端 |
| `0x03` | 一字节版本 1 + bincode `PersistedBootstrapV1` |
| `0x04 || store_id_be` | 一字节版本 1 + bincode `PersistedStoreV1` |

```rust
const META_CF: &str = "meta";
```

```rust
pub(crate) struct MetaStore {
    db: Arc<kubemeta_rocksdb::Db>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct AllocatorRecord {
    pub(crate) issued_end: u64,
    pub(crate) reserved_end: u64,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct PersistedStoreV1 {
    pub(crate) store_id: u64,
    pub(crate) client_url: String,
    pub(crate) peer_url: String,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct PersistedBootstrapV1 {
    pub(crate) store_id: u64,
    pub(crate) region_id: u64,
    pub(crate) start_key: Vec<u8>,
    pub(crate) end_key: Vec<u8>,
    pub(crate) version: u64,
    pub(crate) conf_ver: u64,
    pub(crate) peer_id: u64,
}

pub(crate) struct LoadedMetadata {
    pub(crate) cluster_id: ClusterId,
    pub(crate) allocator: AllocatorRecord,
    pub(crate) stores: Vec<PersistedStoreV1>,
    pub(crate) bootstrap: Option<PersistedBootstrapV1>,
}
```

bincode 使用 `config::standard()`，解码必须消费全部字节。`MetaStore::open` 以 `Db::open(path, &[META_CF])` 打开数据库；每次读、迭代和 `WriteBatch` 操作显式使用 `db.column_family(META_CF)`。每次硬写只经共享 `Db::write_sync` 同步提交；同步 RocksDB 操作进入 `spawn_blocking`。

首次启动时 cluster key 不存在则其他 Scheduler key 也必须不存在；同一同步批写入 cluster_id 和 `{issued_end:1,reserved_end:1}`。重启时 cluster_id 必须与配置相等，AllocatorRecord 必须存在，并加载 Store/Bootstrap。

加载检查：

- `1 <= issued_end <= reserved_end <= u64::MAX`；
- 所有 Store/Region/Peer ID 有效且 `< issued_end`；
- 三类 ID 无重复 claim；
- URL 是当前规范形式且无跨角色冲突；
- Bootstrap Store 已注册，Region 为固定范围和 epoch，恰一个合法 Peer。

任何违反均返回 CorruptState，不开放服务。恢复后 RegionView 只含 Bootstrap 静态描述，leader／term／统计为空。

## 9. 运行时结构、模型与锁域

```rust
#[derive(Clone)]
pub struct Scheduler {
    metadata: Arc<Metadata>,
    allocator: Arc<Allocator>,
}

pub(crate) struct Metadata {
    cluster_id: ClusterId,
    member: SchedulerMemberRecord,
    store: Arc<MetaStore>,
    commit: tokio::sync::Mutex<()>,
    published: std::sync::RwLock<PublishedMetadata>,
    fatal: Arc<FatalState>,
}

struct PublishedMetadata {
    stores: StoreRegistry,
    bootstrap: Option<BootstrapRecord>,
    regions: RegionView,
    claims: HashMap<MetaId, IdKind>,
}

pub(crate) struct Allocator {
    metadata: Arc<Metadata>,
    window: NonZeroU64,
    state: tokio::sync::Mutex<AllocatorState>,
    issued_end: AtomicU64,
}

struct AllocatorState {
    next: u64,
    reserved_end: u64,
}
```

Store 模型：

```rust
struct StoreRegistry {
    by_id: BTreeMap<StoreId, StoreEntry>,
    url_owner: HashMap<CanonicalUrl, StoreId>,
}

struct StoreEntry {
    record: StoreRecord,
    heartbeat: Option<StoreStats>,
}

#[derive(Clone)]
pub(crate) struct StoreRecord {
    pub(crate) id: StoreId,
    pub(crate) client_url: CanonicalUrl,
    pub(crate) peer_url: CanonicalUrl,
}

pub(crate) struct StoreStats {
    pub(crate) capacity_bytes: u64,
    pub(crate) available_bytes: u64,
    pub(crate) replica_count: u32,
    pub(crate) observed_at: Instant,
}
```

Region 模型：

```rust
pub(crate) struct BootstrapRecord {
    pub(crate) store_id: StoreId,
    pub(crate) region: RegionRecord,
}
pub(crate) struct PeerRecord {
    pub(crate) id: PeerId,
    pub(crate) store_id: StoreId,
}
pub(crate) struct RegionEpoch {
    pub(crate) version: u64,
    pub(crate) conf_ver: u64,
}

pub(crate) struct RegionRecord {
    pub(crate) id: RegionId,
    pub(crate) start_key: Bytes,
    pub(crate) end_key: Bytes,
    pub(crate) epoch: RegionEpoch,
    pub(crate) peers: Vec<PeerRecord>,
}

pub(crate) struct PeerProgressRecord {
    pub(crate) peer_id: PeerId,
    pub(crate) matched_index: Option<u64>,
}

struct RegionRuntime {
    leader: PeerRecord,
    leader_term: u64,
    watermark: i64,
    compact_revision: i64,
    leader_last_log_index: Option<u64>,
    progress: Vec<PeerProgressRecord>,
}

struct RegionEntry {
    record: RegionRecord,
    runtime: Option<RegionRuntime>,
}

struct RegionView {
    by_start: BTreeMap<Bytes, RegionId>,
    by_id: HashMap<RegionId, RegionEntry>,
}

pub(crate) struct RegionRoute {
    pub(crate) region: RegionRecord,
    pub(crate) leader: Option<PeerRecord>,
    pub(crate) leader_term: Option<u64>,
}

pub(crate) struct RegionHeartbeat {
    pub(crate) region: RegionRecord,
    pub(crate) leader: PeerRecord,
    pub(crate) leader_term: u64,
    pub(crate) watermark: i64,
    pub(crate) compact_revision: i64,
    pub(crate) leader_last_log_index: Option<u64>,
    pub(crate) progress: Vec<PeerProgressRecord>,
}

pub(crate) struct BootstrapInput {
    pub(crate) store_id: StoreId,
    pub(crate) region: RegionRecord,
    pub(crate) region_id: IssuedId,
    pub(crate) peer_id: IssuedId,
}

pub(crate) enum HeartbeatOutcome { Applied, StaleDropped }
pub(crate) struct ScanQuery {
    pub(crate) start: Option<Bytes>,
    pub(crate) end: Option<Bytes>,
    pub(crate) limit: NonZeroU32,
}
pub(crate) struct ScanResult {
    pub(crate) routes: Vec<RegionRoute>,
    pub(crate) more: bool,
}
```
模块 ownership 与 crate 内可见性固定如下：

- `model.rs` 定义跨模块传递的 ID、Store/Peer/Region/Bootstrap 记录、心跳输入、路由和扫描输入/结果；这些类型的 Spec 字段使用 `pub(crate)`，不对 crate 外公开。
- `metadata.rs` 独占 `StoreRegistry`、`StoreEntry`、`PublishedMetadata`、`RegionRuntime`、`RegionEntry`、`RegionView` 及其索引 helper。
- `meta_store.rs` 独占持久化记录和 LoadedMetadata；供 Metadata 读取的字段使用 `pub(crate)`。
- `allocator.rs` 独占 AllocatorState。Config 字段保持私有，由 crate 内 getter 提供。

Config getter 精确为 `cluster_id() -> ClusterId`、`listen_address() -> SocketAddr`、`advertise_url() -> &CanonicalUrl`、`data_dir() -> &Path`、`id_window() -> NonZeroU64`。MetaId／ClusterId 提供 `get() -> u64`；StoreId／RegionId／PeerId 仅实现从 MetaId 的显式构造并提供 `meta_id()`／`get()`；IssuedId 提供 crate 内 `new(MetaId)` 与 `meta_id()`；IdRange 提供 `first()`／`count()`。`CorruptState::new(detail: impl Into<String>)` 是唯一构造入口。

锁和取消规则：

1. Allocator 的不可取消 inner task 持有 `state` guard 贯穿计划、`persist_allocator().await` 和内存发布；Metadata 永不反向获取此锁。
2. `Metadata.commit` 串行化全部硬状态写；获得锁后先重查 poisoned。
3. `published` 只做短同步内存访问，不跨 await。条件计划释放读锁后写盘，成功后写锁内一次发布；硬写间由 commit 保证计划未被其他硬写失效，软心跳不能改变硬字段。
4. PutStore／Bootstrap 也由不可取消 inner task 执行。外层 RPC 取消不取消 commit；成功写盘后一定发布或进程结束，响应丢失由幂等合同处理。
5. 固定锁序为 `Allocator.state → Metadata.commit → Metadata.published`；没有反向路径。

## 10. MetaStore、Metadata 与 Allocator 函数

### 10.1 MetaStore

```rust
impl MetaStore {
    pub(crate) async fn open(
        data_dir: PathBuf,
        configured_cluster_id: ClusterId,
    ) -> Result<(Arc<Self>, LoadedMetadata), StartupError>;

    pub(crate) async fn commit_allocator(
        &self,
        record: AllocatorRecord,
    ) -> Result<(), MetaStoreError>;

    pub(crate) async fn commit_store(
        &self,
        record: PersistedStoreV1,
    ) -> Result<(), MetaStoreError>;

    pub(crate) async fn commit_bootstrap(
        &self,
        record: PersistedBootstrapV1,
    ) -> Result<(), MetaStoreError>;
}
```

`open` 不接受或使用 default CF；不存在既有 Scheduler 业务数据需要迁移。

### 10.2 Metadata

```rust
impl Metadata {
    pub(crate) async fn open(
        config: &Config,
        fatal: Arc<FatalState>,
    ) -> Result<(Arc<Self>, AllocatorRecord), StartupError>;

    pub(crate) fn cluster_id(&self) -> ClusterId;
    pub(crate) fn member(&self) -> &SchedulerMemberRecord;
    pub(crate) fn ensure_serving(&self) -> Result<(), Arc<FatalError>>;
    pub(crate) fn subscribe_fatal(&self) -> tokio::sync::watch::Receiver<bool>;

    pub(crate) async fn persist_allocator(
        &self,
        record: AllocatorRecord,
    ) -> Result<(), Arc<FatalError>>;

    pub(crate) fn is_bootstrapped(&self) -> bool;
    pub(crate) async fn bootstrap(
        self: &Arc<Self>,
        input: BootstrapInput,
    ) -> Result<BootstrapRecord, OperationError>;

    pub(crate) async fn put_store(
        self: &Arc<Self>,
        store_id: IssuedId,
        client_url: CanonicalUrl,
        peer_url: CanonicalUrl,
    ) -> Result<StoreRecord, OperationError>;

    pub(crate) fn get_store(&self, id: StoreId) -> Result<StoreRecord, RequestError>;
    pub(crate) fn all_stores(&self) -> Vec<StoreRecord>;
    pub(crate) fn store_heartbeat(
        &self,
        id: StoreId,
        stats: StoreStats,
    ) -> Result<(), RequestError>;

    pub(crate) fn region_heartbeat(
        &self,
        heartbeat: RegionHeartbeat,
    ) -> Result<HeartbeatOutcome, RequestError>;

    pub(crate) fn get_region(&self, key: &[u8]) -> Result<RegionRoute, RequestError>;
    pub(crate) fn get_region_by_id(&self, id: RegionId) -> Result<RegionRoute, RequestError>;
    pub(crate) fn scan_regions(&self, query: ScanQuery) -> Result<ScanResult, RequestError>;
}
```

### 10.3 Allocator

```rust
impl Allocator {
    pub(crate) fn new(
        metadata: Arc<Metadata>,
        persisted: AllocatorRecord,
        window: NonZeroU64,
    ) -> Result<Arc<Self>, CorruptState>;

    pub(crate) async fn allocate(
        self: &Arc<Self>,
        count: NonZeroU32,
    ) -> Result<IdRange, OperationError>;

    pub(crate) fn require_issued(&self, id: MetaId) -> Result<IssuedId, RequestError>;
}
```

分配 `[next,end)`，`end` 由 `next.checked_add(count)` 计算；溢出即 IdExhausted，最大可返回 ID 是 `u64::MAX-1`。扩窗使用饱和加法：

```text
reserved_end = max(old_reserved_end,
                   next.saturating_add(max(window, count)))
```

单批总是同步写 `issued_end=end`，需要时同时写 reserved_end。写成功后设置 `state.next=end`、`state.reserved_end`，并以 Release 发布 AtomicU64；`require_issued` 以 Acquire 读取且只接受 `id < issued_end`。耗尽返回 IdExhausted。

## 11. 硬状态业务合同

### 11.1 PutStore

请求 Store 必须存在，ID 有效且已消费，两个 URL 合法且不同。

- 新 Store：ID 未被任何 claim 使用；检查全体 Store 的 client/peer URL 联合集合；同步写 Store 后，同一 published 写锁内加入 Store claim、记录及双索引。
- 相同 ID、相同规范记录：幂等成功，不写 DB。
- 相同 ID、地址变化：冲突检查逻辑排除本 ID 的旧 URL；允许双地址互换；同步写后原子删除旧索引并发布新记录／索引。
- 其他 Store 占用：AddressOccupied。若两个请求 URL 分别冲突，固定先报告 client_url，再报告 peer_url。
- 当前无 RemoveStore；所有 Store 永久存在并占有当前 URL。

### 11.2 Bootstrap

BootstrapInput 必须满足：

- Store 已注册；
- Region ID／Peer ID 均已消费，与 Store ID 两两不同，claims 未占用；
- `region.id` 等于 region_id proof，唯一 peer ID 等于 peer_id proof；
- 区间固定 `[/registry/,/registry0)`，epoch `(1,1)`；
- 恰一个 Peer，peer.store_id 等于请求 store_id。

无记录时同步写完整 `PersistedBootstrapV1`，随后同一 published 写锁内发布 Bootstrap、Region/Peer claims 和静态 RegionView。完整记录逐字段相同的重试幂等成功；任一字段不同返回 AlreadyBootstrapped，携获胜三个 ID，不覆盖。

发布是线性化点：成功响应前 Bootstrap 标志和静态 Region 同时可见。与提交重叠的读可在发布后看到新状态；不能看到只发布其中之一的部分态。

### 11.3 写失败

RocksDB sync 写返回错误后不发布内存状态，首次错误 poison 实例并触发关闭。磁盘是否已经写入未知：

- Bootstrap／PutStore 只允许重启后用完整相同请求按幂等合同重试；
- AllocId 无返回范围可依赖，重试视为新申请，可能得到原范围或后续范围；
- 当前实例不得继续读写元数据来猜测结果。

## 12. 心跳和查询合同

### 12.1 StoreHeartbeat

Store 必须已注册，`available_bytes <= capacity_bytes`。成功只更新内存 StoreStats，不注册 Store、不更新 URL、不修改 Region；响应 `store_state=UP`，`scheduler_time_unix_ms` 为检查 `i64` 溢出的当前 Unix 毫秒。时钟读取/转换失败为 runtime Status，不 poison 硬状态。

### 12.2 RegionHeartbeat

仅接受 Bootstrap Region。必需 Region/epoch/leader 存在；Region ID、区间、peers 必须与静态记录一致；leader 属于 peers 且其 Store 已注册；term > 0；watermark、compact_revision 非负；progress 不重复且只引用记录 Peer。

- 任一 epoch 分量高于当前，或一高一低：EpochMismatch，不更新。
- 两分量均不高且至少一个较低：成功丢弃，HeartbeatOutcome::StaleDropped。
- epoch 相同但 term 低于当前：成功丢弃。
- epoch 相同且 term 不回退：同一 published 写锁更新 RegionRuntime。

每条输入心跳都产生一条同序响应，包括业务错误；不下发调度指令，不创建 Region，不持久化 Region 缓存。

### 12.3 路由查询

- GetRegion：key 非空，按有限 `[start,end)` 左闭右开查找；未命中返回 RegionNotFound，`region_id=0` 表示按 key 未命中。
- GetRegionById：ID 有效并精确查询；未命中携请求 ID。
- ScanRegions：limit 必须 `1..=10000`；start/end 同时存在时要求 `start<end`；按与查询区间相交筛选，start_key 升序，返回至多 limit 条，存在后续项时 `more=true`；空结果成功。
- Bootstrap 后、首个 RegionHeartbeat 前可返回静态 Region，leader 和 leader_term absent；消费方不得将其当成 Region 不存在。

## 13. 协议适配函数

```rust
fn request_cluster(
    header: Option<native::RequestHeader>,
    expected: ClusterId,
) -> Result<(), RequestError>;
fn response_header(
    cluster_id: ClusterId,
    error: Option<native::Error>,
) -> native::ResponseHeader;
fn request_error(error: RequestError) -> native::Error;

fn decode_alloc_count(count: u32) -> Result<NonZeroU32, RequestError>;
fn decode_store_id(value: u64, field: &'static str) -> Result<StoreId, RequestError>;
fn decode_region_id(value: u64, field: &'static str) -> Result<RegionId, RequestError>;
fn decode_store(store: Option<native::Store>)
    -> Result<(MetaId, CanonicalUrl, CanonicalUrl), RequestError>;
fn decode_bootstrap(
    request: native::BootstrapRequest,
    allocator: &Allocator,
) -> Result<BootstrapInput, RequestError>;
fn decode_store_heartbeat(request: native::StoreHeartbeatRequest)
    -> Result<(StoreId, StoreStats), RequestError>;
fn decode_region_heartbeat(request: native::RegionHeartbeatRequest)
    -> Result<RegionHeartbeat, RequestError>;
fn decode_scan_bounds(request: native::ScanRegionsRequest)
    -> Result<ScanQuery, RequestError>;

fn encode_store(record: StoreRecord) -> native::Store;
fn encode_route(route: RegionRoute) -> native::RegionRoute;
fn encode_id_range(range: IdRange) -> native::AllocIdResponse;
fn encode_bootstrap_error(record: BootstrapRecord) -> native::AlreadyBootstrapped;
fn encode_scan(result: ScanResult) -> native::ScanRegionsResponse;
```

`Config::load` 先解析平铺 `RawConfig`，再调用 `Config::new`，因此零 id_window 统一返回 `ConfigLoadError::Invalid(ConfigError::InvalidIdWindow)`。`decode_bootstrap` 在一个边界函数内完成 wire 形状、ID 类型、Allocator issued proof 及 Region/Peer 冗余字段一致性校验。`count==0` 或 `count>10000` 精确映射 `InvalidRequest.argument(field="count")`；合法 count 但空间不足映射 IdExhausted。协议转换只位于 service 边界；Metadata/Allocator 不依赖 tonic Request/Response。

## 14. tonic Service 精确接口

`Scheduler` 实现 tonic 0.14.6 生成的 `kubemeta_proto::kubemeta::scheduler_server::Scheduler`。Unary 方法签名如下：

| 方法 | 精确签名中的 Request → Response |
|---|---|
| get_members | `Request<GetMembersRequest> → Result<Response<GetMembersResponse>, Status>` |
| is_bootstrapped | `Request<IsBootstrappedRequest> → Result<Response<IsBootstrappedResponse>, Status>` |
| bootstrap | `Request<BootstrapRequest> → Result<Response<BootstrapResponse>, Status>` |
| alloc_id | `Request<AllocIdRequest> → Result<Response<AllocIdResponse>, Status>` |
| put_store | `Request<PutStoreRequest> → Result<Response<PutStoreResponse>, Status>` |
| get_store | `Request<GetStoreRequest> → Result<Response<GetStoreResponse>, Status>` |
| get_all_stores | `Request<GetAllStoresRequest> → Result<Response<GetAllStoresResponse>, Status>` |
| store_heartbeat | `Request<StoreHeartbeatRequest> → Result<Response<StoreHeartbeatResponse>, Status>` |
| get_region | `Request<GetRegionRequest> → Result<Response<GetRegionResponse>, Status>` |
| get_region_by_id | `Request<GetRegionByIdRequest> → Result<Response<GetRegionByIdResponse>, Status>` |
| scan_regions | `Request<ScanRegionsRequest> → Result<Response<ScanRegionsResponse>, Status>` |

流接口：

```rust
type RegionHeartbeatStream = Pin<Box<dyn tonic::codegen::tokio_stream::Stream<
    Item = Result<native::RegionHeartbeatResponse, tonic::Status>,
> + Send + 'static>>;

type TsoStream = Pin<Box<dyn tonic::codegen::tokio_stream::Stream<
    Item = Result<native::TsoResponse, tonic::Status>,
> + Send + 'static>>;

async fn region_heartbeat(
    &self,
    request: tonic::Request<tonic::Streaming<native::RegionHeartbeatRequest>>,
) -> Result<tonic::Response<Self::RegionHeartbeatStream>, tonic::Status>;

async fn tso(
    &self,
    request: tonic::Request<tonic::Streaming<native::TsoRequest>>,
) -> Result<tonic::Response<Self::TsoStream>, tonic::Status>;
```

RegionHeartbeat 每条输入流建立一个任务和容量 1 的 mpsc 输出；逐条读取、处理和发送，以 channel/HTTP2 flow control 提供背压，不创建无界队列。fatal signal、输入 transport/codec 错误或客户端关闭都会终止任务。Tso 立即返回 `Status::unimplemented`。

除 GetMembers 外，所有元数据请求逐条要求 header 且 cluster_id 严格相等。GetMembers 无 header，返回 `header.cluster_id`、唯一成员 `{id:1,address:canonical advertise_url}` 和 `leader_member_id=1`。

## 15. RPC 行为和组件映射

| RPC | 调用路径 | 成功行为 | 业务失败 |
|---|---|---|---|
| GetMembers | Metadata member | 返回集群和单成员 | 无业务 header 校验 |
| IsBootstrapped | Metadata | 读取同一 PublishedMetadata 的标志 | cluster mismatch |
| Bootstrap | Allocator proof → Metadata | 唯一完整记录提交/幂等 | InvalidRequest、StoreNotFound、AlreadyBootstrapped |
| AllocId | Allocator | 批量统一发号 | InvalidRequest、IdExhausted |
| PutStore | Allocator proof → Metadata | 注册或原子换址，返回记录 | InvalidRequest、AddressOccupied |
| GetStore | Metadata | 精确记录 | StoreNotFound |
| GetAllStores | Metadata | store_id 升序全部记录 | cluster mismatch |
| StoreHeartbeat | Metadata | 更新内存统计，返回 UP/时间 | StoreNotFound、InvalidRequest |
| RegionHeartbeat | Metadata | 逐条更新或丢弃旧观察 | RegionNotFound、EpochMismatch、InvalidRequest |
| GetRegion | RegionView | 按 key 路由 | RegionNotFound、InvalidRequest |
| GetRegionById | RegionView | 精确路由 | RegionNotFound、InvalidRequest |
| ScanRegions | RegionView | 相交扫描、排序、more | InvalidRequest |
| Tso | service | 无 | gRPC UNIMPLEMENTED |

## 16. 生成物和消费者迁移清单

1. 修改 `protos/kubemeta/{meta,error,scheduler}.proto`，由 `crates/kubemeta-proto/build.rs` 固定入口全量再生成 Rust。
2. `server/src/service.rs::region_description` 和 KeyOutOfRegion.current_range 改用 `Interval` 非 optional 端点；`server/src/service/kv/convert.rs` 核对数据面 KeyInterval 规则不变。
3. 更新 `server/tests/unit/service.rs`、`server/tests/unit/service/kv.rs`、`server/tests/server.rs` 的 RegionRange/optional 断言。
4. 在 `client/go` 执行 `./generate.sh` 两次并验证生成一致；更新 `api/kubemeta` 的 Store、BootstrapRequest、PutStoreResponse 和 Error kind 生成物。
5. 核对 `client/go/internal/compat` 对 StoreNotFound／IdExhausted 未识别 kind 的保守分类；本阶段不新增猜测性重试。
6. scheduler crate 当前只有打印入口，按 §4 布局整体切换，无真实旧 handler 兼容路径。

M1 实施前的 LSP 基线已核对：Rust `RegionRange` 源码引用全集为 `server/src/service.rs::region_description` 与上述三个测试文件；现有 Rust 源码没有 Scheduler Store 消费者。迁移后必须以 `kubemeta_proto::kubemeta` 重新核对全集；生成物不得手改，不保留旧 DTO、字段别名或 re-export。

## 17. 测试策略和成功标准

遵循[测试规范](../../../conventions/testing.md)。单元测试位于 `scheduler/tests/unit/` 镜像源模块；跨模块行为位于 `scheduler/tests/scheduler.rs`，使用真实 RocksDB、真实 tonic 客户端和相互隔离的临时目录。当前规范禁止生产故障注入钩子；硬写失败合同以错误/资源生命周期审查和真实可达错误传播证明，不伪造通过记录。

| AC | 成功标准 |
|---|---|
| AC-01 | 首次初始化同步持久化 cluster/allocator；相同配置重启恢复；cluster mismatch 和损坏状态拒绝启动 |
| AC-02 | AllocId 只接受 1..=10000；并发范围不重叠；每批 issued_end 先同步后响应；扩窗、取消空洞、耗尽均不回绕 |
| AC-03 | Store 新 claim、规范等价幂等、同 ID 原子换址、跨 client/peer 冲突和并发竞争只有一个获胜者 |
| AC-04 | 不同 Bootstrap 并发只有一个完整记录获胜；完整相同重试成功；所有字段参与幂等比较 |
| AC-05 | Bootstrap 标志和静态 Region 同锁发布；成功后查询可见且 leader absent；重叠读取无部分态 |
| AC-06 | StoreHeartbeat 不注册或改 Region；RegionHeartbeat 不创建 Region，合法观察更新，旧 epoch/term 不回退，伪造归属拒绝 |
| AC-07 | Get/Scan 的有限区间、排序、limit、more、未命中和首个心跳前静态路由符合合同 |
| AC-08 | RegionHeartbeat 容量 1 背压、逐输入一响应、客户端断开和 poison 后流关闭不遗留永久任务 |
| AC-09 | 同步写错误无内存发布，实例 poisoned，RPC 结果未知；重启按磁盘实态恢复 |
| AC-10 | proto、Rust/Go 生成物和全部消费者单版本迁移，重复生成一致，数据面行为无回归 |
| AC-11 | Scheduler 重启恢复四类硬状态，软状态清空；不产生 Store/Raft/MVCC 恢复承诺 |

## 18. 实施后验证命令

| 目的 | 工作目录 | 命令 |
|---|---|---|
| Scheduler 单元 | 仓库根 | `cargo test -p scheduler --lib` |
| Scheduler RPC 集成 | 仓库根 | `cargo test -p scheduler --test scheduler` |
| Rust 全量回归 | 仓库根 | `cargo test --workspace` |
| 格式 | 仓库根 | `cargo fmt --all -- --check` |
| lint | 仓库根 | `cargo clippy --workspace --all-targets -- -D warnings` |
| Go 再生成 | `client/go` | `./generate.sh` 连续两次并比较结果 |
| Go 回归 | `client/go` | `go test ./...` |

这些是后续实现验收命令，本次设计交付不运行生产构建、测试或实际二进制 smoke，也不把未来结果登记为已通过。

## 19. 固定边界与审查结论

始终保持：统一 ID 不复用；硬状态同步写后完整发布；DB 错误结果未知并停服；业务错误统一信封；Region 心跳不创建未知 Region；生成物全量再生成。

未经新裁定不得增加：Store 生命周期、RemoveStore、Split、补副本、调度指令、TSO handler、Region 缓存落盘、通用存储 trait、Store/Raft/MVCC 恢复或兼容 shim。

`SchedulerDesignReviewer2` 对设计草案和落盘文档多轮审查后最终 AGREE。已关闭 URL 默认端口消隐、Allocator 持锁与请求取消、错误和退出类型缺失、消费者清单、活文档防腐及 overview 不变量冲突；结构、函数、线性化点、失败语义和阶段边界无剩余阻断。