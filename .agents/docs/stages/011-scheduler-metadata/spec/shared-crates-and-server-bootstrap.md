# Spec：共享 crates 迁移与 Server Bootstrap

**日期**：2026-10-15  
**状态**：最终设计已接受，待 Task Contract 实施  
**适用决定**：[ADR-051](../docs/adr/ADR-051-shared-crates-and-server-bootstrap.md)（已接受）

## 1. 目标

本 Spec 定义两项 Stage 011 前置重构：

1. 将语言无关 protobuf 源移到根 `protos/`，将 Rust 生成和 RocksDB 机制放入 `crates/` 下独立库。
2. 将 Server 的 I/O、client listener、持久资源和 Region 启动集中到 `bootstrap` 模块，保持所有 `new` 为纯构造；peer 端点（配置、第二个 listener、双服务生命周期）随真实 Raft transport 合同另行冻结。

本 Spec 已由用户于 2026-10-15 接受；源码实施只按 Stage 011 的 READY Task Contract 分批执行，M1／M2／M3 分开评审和验证。

## 2. 不做

- 不改变 protobuf package、field number、RPC 方法或业务语义。
- 不提交 Rust 生成代码。
- 不实现新的 Raft transport schema／handler。
- 不引入 `peer_listen_address`／`peer_url` 配置字段与第二个 listener，不绑定无 handler 的 peer listener，不创建 no-op/fake Peer 服务。
- 不新增 `BoundListeners` 等网络资源包装类型。
- 不实现 Store 身份文件、Scheduler 网络客户端或完整 PutStore 启动流程。
- 不引入存储 trait、通用事务层、CAS 抽象、异步 RocksDB wrapper、Builder 或依赖注入容器。
- 不改变 Raft key layout、bincode 编码、MVCC、路由或请求行为。

## 3. 当前事实与迁移面

- workspace 成员为 `scheduler`、`server`、`proto`。
- `proto/` 同时包含 `protos/`、`build.rs`、`src/lib.rs` 和 Cargo manifest。
- Rust 生成入口只编译 `kubemeta/{meta,error,kv,scheduler}.proto`，native bytes 生成 `bytes::Bytes`。
- Go 生成入口 `client/go/generate.sh` 的 `source_root` 固定为 `proto/protos`。
- LSP 核对 `proto::kubemeta` 有 26 个 Rust 源／测试引用。
- `server/src/raft/rocksdb.rs::RocksDb` 有 9 个语义引用，仅由 `raft/log_store.rs` 直接消费。
- `server::start` 有 9 个调用／测试引用；`Server::new` 只有 crate 根启动编排一个调用方。
- 当前 `server::reserve` 使用 TcpSocket bind，`Server::serve` 才 listen；`test_bind_conflict` 保证端口冲突不创建 data/snap 目录。

## 4. 目标目录

```text
Cargo.toml
protos/
  kubemeta/
    meta.proto
    error.proto
    kv.proto
    scheduler.proto
  etcd/
    cluster.proto
    kv.proto
    lease.proto
    maintenance.proto
    mvcc.proto
    watch.proto
  gogoproto/
    gogo.proto
crates/
  kubemeta-proto/
    Cargo.toml
    build.rs
    src/lib.rs
  kubemeta-rocksdb/
    Cargo.toml
    src/lib.rs
server/
scheduler/
client/go/
```

根 workspace 显式列出成员，不使用 `crates/*` 通配：

```toml
[workspace]
resolver = "2"
members = [
  "crates/kubemeta-proto",
  "crates/kubemeta-rocksdb",
  "scheduler",
  "server",
]

[workspace.dependencies]
kubemeta-proto = { path = "crates/kubemeta-proto" }
kubemeta-rocksdb = { path = "crates/kubemeta-rocksdb" }
```

`proto = { path = "proto" }` 删除。`rust-rocksdb` 可继续由 workspace 锁定版本，但只有 `kubemeta-rocksdb` 直接声明该依赖；server/scheduler 不直接依赖它。

## 5. `kubemeta-proto` crate

### 5.1 Manifest

```toml
[package]
name = "kubemeta-proto"
version.workspace = true
edition.workspace = true
repository.workspace = true
license.workspace = true
publish = false

[lib]
name = "kubemeta_proto"
path = "src/lib.rs"

[dependencies]
prost.workspace = true
tonic.workspace = true
tonic-prost = "0.14"

[build-dependencies]
anyhow.workspace = true
protoc-bin-vendored = "3"
tonic-build = "0.14"
tonic-prost-build = "0.14"
```

### 5.2 Build 输入

```rust
let proto_root = PathBuf::from(env::var("CARGO_MANIFEST_DIR")?)
    .join("../../protos");
```

编译文件固定为：

```text
kubemeta/meta.proto
kubemeta/error.proto
kubemeta/kv.proto
kubemeta/scheduler.proto
```

includes 固定为 `[proto_root, protoc_bin_vendored::include_path()]`，继续使用 vendored protoc 和 `.bytes(".kubemeta")`。生成输出只进入 `OUT_DIR`。

### 5.3 导出

```rust
//! KubeMeta 原生 Rust protobuf 与 tonic 服务定义。

pub mod kubemeta {
    include!(concat!(env!("OUT_DIR"), "/kubemeta.rs"));
}
```

所有 Rust 消费者一次切换：

```rust
use kubemeta_proto::kubemeta;
```

不得保留名为 `proto` 的 dependency alias 或兼容 re-export。

### 5.4 Go 生成

`client/go/generate.sh` 唯一源根改为：

```bash
source_root="$repo_root/protos"
```

其余 frozen protoc、插件版本、native/compat 输出规则和“连续两次生成一致”合同不变。

## 6. `kubemeta-rocksdb` crate

### 6.1 Manifest

```toml
[package]
name = "kubemeta-rocksdb"
version.workspace = true
edition.workspace = true
repository.workspace = true
license.workspace = true
publish = false

[lib]
name = "kubemeta_rocksdb"
path = "src/lib.rs"

[dependencies]
rust-rocksdb.workspace = true
```

### 6.2 导出面

```rust
pub use rust_rocksdb::{
    ColumnFamily,
    DBPinnableSlice,
    Direction,
    Error,
    IteratorMode,
    ReadOptions,
    WriteBatch,
};

pub struct Db {
    db: rust_rocksdb::DB,
    sync_write: rust_rocksdb::WriteOptions,
}
```

`Db` 是必要新类型：它让原始 DB 与 `sync=true` 写策略不可分离，禁止 server/scheduler 直接选择非同步写入口。

### 6.3 精确方法

```rust
impl Db {
    pub fn open(
        path: &Path,
        column_families: &[&'static str],
    ) -> Result<Self, Error>;

    pub fn column_family(
        &self,
        name: &'static str,
    ) -> &ColumnFamily;

    pub fn write_sync(
        &self,
        batch: WriteBatch,
    ) -> Result<(), Error>;

    pub fn get_pinned_cf<'a>(
        &'a self,
        column_family: &ColumnFamily,
        key: &[u8],
    ) -> Result<Option<DBPinnableSlice<'a>>, Error>;

    pub fn iterator_cf<'a>(
        &'a self,
        column_family: &ColumnFamily,
        options: ReadOptions,
        mode: IteratorMode<'a>,
    ) -> impl Iterator<Item = Result<(Box<[u8]>, Box<[u8]>), Error>> + 'a;
}
```

### 6.4 打开与 CF 合同

`open`：

- 业务调用方必须传入固定的非空具名 CF 列表，不声明或使用 `default`；该约束由调用方常量和装配保证，共享 crate 不重复校验；
- DB Options 开启 `create_if_missing(true)` 与 `create_missing_column_families(true)`；
- 为引擎 default CF 和调用方给出的全部具名 CF 构造 `DBCompressionType::None` descriptor，并一次调用 `DB::open_cf_descriptors`；
- 业务代码不查询或写入 default CF；显式 default descriptor 只用于重开时列出全部现存 CF并固定无压缩选项；
- 构造 `WriteOptions` 并设置 `sync=true`。

`rust-rocksdb` 0.25.0 在 descriptor 打开路径中自行保证引擎 default CF 存在；本项目不在其中存放业务数据，不维护其 handle 或压缩合同。版本化依据见[运行时依赖事实](../../../domain/scheduler-runtime-dependencies.md)。

`column_family` 的调用方只传已声明的具名 CF；实现不重复校验名称，找不到句柄时 fail-fast：

```rust
self.db
    .cf_handle(name)
    .unwrap_or_else(|| panic!("declared column family must exist: {name}"))
```

真实 open/get/write/iterator 引擎失败返回 rust-rocksdb Error；固定 CF 缺失不作为可恢复错误传播。

### 6.5 Server 消费

Server 保留：

```rust
const META_CF: &str = "meta";
const LOG_CF: &str = "log";

pub(crate) struct SharedStorage {
    db: Arc<kubemeta_rocksdb::Db>,
}
```

```rust
let db = kubemeta_rocksdb::Db::open(path, &[META_CF, LOG_CF])?;
```

`SharedStorage`、`RaftLogStore`、Region 前缀、meta_type、日志 key 和 bincode 保持在 `server::raft`。

### 6.6 Scheduler 消费

Scheduler 的私有 MetaStore 改为：

```rust
const META_CF: &str = "meta";

pub(crate) struct MetaStore {
    db: Arc<kubemeta_rocksdb::Db>,
}

let db = kubemeta_rocksdb::Db::open(path, &[META_CF])?;
```

全部点查、迭代和 `WriteBatch` 操作显式使用 `db.column_family(META_CF)`；default CF 不承载 Scheduler 数据。Metadata 的 global commit、不可取消 task、编码、poison 和 `spawn_blocking` 归 Scheduler，不进入共享 crate。

## 7. Server Client 端点配置

现有 `NetworkConfig` 原地修改，不增加 EndpointConfig 类型：

```rust
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NetworkConfig {
    pub(crate) client_listen_address: SocketAddr,
    pub(crate) client_url: String,
}
```
`Config::new` 同步改为：

```rust
pub fn new(
    client_listen_address: SocketAddr,
    client_url: String,
    data_dir: PathBuf,
    snap_dir: PathBuf,
    cluster_id: u64,
    member_id: u64,
) -> Self;
```

调用方显式提供监听地址与通告 URL；构造函数只保存字段，不解析、规范化或互相推导。

配置边界：

- 现有 `listen_address` 字段由 `client_listen_address` 替换，`client_url` 新增；`Config::new` 与 `server/config/config.toml` 同步迁移。
- listen address 与 advertise URL 独立，不从彼此推导。
- URL 规范化和跨 Store 唯一性以 Scheduler ADR-050／Spec 为权威；Store 在 PutStore 响应中取得规范化记录。
- 本 Spec 不新增第二套 URL 规范化规则。
- `peer_listen_address`／`peer_url` 及双 listen address 互异校验不在本 Spec 落地，随真实 Peer transport 合同引入；届时 peer listener 同样先于任何持久状态 bind。

## 8. Bootstrap 模块与错误

### 8.1 模块

```text
server/src/bootstrap.rs
server/src/bootstrap/node.rs
server/src/bootstrap/region.rs
```

`lib.rs`：

```rust
mod bootstrap;

pub use bootstrap::{BootstrapError, start};
```

删除根 `StartupError` 和 `node::bootstrap` 出口。

### 8.2 唯一错误类型

```rust
#[derive(Debug, thiserror::Error)]
#[allow(clippy::large_enum_variant)]
pub enum BootstrapError {
    #[error("bind client endpoint {address}")]
    BindClient {
        address: SocketAddr,
        #[source]
        source: std::io::Error,
    },

    #[error("prepare directory {path}")]
    PrepareDirectory {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error("open rocksdb storage")]
    RocksDb(#[source] kubemeta_rocksdb::Error),

    #[error("start region {region_id}")]
    Region {
        region_id: u64,
        #[source]
        source: RaftStartError,
    },

    #[error("region {region_id} startup timed out")]
    RegionTimeout { region_id: u64 },
}
```

不新增 StartupError、NodeStartError、RegionStartError。ConfigLoadError 保持现有独立出口。

### 8.3 Client listener 绑定

```rust
async fn bind_client_listener(
    network: &NetworkConfig,
) -> Result<TcpListener, BootstrapError>;
```

执行 `TcpListener::bind(network.client_listen_address)`，一次调用同时完成 bind/listen。失败时不创建 data/snap 目录；成功后 listener 由调用方持有，以命名参数传入 `Server::new`。

不新增网络资源包装类型：失败释放由所有权保证，实际地址经 `TcpListener::local_addr()` 查询，角色由命名参数区分。

### 8.4 Node 与 Region 函数

```rust
async fn bootstrap_node(
    config: Config,
    store_meta: StoreMeta,
) -> Result<Arc<NodeStorage>, BootstrapError>;

async fn bootstrap_regions(
    node: Arc<NodeStorage>,
) -> Result<(), BootstrapError>;

async fn bootstrap_region(
    node: Arc<NodeStorage>,
    region_id: u64,
    deadline: Instant,
) -> Result<(), BootstrapError>;
```

`bootstrap_node` 消费已完成 listener 绑定的 `Config`，创建目录、打开一次 SharedStorage、构造 `Arc<GlobalCtx>` 与 `NodeStorage`，然后调用 `bootstrap_regions`。消费所有权避免为了装配共享上下文而克隆包含路径与 URL 的配置。每个 Region 继续执行 `create_peer → Peer::start → add_peer`；deadline、首错取消、panic 传播和“启动成功后才登记”保持当前合同。

### 8.5 总入口

```rust
pub async fn start(
    config: Config,
) -> Result<Server, BootstrapError>;
```

顺序：

```text
构造未共享 StoreMeta 与初始 Region 描述
→ bind_client_listener
→ bootstrap_node 消费 Config／StoreMeta，并在内部构造 Arc<GlobalCtx>、目录、DB、Node 与 Regions
→ Server::new
```

任何目录／DB／Raft 操作必须晚于 client listener 绑定成功。

## 9. Server 构造与运行

```rust
pub struct Server {
    client_listener: TcpListener,
    node: Arc<NodeStorage>,
}

impl Server {
    pub(crate) fn new(
        client_listener: TcpListener,
        node: Arc<NodeStorage>,
    ) -> Self;

    pub fn client_addr(&self) -> SocketAddr;

    pub async fn serve<F>(
        self,
        shutdown: F,
    ) -> anyhow::Result<()>
    where
        F: Future<Output = ()> + Send + 'static;
}
```

`Server::new` 只字段赋值。`client_addr()` 经 `client_listener.local_addr()` 现取。`serve`：

- client listener 注册真实 `kubemeta.Kv`；
- 服务／accept 错误沿现有 `anyhow` 出口上抛，bin 终止进程；
- 外部 shutdown 结束服务循环。

Raft transport service 类型和 proto 尚无已接受合同，因此本 Spec 不命名或伪造 handler。peer listener 的绑定顺序与双服务共同生死（任一循环失败关闭整个 Store 并等待另一循环退出）作为既定约束，随 Peer transport 合同落地；不得使用空 tonic Router 代替。

## 10. Store 注册和 readiness 边界

本 Spec 不冻结 Store 身份文件或 Scheduler 客户端实现，但固定以下前置条件：

1. client listener 已成功绑定；peer listener 引入后此条扩展为双 listener；
2. Node/Region 已启动完成；
3. client 数据面 handler 可构造；发布 `peer_url` 前真实 Raft transport handler 必须可构造；
4. `client_url` 来自配置，不从 local address 猜测；`peer_url` 引入后同样；
5. 满足以上条件后才允许 `PutStore` 发布 URL。

PutStore 与 serve loop 的精确竞态、失败补偿和 readiness 信号由后续 Server 身份／启动 Spec 冻结。当前无 Store 移除或租约，不得声称注册等于存活。

## 11. 可观察行为变化

- 删除 Bind／Listen 两阶段；`TcpListener::bind` 同时进入 listen。
- bootstrap 完成前，TCP 握手可能进入 backlog，但 RPC 不被消费。
- `test_start_before_serve` 的 ConnectionRefused 断言删除，不以“连接成功但请求超时”等 wiring 测试重新固定偶然行为。
- `test_bind_conflict` 继续证明 client 端口冲突不创建 data/snap 目录；peer 冲突场景随 Peer transport 合同补充。
- `local_addr()` 被 `client_addr()` 取代；全部调用方一次迁移，不留旧别名。

## 12. 新类型清单与理由

| 类型 | 状态 | 理由 |
|---|---|---|
| `kubemeta_rocksdb::Db` | 新增 | 将 DB 与 sync=true 写策略绑定，阻止绕过 durable write |
| `BoundListeners`／`BoundEndpoint` | 禁止 | 所有权与 `?` 已提供失败释放，`local_addr()` 随时可查，`Server::new` 命名参数承担角色区分 |
| `ColumnFamilySpec` | 禁止 | 名称切片和统一无压缩选项已足够 |
| `Startup`／Builder／DI 类型 | 禁止 | 单一装配函数更清楚 |
| `StartupError`／NodeStartError／RegionStartError | 禁止 | BootstrapError 已完整聚合 |
| `DbError` | 禁止 | 保留 rust-rocksdb 原始错误即可 |
| `DbIterator` wrapper | 禁止 | `impl Iterator` 足以隐藏具体类型且无转发样板 |
| MetaStore trait | 禁止 | 没有第二个真实实现 |

任何实施中新增结构体／枚举必须说明它守住的非法状态或所有权边界；仅减少参数数量、包装单一实现或为未来扩展不构成理由。

## 13. 迁移顺序

### M1：schema 与 Rust proto crate

- 移动 `proto/protos/** → protos/**`；
- 移动并改名 Rust crate为 `crates/kubemeta-proto`；
- 更新 workspace、server/scheduler Cargo、26 个 Rust 引用、Go 生成脚本和活文档；
- 删除旧 `proto/`；
- Rust build 与 Go 连续生成验证通过后结束。

### M2：RocksDB crate

- 建立 `crates/kubemeta-rocksdb`；
- 移动通用机制，保留 server CF/key 语义；
- Server 改用共享 Db 并移除直接 rust-rocksdb 依赖；
- 同步 ADR-050 Scheduler MetaStore 字段；
- Server LogStore 行为和持久测试无变化。

### M3：bootstrap 模块整理

- 移动 root start、node/bootstrap 及错误；
- 删除 StartupError、TcpSocket 和 reserve/listen 两阶段；
- 迁移 `NetworkConfig` 与 `server/config/config.toml` 到 client 端点字段；
- 保持单 client 路径当前行为外的业务语义不变；
- peer 端点（配置字段、第二个 listener、双服务）整体等待真实 Peer transport 合同，禁止提交半实现。

M1、M2、M3 分开评审和验证，不在同一不可定位提交中混合。

## 14. 受影响文件与消费者

至少包括：

```text
Cargo.toml
Cargo.lock
proto/**                       删除
protos/**                      新位置
crates/kubemeta-proto/**
crates/kubemeta-rocksdb/**
server/Cargo.toml
server/config/config.toml
server/src/config.rs
server/src/lib.rs
server/src/server.rs
server/src/node.rs
server/src/node/bootstrap.rs   删除／迁移
server/src/raft.rs
server/src/raft/log_store.rs
server/src/raft/rocksdb.rs     删除
server/tests/server.rs
server/tests/unit/**
scheduler/Cargo.toml
client/go/generate.sh
docs/proto.md
.agents/docs/architecture/{overview,module-boundaries,request-flow}.md
.agents/docs/domain/scheduler-runtime-dependencies.md
Stage 011 ADR/Spec/Plan/Task
```

历史 Stage 和旧 ADR 保留原路径叙述，不批量改写历史证据；当前活文档和活动 Stage 使用新路径。

## 15. 验收条件

### AC-01：目录与唯一源

- 根 `protos/` 是唯一 schema 源；旧 `proto/` 不存在；Rust/Go 都从同一源生成。
- workspace 只有新 crate 路径，无 proto alias 或重复 build.rs。

### AC-02：Rust/Go 生成

- `kubemeta_proto::kubemeta` 生成成功；全部 Rust 消费者迁移。
- Go `generate.sh` 连续运行两次无差异。
- 不手改任何生成物。

### AC-03：RocksDB 边界

- server/scheduler 不直接依赖 rust-rocksdb。
- `Db::write_sync` 是唯一共享写入口。
- 声明 CF 可读写；访问未声明 CF 的聚焦测试 fail-fast。
- Server `meta`/`log` 与 Scheduler `meta` 具名 schema 不进入共享 crate；业务调用方不能声明或查询 default CF。

### AC-04：Bootstrap 与错误

- lib.rs 只 re-export start/BootstrapError；StartupError 不存在。
- 构造器无 I/O／spawn／await。
- Region 继续按 create→start→add，超时与取消合同不变。

### AC-05：Client 端点 bind

- client listener 绑定成功后才触碰 data/snap；bind 冲突无目录副作用。
- 端口 0 的实际地址经 `client_addr()` 可查询。
- 旧 ConnectionRefused 行为不再作为测试合同。

### AC-06：无假能力

- Peer transport 未接受前没有 peer 端点配置、空 peer listener、no-op handler 或 PutStore 假 peer_url。
- 双服务接入后任一服务失败会关闭整个 Store（随 Peer transport 合同验收）。

### AC-07：回归

- Server 现有 KV 行为、Raft 日志布局、错误信封和 fresh-start 前提不变。
- Cargo workspace、Server 单元/集成测试、Scheduler 后续测试和 Go 测试通过。

## 16. 用户批准记录

用户于 2026-10-15 接受：

- crate/package 名称；
- RocksDB 导出面和 CF fail-fast；
- `BootstrapError` 合并；
- 不新增网络资源包装类型，client listener 以命名参数传入 `Server`；
- client listener 在持久 bootstrap 前进入 listen 的可观察后果；
- peer 端点整体延后到 Peer transport 合同的阻断边界；
- M1 → M2 → M3 迁移顺序。

实施任务以本 Spec 的 AC-01～AC-07 为父级验收来源；Task Contract 只投影已接受边界，不重新设计接口。