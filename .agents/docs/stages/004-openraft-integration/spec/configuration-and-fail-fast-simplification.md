# 规格：可信配置解析、错误简化与 fail-fast

## 状态与授权

2026-09-16，用户批准 [ADR-028](../docs/adr/ADR-028-configuration-and-fail-fast-simplification.md)，要求先固定本 Spec，随后执行全部任务；全部任务完成后必须由 sub-agent 进行独立代码审阅，修复审阅发现后等待用户最终审阅，不提交。后续用户进一步确认：当前只有一个配置维护者，可保证固定 config.toml 正确，并保证每次启动前 `/tmp/kube-meta/data` 不存在或为空。

## 目标

1. `server/src/config.rs` 集中定义和加载分层配置，不执行自定义合法性校验。
2. 配置文件保持 network/node/storage 三层，Serde 负责 schema、必填字段和字段类型解析。
3. 用 `Config + anyhow::Result` 取代 `ServerConfig + ConfigError + ServerError`，不保留兼容别名。
4. 删除 RawConfig、路径正规化、重叠/fresh/identity 校验及对应测试。
5. 将真正的内部不变量破坏改为 panic，并以 release `panic = "abort"` 保证 detached task panic 终止进程。
6. 保持 OpenRaft、MVCC、持久化和请求结果确定性；保留全部近期预留资源。

## 配置接口

### 文件结构

`server/config/config.toml` 固定为：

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

### 类型与信任边界

`Config` 及三个分层结构直接派生 Deserialize：

```rust
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub(crate) network: NetworkConfig,
    pub(crate) node: NodeConfig,
    pub(crate) storage: StorageConfig,
}
```

三个子结构同样使用 `#[serde(deny_unknown_fields)]`。这只定义 TOML schema；不存在 RawConfig、
validate、路径正规化或 fresh 检查。

公共构造入口：

```rust
pub const CONFIG_FILE: &str = "server/config/config.toml";

impl Config {
    pub fn load() -> anyhow::Result<Self>;

    pub fn new(
        listen_address: SocketAddr,
        data_dir: PathBuf,
        snap_dir: PathBuf,
        cluster_id: u64,
        member_id: u64,
        region_id: u64,
    ) -> Self;
}
```

`load` 只读取固定文件并执行 `toml::from_str`；`new` 只供库调用方和集成测试构造同形配置。

### 外部前置条件

用户保证：

- 固定 config.toml 的字段和值正确；
- 当前配置使用绝对 data/snap 路径；
- 每次启动前 `/tmp/kube-meta/data` 必然不存在或为空。

系统不再检查 identity、Region 上界、路径重叠、路径等价或目录 freshness。若保证被违反并触发
内部不变量，按 fail-fast 策略 abort。出现第二配置维护者、动态配置来源或恢复需求时，必须以新 ADR
重新设计验证边界。


## 装配接口

`server/src/lib.rs`：

```rust
pub use config::Config;
pub use server::Server;
```

`Server::bind(config: Config) -> anyhow::Result<Server>`：

1. 配置是受信输入，不检查字段或路径；
2. 先预留 socket；
3. 再创建 data/snap 目录；
4. 打开共享 RocksDB 并装配 Raft；
5. 最后 listen。

`NodeStorage::new(node: NodeConfig, storage: StorageConfig) -> anyhow::Result<Self>` 不再 validate。它创建目录但不再次 read_dir，然后打开 SharedStorage、创建首个 Region log store、装配 Raft/Router/Peer。

`Server::serve` 与 `build_raft` 返回 anyhow Result；每个外部失败点用 Context 保留操作、路径与原始 source。二进制对 load/bind/serve 错误统一以 `{error:#}` panic。

## 请求错误与 fail-fast

PeerError 只保留：

```rust
Unavailable
OutcomeUnknown
FutureRevision
RegionMismatch
```

映射不变：Unavailable、DeadlineExceeded、OutOfRange、Internal。

以下路径直接 panic/assert/expect，不返回 PeerError、StorageError 或 Unavailable：

- Txn/Range 得到错误 outcome 类型；
- 线性读屏障成功后 published index 落后；
- Range 命令进入 Raft 日志；
- 固定 RocksDB CF 缺失；
- Router peer map 锁中毒；
- 合法 Region 无法计算后继。

工作区根 `Cargo.toml` 增加：

```toml
[profile.release]
panic = "abort"
```

`profile.dev` 和测试行为不改。不得引入 catch_unwind 或 actor supervisor 取代 abort 策略。

## 存储错误

删除只有透明包装与不变量变体的 DbError：

- RocksDb 的可恢复引擎调用直接返回 `rust_rocksdb::Error`，范围限于 raft 模块内部；
- 固定 CF 通过 `expect` 取得；
- DbIterator 的 Item 直接携带引擎错误；
- LogStoreError 直接以 `Db(#[from] rust_rocksdb::Error)` 收敛引擎失败；
- 删除 NoRegionSuccessor，Region 后继计算使用 expect；
- OpenRaft trait 边界现有 read_vote/write_vote/read_logs/write_logs 上下文保持。

磁盘 key、value 编码、CF、WriteBatch、sync/WAL 和 Region 前缀不变。

## 必须保留的预留资源

以下资源和所有权不得删除或缩减：

- `NodeStorage.storage: SharedStorage`；
- `NodeStorage.ctx: Arc<GlobalCtx>`；
- `GlobalCtx.router_sender`；
- `Router.outbound_rx`；
- `SharedStorage` 类型及 clone/log_store factory；
- `storage.snap_dir` 配置和目录。

允许针对性 `#[allow(dead_code)]`，并保留近期多 Region、网络、dispatch、snapshot 消费者说明。不得改为单 Region `open_log_store` 工厂。

## 测试策略

### 保留或调整的行为测试

- 分层 TOML 成功解析；
- 外层未知表、各内层未知字段拒绝；
- 端口冲突不创建目录，释放端口后同一 Config 可启动；
- Txn 回执关闭为 OutcomeUnknown；Range 回执关闭为 Unavailable；
- 真实单 voter Txn/Range、FutureRevision、身份 header 不变；
- SharedStorage 两 Region 隔离和最大 log index purge 保持。

### 删除的测试

- identity、Region 上界、路径重叠、路径正规化和目录 fresh；
- ConfigError/ServerError 具体变体匹配；
- bootstrap-consumed 文案/链；
- InvariantViolation→gRPC Internal；
- 错误 outcome 返回普通错误；
- 最大 Region log store 返回 StorageError。

不为每个 panic 分支新增只固定实现结构的 `should_panic` 测试。release abort 用真实子进程 smoke 验证，不在 Rust test harness 内验证。

## 文件范围

- 新增：`server/src/config.rs`
- 修改：根 `Cargo.toml`
- 修改：`server/config/config.toml`
- 修改：`server/src/{lib,server,node,peer,router,service}.rs`
- 修改：`server/src/bin/server.rs`
- 修改：`server/src/raft/{rocksdb,log_store,state_machine}.rs`
- 修改：`server/tests/server.rs`
- 文档只新增/更新 ADR-028 与本 Spec；不追改封版历史 ADR/Spec/Verify。

## 不变量与非目标

必须保持：

- 单 voter OpenRaft 写入、ReadIndex、revision 和 batch-end publication；
- MvccView 封装与唯一 ArcSwap；
- Txn admission 后 OutcomeUnknown；
- 一节点一个共享 DB 与多 Region 前缀隔离；
- 存储格式与同步持久化策略；
- 全部预留资源。

不实现：snapshot、恢复、多节点网络、membership、Watch、Lease、Compact、幂等键、重试、bootstrap marker、目录锁。

## 实施顺序

1. config.rs 收敛为直接 Config 反序列化和 infallible Config::new；
2. 删除 RawConfig、validate、normalize_path、validate_fresh_dir 和失效测试；
3. 保持 Peer/Router/Service/StateMachine 不变量 fail-fast；
4. 保持 RocksDb/LogStore 精简错误边界；
5. 保持 release panic abort；
6. fmt/check/test/clippy 与真实启动 smoke；
7. sub-agent 独立审阅；
8. 修复审阅发现并重跑受影响验证；
9. 保持未提交，等待用户审阅。

## 验收命令

```sh
cargo fmt --all -- --check
cargo check --workspace --all-targets
cargo test -p server
cargo clippy -p server --all-targets -- -D warnings
cargo build --release -p server
```

## 成功标准

1. 配置定义与加载只存在于 config.rs，且无 RawConfig、自定义 validate、路径正规化或 fresh 检查。
2. ConfigError、ServerError、InvariantViolation、bootstrap-consumed、DbError、NoRegionSuccessor 不存在。
3. server/node/storage 不执行配置或目录合法性校验。
4. 分层配置解析与关键行为测试通过。
5. release panic 确认结束整个进程。
6. 全部预留资源仍存在，所有权未缩减。
7. 全门禁、真实 smoke 和 sub-agent 审阅完成；无未修复高/中风险问题。
8. 不提交，等待用户最终审阅。
