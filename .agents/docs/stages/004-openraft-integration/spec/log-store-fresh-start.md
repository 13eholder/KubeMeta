# 规格：log 存储轮——RaftLogStore、RocksDb 封装与 fresh-start 装配

**日期**：2026-09-15
**状态**：已批准（用户裁定四项 + 三项分叉裁决）
**所属 Stage**：[004-openraft-integration](../STAGE.md)
**架构决策**：[ADR-024](../docs/adr/ADR-024-serde-bincode-log-encoding.md)、[ADR-025](../docs/adr/ADR-025-fresh-start-config-assembly.md)；实现 ADR-021 的 meta/log CF 与 key 布局。

## 冻结决策

1. 编码：openraft 开 `serde` feature；bytes 开 serde；bincode 2 `config::standard()`；无版本前缀、无应用 checksum（ADR-024）。
2. 配置七字段；身份必填非零；目录不存在则创建、非空拒绝（ADR-025）。
3. 存储调用同步直调，不 spawn_blocking（ADR-025 §6）。
4. 本轮不写新测试；现有回归必须通过；验收含真实二进制 smoke。

## 磁盘布局（冻结）

CF：`default`（保留不用）、`meta`、`log`。打开参数：`create_if_missing(true)`、`create_missing_column_families(true)`；三个 CF 显式使用 LZ4，其余调优不冻结（ADR-021）。

```text
meta CF:  key = 0x01 | region_id:u64_be | meta_type:u8
log  CF:  key = 0x01 | region_id:u64_be | log_index:u64_be
```

meta_type 编号冻结（ADR-021 §2：RegionMeta 排在其他元数据之前）：

| meta_type | 资源 | value（bincode） |
|---|---|---|
| 0x01 | RegionMeta | 预留，本轮不写 |
| 0x02 | Vote | `Vote<u64>` |
| 0x03 | Committed | `LogId<u64>`（key 不存在 = None） |
| 0x04 | LastPurged | `LogId<u64>`（key 不存在 = None） |

region 前缀后继 = `0x01 | (region_id+1):u64_be`；公开配置拒绝 `region_id == u64::MAX`，RaftLogStore 直接遇到该值时返回 StorageError，不得 panic。index 后继 `index+1` 溢出时用 region 前缀后继替代；该半开上界等于相邻 Region 的 index 0 key，不包含也不删除相邻记录。

## 符号与文件

```text
Cargo.toml                    openraft +serde；bytes +serde；新增 bincode 2（workspace）
server/Cargo.toml             + bincode.workspace（rocksdb 经 rust-rocksdb.workspace 既有）
server/src/raft.rs            mod wal→mod log_store；导出 Wal→RaftLogStore
server/src/raft/rocksdb.rs    RocksDb 真实实现
server/src/raft/wal.rs        删除，新建 raft/log_store.rs：RaftLogStore
server/src/command/*.rs       serde derive（ADR-024 §5 清单）
server/src/server.rs          ServerConfig 七字段；ServerError 新变体；bind 校验与装配
server/src/node.rs            StorageConfig；NodeStorage::new 打开 RocksDb、构造 RaftLogStore
server/src/router.rs          Router::new(region_id)；0=未指定解析填充
server/src/bin/server.rs      Config 七字段
server/config/config.toml     示例更新
server/tests/server.rs        start_server 适配（唯一临时目录 + 非零身份）
server/src/service/kv.rs      store() 测试 helper 适配
```

### RocksDb（薄封装，ADR-021 §8）

```rust
pub(crate) struct RocksDb {
    db: rocksdb::DB,
    sync_write: rocksdb::WriteOptions,   // set_sync(true)，构造时固定
}
impl RocksDb {
    pub(crate) fn open(path: &Path) -> Result<Self, rocksdb::Error>;
    // 统一持久写入：write_opt(batch, &sync_write)
    pub(crate) fn write(&self, batch: WriteBatch) -> Result<(), rocksdb::Error>;
    pub(crate) fn get_pinned_cf(&self, cf: &str, key: &[u8])
        -> Result<Option<rocksdb::DBPinnableSlice>, rocksdb::Error>;
    // 有界迭代：ReadOptions 上下界 + IteratorMode，调用方在同步范围内消费完毕
    pub(crate) fn iterator_cf(&self, cf: &str, opts: ReadOptions, mode: IteratorMode)
        -> rocksdb::DBIterator...;
}
```

- 不解释 Vote/Committed/Region/日志边界，不做 key 编码（RaftLogStore 职责）；错误原样返回。
- CF 句柄经 `cf_handle(name)` 按 &self 借用，方法内创建消费；无动态 CF 管理。

### RaftLogStore

```rust
#[derive(Clone)]
pub(crate) struct RaftLogStore {
    region_id: u64,
    db: Arc<RocksDb>,
}
```

实现 `RaftLogReader<TypeConfig>` 与 `RaftLogStorage<TypeConfig>`（`type LogReader = Self`；`get_log_reader` 返回 `self.clone()`）。

方法行为表（全部同步直调；错误经 `StorageIOError` 便捷构造器映射为 `StorageError::IO`）：

| 方法 | 行为 |
|---|---|
| `append(entries, callback)` | 空 iter 直接返回；一个 WriteBatch 逐条 `put_cf(log, key(index), encode(entry))`；`write`（sync）。成功：`callback.log_io_completed(Ok(()))` 后返回 Ok；失败：`callback.log_io_completed(Err(io))` 后返回 Err——恰好一次 |
| `try_get_log_entries(range)` | lower/upper 由 RangeBounds 映射（Included(x)→key(x)；Excluded(x)→key(x+1)，溢出取 region 后继；Unbounded 上界=region 后继）；Forward 迭代解码至越界 |
| `get_log_state` | last_purged 点查 meta 0x04；last_log 由 `From(region 后继, Reverse)` 定位本 region 末条并解码其 LogId（反向 seek 不越前缀时校验 key 前缀） |
| `truncate(log_id)` | 一个 WriteBatch：`delete_range_cf(log, key(index), region 后继)`；sync |
| `purge(log_id)` | 同一 WriteBatch：`delete_range_cf(log, key(0), 上界=key(index+1) 或 region 后继)` + `put_cf(meta, 0x04, encode(log_id))`；sync（ADR-021 §6 原子性） |
| `save_vote` | `put_cf(meta, 0x02, encode(vote))` sync，返回前持久化 |
| `read_vote` | `get_pinned_cf(meta)` 解码；miss→None |
| `save_committed(Some)` | `put_cf(meta, 0x03, encode(id))` sync |
| `save_committed(None)` | 同 batch `delete_cf(meta, 0x03)` sync——None 是删除，不是跳过（ADR-021 §5） |
| `read_committed` | 点查；miss→None |

bincode 编解码 helper 私有于 log_store.rs；decode 失败 → `StorageError::IO`（`read_logs`/`write_logs` 等对应便捷构造器）。

## 配置与装配

### bin Config（deny_unknown_fields，全部必填）

```rust
struct Config {
    listen_address: SocketAddr,
    data_dir: PathBuf,
    snap_dir: PathBuf,
    cluster_id: u64,
    member_id: u64,
    region_id: u64,
}
```

### ServerConfig / ServerError

```rust
pub struct ServerConfig {
    pub listen_address: SocketAddr,
    pub data_dir: PathBuf,
    pub snap_dir: PathBuf,
    pub cluster_id: u64,
    pub member_id: u64,
    pub region_id: u64,
}

pub enum ServerError {
    InvalidArgument(String),
    Peer(PeerError),
    Io { context: String, source: std::io::Error },
    Network {
        context: String,
        source: Box<dyn Error + Send + Sync>,
    },
    Internal {
        context: String,
        source: Box<dyn Error + Send + Sync>,
    },
}
```

ServerError 按调用方处置语义稳定为五类；bind/local_addr/listen/open/create/read 等操作只通过
`context` 区分，不再形成同构变体。RocksDB 错误归 Io 并保留转换后的 io source；
OpenRaft 配置、创建和初始化错误归 Internal 并直接保留原始 source。

`Server::bind` 顺序：身份/Region 上界/目录 fresh 只读校验 → `TcpSocket::bind` 预留地址但不 listen → `NodeStorage::new(StorageConfig)` 创建目录、打开 RocksDB 并初始化 Raft → `TcpSocket::listen`。端口冲突不得创建目录或写入存储，释放端口后原配置可重试。

### NodeStorage

```rust
pub(crate) struct StorageConfig {
    pub(crate) data_dir: PathBuf,
    pub(crate) snap_dir: PathBuf,
    pub(crate) cluster_id: u64,
    pub(crate) member_id: u64,
    pub(crate) region_id: u64,
}
```

`NodeStorage::new(config: StorageConfig)`：再次校验配置与目录 → 创建 fresh 目录 → 打开 RocksDb → 构造 RaftLogStore 并移入真实 Raft → 构造并持有 GlobalCtx（权威 cluster_id/member_id + 窄句柄）→ Router 注册唯一 Peer。Peer 只保存 region_id 和共享 GlobalCtx。

### Router

- `Router::new(outbound_rx, PeerParams)`：从 params 取得 region_id，构造 Peer 并按该 Region 注册。
- `submit`：查表 `route.region_id`；为 0（未指定）时解析为唯一 Peer——单 Region 期即取表中唯一项，并把 Proposal 的 `route.region_id` 改写为实际值；非零 miss → Unavailable。多 Region 的 0 路由拒绝规则随多 Region 轮定义，不提前实现。

## 测试适配与正确性回归

- 原 log 轮不新增测试的裁定已完成；2026-09-16 针对实际复现缺陷增加永久回归。
- `tests/server.rs` 使用唯一 data_dir/snap_dir；验证端口占用不产生目录副作用、释放端口后原配置可启动，以及最大 Region 在副作用前拒绝。
- `raft/log_store.rs` 验证最大 Region 的范围操作返回 StorageError，并验证最大日志 index 的 purge 不删除相邻 Region index 0。
- 既有 service/router/peer 测试继续走同一真实 NodeStorage/Raft 装配。

## 验收

```sh
cargo fmt --all -- --check
cargo check --workspace --all-targets
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

真实二进制 smoke 从项目根目录启动（程序读取 `server/config/config.toml`）：
1. 空临时 data_dir/snap_dir 启动 → TCP 可连接 → SIGINT 退出 0；
2. 同一 data_dir 二次启动 → panic，诊断含目录路径（NotFresh）；
3. data_dir 下出现 RocksDB 文件（CURRENT/MANIFEST 等），证明真实建库；
4. 身份字段置 0 或 region_id 置 u64::MAX → 在目录副作用前拒绝；
5. 端口占用 → Bind；释放端口后同一配置与路径可启动。

## 当前累计边界

- `Raft::new`、单成员 `initialize` 与真实 `client_write_ff` 已由 StateMachine 轮接入；本规格原先“不接 Raft”的子轮次边界已被 ADR-026 与 state-machine-assembly spec 取代。
- snapshot 构建、接收、安装仍未实现；`get_current_snapshot` 在 fresh-start 下返回 `Ok(None)`，并以 `SnapshotPolicy::Never` 阻止进入未实现 builder。
- 多节点网络、成员变更、恢复旧目录、RegionMeta、Lease/Watch/Compact 仍未实现。
- 非零请求身份仍在 Service 边界拒绝；Router 的远端路由语义未开放。
