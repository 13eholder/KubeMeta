# 规格：ADR-027 错误与 MVCC 边界收敛

## 状态与授权

2026-09-16，用户批准 ADR-027，并要求形成实施 Spec、Task/Todo 和每个 Task 的 Contract。本规格冻结 ADR-027 的实现行为；主模型按仓库分工规范亲自执行，不委派其他模型。实现前不得重新决定错误平面、存储所有权、MVCC 视图或 bootstrap 失败语义。

权威决策：[ADR-027](../docs/adr/ADR-027-error-mvcc-boundary-convergence.md)。

## 目标

1. raft 存储模块完全封装 rust-rocksdb 类型和错误；NodeStorage 持有节点级不透明共享存储资源，多 Region 复用同一 DB。
2. 请求错误与生命周期错误分面；领域层使用 thiserror，bin/Node/Server 装配边界使用 anyhow context。
3. MVCC 通过 opaque MvccView 提供不可变读取；raft 不依赖 State、Backend 或 LATEST_REVISION。
4. Txn 回执丢失、内部不变量失败、配置路径重叠和 bootstrap 消耗状态具有明确、可观察的语义。
5. 保持真实单 voter Txn/Range、revision、读屏障、批次末四元组发布和 fresh-start fail-closed 行为。

## 技术栈与依赖

- Rust 2024；OpenRaft `=0.9.25`、Tokio、ArcSwap、imbl、rust-rocksdb 0.25、thiserror。
- `anyhow` 已在 workspace 依赖中，server crate 增加 `anyhow.workspace = true`；不新增其他依赖。
- 不修改 proto，不生成新 wire 字段，不改变已有 gRPC service 定义。

## 冻结架构

### 1. MVCC 视图边界

`State`、Backend、LATEST_REVISION 只在 `mvcc/**` 内可见。`mvcc.rs` 仅向上层导出 MvccStateMachine 与 MvccView。

```rust
pub(crate) struct MvccStateMachine { /* private writer state */ }

#[derive(Clone)]
pub(crate) struct MvccView { /* private immutable state + revision */ }

impl MvccStateMachine {
    pub(crate) fn new() -> Self;
    pub(crate) fn apply_txn(&mut self, txn: TxnCommand) -> TxnOutcome;
    pub(crate) fn view(&self) -> MvccView;
}

impl MvccView {
    pub(crate) fn revision(&self) -> i64;
    pub(crate) fn range(&self, command: &RangeCommand) -> RangeOutcome;
}
```

- `MvccView::range` 独占 latest revision 解析、历史读和 Backend 调用；raft 不再导入 LATEST_REVISION。
- view 使用现有 imbl 结构共享，生成视图不得全量复制键空间。
- raft::AppliedView 固定为 `{ mvcc: MvccView, last_applied, membership }`。
- ArcSwap 仍仅位于 raft StateMachine；apply 批次末一次发布，先于 apply 返回。
- Snapshot 仍未实现；本轮只确保未来 builder 可固定 AppliedView 并通过 MvccView 访问业务状态。

### 2. 共享存储与局部错误

`RocksDb` 不再从 `raft.rs` 导出，Node 不直接构造或导入 RocksDb。raft 模块提供不透明节点级共享句柄 `SharedStorage`：

```rust
#[derive(Clone)]
pub(crate) struct SharedStorage { /* Arc<RocksDb> */ }

impl SharedStorage {
    pub(crate) fn open(path: &Path) -> Result<Self, DbError>;
    pub(crate) fn log_store(&self, region_id: u64) -> RaftLogStore;
}
```

- NodeStorage 持有 SharedStorage；首个及未来 Region 的 RaftLogStore 均从该句柄创建。
- `SharedStorage::log_store` 不打开 DB，不创建第二个数据库实例。
- `RocksDb` 保持 raft 私有；不得新增通用 StorageEngine trait。

`DbError` 至少包含：

```rust
#[derive(Debug, thiserror::Error)]
pub(crate) enum DbError {
    #[error(transparent)]
    Engine(#[from] rust_rocksdb::Error),
    #[error("fixed column family does not exist: {0}")]
    MissingColumnFamily(&'static str),
}
```

- `open/write/get_pinned_cf/iterator` 不向外泄漏 rust_rocksdb::Error。
- `cf()` 改为返回 Result；固定 CF 缺失不得 panic。
- log_store 的 key-space、bincode 与 DbError 先收敛为局部 LogStoreError，再在 OpenRaft trait 方法边界按 read_vote/write_vote/read_logs/write_logs 转为 StorageError。
- `DbError`/`LogStoreError` 不依赖 ServerError、anyhow 或 OpenRaft 操作上下文。

### 3. 请求错误语义

`NodeStorage::txn/range` 返回 `Result<Served<_>, PeerError>`；Service 直接穷举 PeerError。ServerError 不再包含 Peer 变体。

PeerError 冻结为：

```rust
pub enum PeerError {
    Unavailable,
    OutcomeUnknown,
    FutureRevision,
    RegionMismatch,
    InvariantViolation(&'static str),
}
```

映射：

| PeerError | gRPC |
|---|---|
| Unavailable | Unavailable |
| OutcomeUnknown | DeadlineExceeded |
| FutureRevision | OutOfRange |
| RegionMismatch | Internal |
| InvariantViolation | Internal |

Router 回执规则：

- command mailbox `send` 失败：Unavailable；
- send 成功后 Txn oneshot 关闭：OutcomeUnknown；
- send 成功后 Range oneshot 关闭：Unavailable。

以下路径必须改为 InvariantViolation：

- Txn 入口得到非 Txn outcome；
- Range 入口得到非 Range outcome；
- ensure_linearizable 成功后 published applied index 仍落后 read_log_id；
- 其他 command/outcome 配对破坏。

### 4. 生命周期错误与 anyhow

ServerError 只服务 `Server::bind/serve` 生命周期，类别固定为：

- InvalidArgument；
- Io；
- Network；
- Internal。

领域错误继续使用 thiserror。bin/Node/Server 在边界用 anyhow Context 添加操作、路径与节点信息；不得在 RocksDb、LogStore、MVCC、Peer 的返回签名中使用 anyhow。

- InvalidArgument 包装类型化 ConfigError；
- std::io、DbError、OpenRaft Fatal/InitializeError、tonic transport 保留原始 cause，可通过 anyhow chain/downcast 诊断；
- 删除 `context: String + Box<dyn Error>` 同构字段和泛型 boxing helper；
- `server_status` 改为 `peer_status(PeerError)`，不再匹配生命周期错误。

二进制 `load_config` 返回 anyhow Result，使用 `.with_context(...)` 保留文件读取和 TOML 解析错误链；main 保持既有 panic 退出决定，但打印完整链。

### 5. ConfigError、路径重叠与 bootstrap

ConfigError 类型化表达：

- 零 cluster/member/region 身份；
- `region_id == u64::MAX`；
- 非 fresh 目录；
- data_dir 与 snap_dir 重叠。

路径规则：

1. 相对路径基于进程当前工作目录解析；
2. 对最近存在祖先 canonicalize，再正规化并追加尚不存在部分；
3. 拒绝相等、data 为 snap 祖先、snap 为 data 祖先；
4. 已存在符号链接必须按解析后的目标判断；
5. 校验阶段不创建目录。

bootstrap 阶段：

```text
Validated（无副作用）
  → SocketReserved（无持久副作用）
  → StorageOpened（bootstrap-consumed）
  → RaftInitialized
  → Listening
```

- StorageOpened 前失败：原配置可重试，不得创建 data/snap 内容；
- StorageOpened 后 Raft/listen 失败：保留现场，错误诊断必须包含“fresh directory consumed”及路径；不自动删除；
- 已成功初始化的服务仍不支持旧目录重启。

## 项目结构与任务切片

| Task | 主要文件 | 结果 |
|---|---|---|
| mvcc-view-boundary | `mvcc.rs`、`mvcc/state_machine.rs`、可选 `mvcc/view.rs`、`raft/state_machine.rs` | opaque MvccView 与同源发布 |
| shared-storage-boundary | `raft/rocksdb.rs`、`raft/log_store.rs`、`raft.rs`、`node.rs` | SharedStorage、DbError、LogStoreError |
| peer-error-semantics | `peer.rs`、`router.rs`、`node.rs`、`service.rs` | 结果确定性、不变量错误、请求错误分面 |
| server-lifecycle-errors | `server.rs`、`node.rs`、`bin/server.rs`、`server/Cargo.toml`、`Cargo.lock` | 生命周期 ServerError + anyhow context |
| storage-path-bootstrap | `node.rs`、`server.rs`、`server/tests/server.rs` | ConfigError、路径重叠、bootstrap 诊断 |
| adr027-integration | 当前 Stage 文档与统一验证 | 文档状态、全量证据、清理 |

任务按表顺序串行；重叠文件仅允许后续 Task 消费前一 Task 已验收接口，不并行编辑。

## 测试策略

### 永久回归

- MvccView：latest/historical range、旧视图隔离、批内顺序与 revision；测试不得访问 State 字段。
- SharedStorage：同一句柄构造两个 Region store；最大 index purge 不影响相邻 Region；DbError 不泄漏 rust_rocksdb 类型到 node。
- Peer：Txn 回执关闭 → OutcomeUnknown；Range 回执关闭 → Unavailable；错误 outcome 和落后视图 → InvariantViolation。
- Config：相同路径、双向嵌套、`..` 等价路径；Unix 下已有符号链接重叠；校验失败无目录副作用。
- Server：端口冲突仍可原配置重试；StorageOpened 后错误文案明确 bootstrap-consumed。若无稳定故障注入点，使用局部 helper 行为测试，不伪造 OpenRaft 成功/失败。
- 现有真实 Txn/Range、CAS、FutureRevision、身份和 fresh-start 回归必须保持。

### 不新增的测试

- getter/setter；
- 只断言错误 enum 构造；
- 源码文本或 import 路径；
- unimplemented snapshot/network 方法；
- mock 回显字段。

## 命令与验收

实现期间不并行运行验证。全部 Task 落盘后由主模型统一执行：

```sh
cargo fmt --all -- --check
cargo check --workspace --all-targets
cargo test -p server
cargo clippy -p server --all-targets -- -D warnings
```

真实二进制 smoke：独立临时 cwd/config，端口 0，空 data/snap；TCP 可连接；Txn/Range 仍走真实 Raft；SIGINT 退出 0；RocksDB 产物存在、snapshot 目录为空。错误 smoke 覆盖端口占用无副作用和路径重叠拒绝。

## 边界

### 始终做到

- 保持单 voter 写入、读屏障、revision 与批次末统一发布语义；
- 保持一节点一个共享 DB；
- 保留错误 source chain；
- 每个 Task 对照 READY Contract 执行并返回证据；
- 主模型亲自实现、审阅和统一验证。

### 先询问

- 改变 ServerError/PeerError 冻结类别或 gRPC 映射；
- 新增依赖（anyhow.workspace 除外）；
- 改变磁盘 key/value 编码；
- 改变 fresh-start 为恢复旧目录；
- 修改 proto、Watch/Lease/Compact、snapshot/network 实现范围。

### 永远不做

- RocksDb 直接返回 OpenRaft StorageError；
- 领域模块返回 anyhow::Error；
- raft 访问 State/Backend；
- MVCC 新增第二个 ArcSwap；
- 每 Region 打开独立 DB；
- 自动删除失败 bootstrap 的用户目录；
- 用 Unavailable 表示内部不变量失败。

## 成功标准

1. Node/Service 编译依赖中不出现 rust_rocksdb；raft 编译依赖中不出现 MVCC State/Backend/LATEST_REVISION。
2. NodeStorage 持 SharedStorage，两个 Region store 可共享同一 DB 且 key-space 隔离。
3. 请求面只返回 PeerError，生命周期面只返回 ServerError；不存在不可达错误分支。
4. Txn 回执丢失可观察为 DeadlineExceeded；内部不变量可观察为 Internal。
5. data/snap 所有重叠形态在副作用前拒绝；bootstrap-consumed 错误不清目录。
6. 现有和新增行为回归、check、Clippy、fmt、真实 smoke 全部通过。
7. ADR/Spec/Plan/Todo/Contract/Stage/Verify 状态一致，无临时脚本或目录残留。

## 待解决问题

无。上述接口与失败语义均由 ADR-027 冻结；实现发现真实代码无法满足时触发对应 Contract 的 Stop Condition，不得自行改设计。
