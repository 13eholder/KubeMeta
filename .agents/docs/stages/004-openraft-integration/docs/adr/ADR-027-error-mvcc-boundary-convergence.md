# ADR-027：收敛存储错误、ServerError 与 MVCC 视图边界

## 状态

已实现（2026-09-16，六个实施 Task 与统一验收完成；[验收记录](../../verify/error-boundary-convergence.md)）。本文取代 ADR-021 中“RocksDb 直接返回底层错误”的跨模块解释、ADR-026 中手写 `String + Box<dyn Error>` 的 ServerError 载荷，以及 ADR-023/026 中 raft 层直接持有 MVCC `State` 的实现选择。OpenRaft 的 trait 错误类型、批次末统一发布和四元组同源不变量保持不变。

## 日期

2026-09-16

## 上下文

当前实现有三条主要边界错误，以及审查发现的六个相关缺口：

1. `raft/rocksdb.rs` 直接返回 `rust_rocksdb::Error`，`node.rs` 直接导入并打开 RocksDb；存储引擎类型和错误穿过 raft 存储边界，外层被迫理解具体引擎。
2. ServerError 虽已按处置语义收敛，但 `Io/Network/Internal` 重复保存 `context: String + Box<dyn Error>`，并维护同构构造函数，手工重复 anyhow 的上下文和类型擦除能力。
3. `mvcc.rs` 向 raft 导出内部 `State` 与 `LATEST_REVISION`；`raft::AppliedView` 直接持有 State 并解释 MVCC 历史读语义。Raft 因而依赖具体 Backend 和内部表示。
4. Proposal 已进入 Peer 邮箱后，Router 将 oneshot 回执关闭统一映射为 `Unavailable`；Txn 可能已经进入 OpenRaft admission，此时应是 `OutcomeUnknown`。
5. 错误 outcome 变体、读屏障后视图仍落后等内部不变量失败被映射为可重试的 `Unavailable`，掩盖服务端缺陷并可能诱发重试风暴。
6. ServerError 同时承载启动/生命周期错误和请求执行错误，导致 `server_status` 匹配请求路径不可达的 Io/Network 等分支。
7. NodeStorage 没有保留共享数据库资源；数据库句柄移入首个 Raft 实例后，无法为第二个 Region 复用同一节点 DB。
8. `data_dir` 与 `snap_dir` 只分别检查为空，未拒绝相同、祖先/子目录或符号链接重叠。
9. 端口预留已前置，但 RocksDB 打开后发生 Raft 初始化或最终 listen 失败仍会消耗 fresh 目录；二进制配置加载又先格式化成 String，丢失原始错误链。

目标不是增加通用抽象，而是恢复稳定的领域和故障边界：

```text
rust-rocksdb → DbError/LogStoreError → OpenRaft StorageError
领域错误 → Node/Server anyhow context → 生命周期 ServerError
Peer/Router → PeerError → 请求 gRPC Status
State/Backend → MvccStateMachine → opaque MvccView → raft AppliedView
```

## 决定

### 1. RocksDb 只暴露存储局部错误

`rocksdb.rs` 定义 `DbError`，至少表达：

- `Engine(rust_rocksdb::Error)`：底层引擎错误；
- `MissingColumnFamily(&'static str)`：固定 CF 缺失；
- 其他只有 RocksDb 层能判断的配置或句柄错误。

`RocksDb::open/write/get_pinned_cf/iterator` 不再向调用方暴露 `rust_rocksdb::Error`。`cf()` 不再 panic，固定 CF 缺失返回 DbError。

`log_store.rs` 拥有 Region key、bincode 和 OpenRaft 操作语义：

- key-space/codec 错误使用 log-store 局部错误表示；
- 在 OpenRaft trait 方法边界，根据 read_vote/write_vote/read_logs/write_logs 操作把局部错误转换为 `openraft::StorageError`；
- RocksDb 不依赖 OpenRaft，也不生成 Vote/Log 上下文。

Node 层不再直接导入具体 RocksDb。raft 存储模块提供节点级不透明存储句柄或 factory：节点持有一个共享引擎句柄，创建各 Region 的 RaftLogStore 时复用它，保持 ADR-014/021 的“一节点一个 RocksDB、多 Region 前缀隔离”。不得以 `RaftLogStore::open` 每 Region 重复打开 DB。

### 2. thiserror 定义领域错误，anyhow 只用于生命周期装配

请求面与生命周期面分离：

- `NodeStorage::txn/range` 直接返回 `PeerError`，Service 穷举映射请求语义；
- `Server::bind/serve` 返回 ServerError，只承载 InvalidArgument、Io、Network、Internal；
- 不再为了“统一签名”让请求路径携带永远不可达的启动错误变体。

`thiserror` 定义 ConfigError、DbError、LogStoreError、PeerError 等领域错误；`anyhow` 只在
bin/Node/Server 装配边界负责：

- 添加操作、路径、节点等动态 context；
- 类型擦除第三方错误；
- 保留 cause chain、downcast 与 backtrace。

MVCC、RocksDb、RaftLogStore、Peer 等领域模块不得把 `anyhow::Error` 作为接口返回值。
ServerError 不再手写重复的 `context: String + Box<dyn Error>` 字段和泛型 boxing 构造逻辑。
InvalidArgument 的底层配置失败由类型化 ConfigError 表达；不得退化成靠字符串解析的类别。

生命周期错误映射：

| ServerError | 处置 |
|---|---|
| InvalidArgument | 启动配置失败；库调用者修正参数 |
| Io | 本机 socket/目录 IO |
| Network | gRPC transport 失败 |
| Internal | 存储装配、Raft 初始化或内部不变量失败 |

请求错误映射：

| PeerError | gRPC |
|---|---|
| Unavailable | Unavailable |
| OutcomeUnknown | DeadlineExceeded |
| FutureRevision | OutOfRange |
| RegionMismatch / InvariantViolation | Internal |

### 3. MVCC 提供 opaque MvccView

`State`、Backend 和 `LATEST_REVISION` 保持 mvcc 私有，不再从 `mvcc.rs` 导出给 raft。

MvccStateMachine 仍是唯一可变 writer 和 MVCC 模块统一入口，并提供：

```rust
impl MvccStateMachine {
    fn apply_txn(&mut self, txn: TxnCommand) -> TxnOutcome;
    fn view(&self) -> MvccView;
}
```

`MvccView` 是 mvcc 模块拥有的不可变、可 Clone、opaque 视图：

```rust
impl MvccView {
    fn revision(&self) -> i64;
    fn range(&self, command: &RangeCommand) -> RangeOutcome;
}
```

MvccView 内部可以继续利用 imbl State 的 O(1) 结构共享，但 raft 不得观察或依赖该事实。LATEST revision 的解析、历史范围读和 Backend 调用全部留在 MvccView 内。

raft::AppliedView 改为：

```text
AppliedView {
    mvcc: MvccView,
    last_applied: Option<LogId>,
    membership: StoredMembership,
}
```

ArcSwap 的唯一发布点仍在 raft StateMachine：每个 apply 批次末把 MvccView、last_applied、membership 一次发布，先于 apply 返回。不得为了恢复封装而在 MVCC 内重新增加独立 ArcSwap，否则会重新产生业务视图与 Raft 元数据跨版本拼接。

未来 SnapshotBuilder 固定 AppliedView 后，只通过 MvccView 的快照编码接口读取业务状态，不得重新访问 State 或 Backend。

### 4. 请求结果确定性与内部不变量分离

Router 以 Proposal 是否成功进入命令邮箱作为第一边界：

- `cmd_sender.send` 失败：请求未进入 Peer，返回 `Unavailable`；
- send 成功后 Txn 的 oneshot 回执关闭：保守返回 `OutcomeUnknown`，因为无法证明是否已完成 OpenRaft admission；
- send 成功后 Range 的回执关闭：返回 `Unavailable`，Range 不产生状态变更。

Peer/Router 中不可能出现的 command/outcome 组合，以及 `ensure_linearizable` 成功后已发布视图仍落后于 read_log_id，属于内部不变量破坏。新增
`PeerError::InvariantViolation(&'static str)`，映射 gRPC `Internal`；不得继续用可重试的
`Unavailable` 掩盖此类缺陷。

### 5. 配置路径与 bootstrap 失败语义

ConfigError 类型化表达零身份、Region 上界、目录非 fresh、data/snapshot 路径重叠等配置错误。
`data_dir` 与 `snap_dir` 必须互不相同且互不为祖先/子目录；相对路径以进程工作目录解析，
通过 canonicalize 最近存在祖先后追加尚不存在部分，避免 `..` 和已有符号链接绕过检查。

fresh-start 的失败边界固定为：

- 在创建目录或打开 RocksDB 前失败，不得产生持久副作用，可原配置重试；
- RocksDB 首次成功打开后进入 bootstrap-consumed 状态；后续 Raft 初始化或 listen 失败保留现场，
  不自动删除目录，操作者检查后人工清理或更换目录；
- 文档不得把“端口冲突可重试”扩大成“所有启动失败均可原地重试”。

二进制配置加载使用 anyhow Context 保留 `io::Error`/`toml::de::Error` 原始链，不再先格式化成
String。即使 main 继续按既有决定 panic 退出，也必须打印完整上下文链。

### 6. 实施顺序

1. 引入 MvccView，迁移读路径并删除 State/LATEST_REVISION 的跨模块导出；验证批次发布、旧视图隔离和历史读。
2. 引入 DbError/log-store 局部错误与节点级共享存储 factory；删除 node.rs 对 RocksDb 的依赖和 RocksDb 的 crate 级导出。
3. 修正 Router 回执关闭的结果确定性，并以 InvariantViolation 取代内部不变量路径上的 Unavailable。
4. 分离请求 PeerError 与生命周期 ServerError；在 server crate 引入 anyhow，简化生命周期错误 payload 与装配 context。
5. 引入 ConfigError、data/snapshot 路径重叠校验和明确的 bootstrap-consumed 诊断；配置加载改用 anyhow Context。
6. 同步 ADR-014/016/021/023/025/026、当前 Spec 与正确性验收记录；不追改已封版 Stage。

该顺序先稳定领域边界，再收敛错误平面和最外层聚合，避免 ServerError 绑定仍会变化的底层错误形状。

## 不变量

- RocksDb 不依赖 OpenRaft、ServerError 或 anyhow；
- Node/Service 不依赖 rust_rocksdb 类型；
- Raft 不依赖 MVCC State、Backend 或 LATEST_REVISION；
- MvccStateMachine 是唯一业务 writer；
- AppliedView 的 MVCC 数据、revision、last_applied、membership 同一发布点原子可见；
- 错误转换保留原始 cause，不用字符串重新解析类别；
- 请求面只暴露 PeerError，生命周期面只暴露 ServerError；两者不形成含不可达变体的宽泛 union；
- Txn 一旦进入 Peer 邮箱，无法证明未 admission 的回执丢失按 OutcomeUnknown 处理；
- 内部不变量失败映射 Internal，不映射可重试的 Unavailable；
- 新增同类生命周期操作只添加 anyhow context，不增加 ServerError 变体；
- 一节点一个共享数据库，不因封装改造变成每 Region 一个 DB；
- data_dir 与 snap_dir 不重叠；
- bootstrap 消耗目录后失败必须保留现场，不自动删除用户路径。

## 考虑的替代方案

- **RocksDb 直接返回 rust_rocksdb::Error**：不采用。虽符合薄封装，但使具体引擎错误跨越 raft 存储边界，并已迫使 Node 负责转换。
- **RocksDb 直接返回 OpenRaft StorageError**：不采用。底层不知道 read_vote/write_logs 等操作语义，会形成对共识协议的反向依赖。
- **所有层统一返回 anyhow::Error**：不采用。会丢失领域错误的穷举能力和 OpenRaft 所需的精确操作上下文。
- **AppliedView 继续持 State，只隐藏 import**：不采用。字段类型和读取语义仍泄漏内部实现，不能通过重导出位置修复。
- **把 ArcSwap 放回 MVCC**：不采用。业务状态与 last_applied/membership 将有两个发布点，破坏四元组同源。
- **AppliedView 持可变 MvccStateMachine clone**：不采用。writer 与只读快照语义混合；由 writer 生成 opaque MvccView 更清晰。
- **Node/Service 全部复用 ServerError**：不采用。请求路径会携带启动专属的 IO/Network 等不可达变体，破坏穷举语义。
- **所有 Peer 异常统一 Unavailable**：不采用。回执丢失可能结果未知，内部不变量失败也不是暂时不可用。
- **bootstrap 失败自动删除目录**：不采用。无法仅凭非空判断目录是否完全由本次进程创建，误删风险高于人工清理成本。
- **只比较原始 data/snap PathBuf**：不采用。相对路径、`..` 和已有符号链接可绕过重叠检查。

## 后果

- 新增少量局部错误类型和 MvccView，但删除跨层导出、重复 map_err、手写 boxing 与 raft 对 MVCC 内部结构的依赖。
- NodeStorage 持有不透明共享存储资源，能为后续多 Region 创建隔离的 RaftLogStore，而不暴露 RocksDB 细节。
- Snapshot 轮获得稳定的一致业务视图入口，并有互不重叠的 data/snapshot 目录，不必冻结 State/Backend 的磁盘表示。
- 请求错误与服务器生命周期错误分别穷举；具体 lifecycle source 通过 anyhow context/downcast 诊断。
- bootstrap 失败语义变得可预测：副作用前可重试，存储已打开后 fail-closed 保留现场。

## 来源与关联

- [ADR-014：NodeStorage 边界](./ADR-014-node-storage-boundary.md)
- [ADR-021：RocksDB 与日志存储](./ADR-021-wal-rocksdb-storage.md)
- [ADR-023：状态机批次发布](./ADR-023-state-machine-batch-publication.md)
- [ADR-026：StateMachine 装配](./ADR-026-state-machine-assembly.md)
- anyhow Error/context：https://docs.rs/anyhow/1.0.104/anyhow/
