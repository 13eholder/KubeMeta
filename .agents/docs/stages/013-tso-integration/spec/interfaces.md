# TSO 共享接口输入

**版本**：修订 2
**状态**：精确接口候选已由源码核对形成，随 Plan/Contract 提交批准；尚未改动代码。

## 权威与使用方式

本文件将 [ADR-053](../docs/adr/ADR-053-tso-watermark-read-write.md) 与 [Spec](./tso-integration.md) 投影为具体 Rust 出口和装配输入，不改变已批准的外部语义。本文新增的符号均标为拟新增；签名是目标契约，不是实现占位代码。实现者可自由组织私有状态/helper，但不得让消费者各自猜测不同签名。

批准本文件后，各 Contract 消费 S1～S4；改动任何共享接口需先修订本文并重新核对受影响契约。所有 Rust 出口均限现有模块根和 `pub(crate)` 范围，除明确保持的既有公开 API 外不新增 crate 对外能力。

## S1：Scheduler 发号与持久化

### S1.1 记录

所属：`scheduler/src/meta_store.rs`，TASK-002。

拟新增 `TsoRecord`，字段 `pub(crate) reserved_end: i64`；具备 Clone/Copy/Debug/Eq/PartialEq 及 serde 编解码能力。`LoadedMetadata` 新增 `pub(crate) tso: TsoRecord`，其余字段保持。

固定业务布局：`meta` CF，单字节 key `0x05`，复用现有版本字节 `1` 加 bincode standard payload 编码。旧 key 0x01～0x04 不变；首次 H=1 与 cluster/ID allocator 同一同步 WriteBatch 初始化。读取要求版本/完整消费/正上界合法，非空目录缺记录拒绝启动，不做格式迁移。

目标方法（拟新增）：

```rust
pub(crate) async fn commit_tso(&self, record: TsoRecord) -> Result<(), MetaStoreError>;
```

现有 `MetaStore::open(data_dir: PathBuf, configured_cluster_id: ClusterId) -> Result<(Arc<Self>, LoadedMetadata), StartupError>` 签名保持，返回容器内容扩展。DB 同步操作仍经 spawn_blocking 与共享机制完成。

### S1.2 协调和 fatal

所属：`scheduler/src/metadata.rs`、`scheduler/src/error.rs`，TASK-002。

`Metadata::open` 目标返回三元组：

```rust
pub(crate) async fn open(
    config: &Config,
    fatal: Arc<FatalState>,
) -> Result<(Arc<Self>, AllocatorRecord, TsoRecord), StartupError>;

pub(crate) async fn persist_tso(&self, record: TsoRecord) -> Result<(), Arc<FatalError>>;
pub(crate) fn report_tso_task_failure(&self, source: tokio::task::JoinError) -> Arc<FatalError>;
```

后两项拟新增。`HardStateOperation` 拟新增 `Tso`；复用现有 `FatalState::poison` 与 `MetaStoreError::Join` 保留来源，不新增字符串错误层或普通 TSO 耗尽变体。

persist_tso 走现有硬状态 commit 协调/ensure_serving/poison 机制。TSO 工作任务、流任务的 JoinError 必须由不依赖 RPC waiter 存活的监督者送到 report_tso_task_failure；不能只在一个可能被取消的 await 后检查 JoinError。通知 fatal 后停止服务，不能把内部 panic 转成可继续执行的业务拒绝。

### S1.3 发号业务出口

所属：拟新增 `scheduler/src/tso.rs`，TASK-002；`lib.rs` 声明私有 `mod tso`。

拟新增 TsoAllocator（私有字段）、TsoAllocation：

```rust
pub(crate) struct TsoAllocation {
    pub(crate) first_revision: i64,
    pub(crate) count: std::num::NonZeroU32,
    pub(crate) current_revision: i64,
}

pub(crate) fn new(metadata: Arc<Metadata>, persisted: TsoRecord) -> Result<Arc<TsoAllocator>, CorruptState>;
pub(crate) async fn allocate(self: &Arc<TsoAllocator>, count: std::num::NonZeroU32, min_revision: i64) -> Result<TsoAllocation, OperationError>;
pub(crate) async fn peek(self: &Arc<TsoAllocator>, min_revision: i64) -> Result<i64, OperationError>;
```

三个方法属于 TsoAllocator。handler 已保证 min_revision 非负；内部不重复 wire 模式验证。new 设置 C=H，并拒绝非法持久化上界；新建目录的 H=1 已由 S1.1 建立。

内部窗口采用私有正步长常量 `TSO_WINDOW: i64 = 1_000`；这是执行实现选择，不新增 Config 字段/命令行参数，不与 id_window 耦合。窗口余量可用更宽运算截到 i64::MAX；真实分配超界仍计算时 fail-fast。公开范围接受非零 uint32 count，不继承 ID allocator 的 10000 限额。

### S1.4 服务装配

所属：`scheduler/src/service.rs`、`server.rs`，TASK-003。

```rust
pub(crate) fn Scheduler::new(metadata: Arc<Metadata>, allocator: Arc<Allocator>, tso: Arc<TsoAllocator>) -> Self;
```

这里 `Scheduler::new` 表示类型的方法。既有 Tso RPC trait 签名/stream item 保持。Server start 解构 S1.2，构造 TSO 后注入。公开 start/serve/local_addr/Config 接口保持。

## S2：Server 窄 TSO 客户端

所属：`server/src/scheduler.rs` 和拟新增私有子模块 `server/src/scheduler/tso.rs`，TASK-005。模块根 re-export TsoClient/TsoRange；消费者不得 import 私有子模块。

拟新增 Clone 的 TsoClient（私有共享连接状态）与 TsoRange：

```rust
pub(crate) struct TsoRange {
    pub(crate) first_revision: i64,
    pub(crate) count: std::num::NonZeroU32,
    pub(crate) current_revision: i64,
}

pub(crate) fn Client::tso_client(&self) -> TsoClient;
pub(crate) async fn TsoClient::allocate(&self, count: std::num::NonZeroU32, min_revision: i64, deadline: tokio::time::Instant) -> Result<TsoRange, Error>;
pub(crate) async fn TsoClient::peek(&self, min_revision: i64, deadline: tokio::time::Instant) -> Result<i64, Error>;
```

Client 必须已完成 get_members 并绑定非零 cluster_id，派生句柄复用其 Channel/身份/policy，不做第二次发现。运行期只使用调用方原 deadline，可用当前时刻加既有单次 RPC 限额取较早值；绝不能受 Client 创建时的启动 `budget` 限制，也不能重置调用总预算。

本次固定无常驻网络 actor：同一共享流至多一个未完成 exchange，有界序列化；取消一个已发出的 exchange 时废弃整条未完成流，不将迟到响应留给下个请求。返回后的健康流可复用。连接由所有权收束，不新增 Server supervisor API 或显式 public close。Peer 合批与业务排序属于 TASK-006，不在 TsoClient 里引入 Peer/Command 依赖。

返回验证：header/cluster 正确，业务错误与成功分开；peek 响应 first/count 均 0、current≥min_revision 且≥1；分配响应 count 匹配、first>max(min_revision,1)、current=first+count−1，运算受检且值为正。首号至少为 2 是 C≥1 的直接推论，不允许 first=1 的畸形响应通过。不把畸形响应变成合法默认号码；沿用 `Error::{Endpoint,Transport,DeadlineExceeded,Business,Protocol}`，不新增通用 anyhow 错误出口。仅可重试的网络失败在原预算内废号重取；业务/协议拒绝不无限重连。

## S3：领域命令、F 与 MVCC

所属：TASK-004；消费者 TASK-006。

### S3.1 日志形状

`server/src/command.rs` 的目标枚举：

```rust
pub(crate) enum RaftCommand {
    Txn { revision: i64, command: TxnCommand },
    Advance { revision: i64 },
}

pub(crate) enum RaftOutcome {
    Txn(TxnOutcome),
    RevisionReject { watermark: i64 },
    Advance { watermark: i64 },
    None,
}
```

保留原有 serde 能力；删除旧 tuple Txn，不提供兼容变体。TxnOutcome/RangeOutcome 和客户端 TxnCommand/RangeCommand 不变。RevisionReject 是内部无效果回执，不能转成 CAS false；Advance 结果不能冒充业务成功。

### S3.2 MVCC 出口

`server/src/mvcc/state_machine.rs`：

```rust
pub(crate) fn MvccStateMachine::apply_txn(&mut self, txn: TxnCommand, revision: i64) -> TxnResult;
```

移除本地发号 revision 与 MvccApplied；`new()`、`view()` 的签名保持，view 只固定数据。有效 r 已由 Raft 围栏检查，MVCC 不引入 F 或网络状态。

`server/src/mvcc/view.rs`：

```rust
pub(super) fn MvccView::new(state: State<B>) -> Self;
pub(crate) fn MvccView::range(&self, command: &RangeCommand, read_revision: i64) -> RangeResult;
```

移除 MvccView.revision 与 revision()、MvccRead。read_revision 明确指定，生产的 latest=0 已由 Peer 解析成 C；负值保留原生空读语义。Backend::range 与 State 维持既有接口，不重建 RangeCommand、不为改写 revision 复制 key/range。

### S3.3 发布视图出口

`server/src/raft/state_machine.rs` 的 StateMachine 与 AppliedView 均增加私有 `watermark: i64`，初始 0；状态机唯一 writer，视图不可变。

```rust
pub(crate) fn AppliedView::watermark(&self) -> i64;
pub(crate) fn AppliedView::range(&self, command: &RangeCommand, read_revision: i64, response_revision: i64) -> RangeOutcome;
```

删除 AppliedView::revision；last_applied/membership/ViewReader::load 保持。range 使用显式 read_revision 扫描，以 response_revision 组装头，term 从该视图 LogId 获取。Peer 只经 RaftGroup.reader/load 消费不透明视图，不要求公开其类型内部。

Advance 回执的 watermark 只表达业务水位；OpenRaft 原生 client_write 回执中的 log_id 用于检查该日志已完整发布，不以 F 或单独 index 替代完整 LogId。直接路径只需同一已加载视图 F≥目标；成功 Advance 后再次加载并核验。

## S4：Peer 与节点装配

Peer::txn/range/start 的既有签名保持。拟修改构造：

```rust
pub(crate) fn Peer::new(peer_id: u64, region_id: u64, ctx: Arc<GlobalCtx>, raft_group: RaftGroup, tso: TsoClient) -> Self;
pub(crate) fn NodeStorage::new(ctx: Arc<GlobalCtx>, storage: SharedStorage, tso: TsoClient) -> Self;
pub(crate) async fn bootstrap_node(config: Config, store_meta: StoreMeta, tso: TsoClient) -> Result<Arc<NodeStorage>, BootstrapError>;
```

Peer 的构造定义及读写由 TASK-006 修改；NodeStorage/生产 bootstrap 调用方由 TASK-007 修改。NodeStorage 私有持有并在 create_peer 时 clone 注入；不将句柄塞入 GlobalCtx，不改 Config 公共构造，不导出新 crate API。bootstrap::start 在发现成功后派生句柄，原 Client 继续交给 Server 心跳使用。

Peer 内部有序入口与读合批的具体结构不外泄，不强制常驻 actor。若采用后台完成任务，必须受请求/节点真实终态约束，不能因持 permit 重提再次 acquire 同一容量；执行者不得为此改变 Server 公共生命周期。PeerError 结构保持，内部 Unavailable 在 service 读/写路径分别编码 ReadUnavailable/NotAdmitted。

测试接口（拟新增，TASK-007 所有）：在既有 `server/src/node.rs::test_support` 下提供真实 `TsoFixture`，`async fn tso_fixture(cluster_id: u64) -> TsoFixture`、`TsoFixture::client(&self) -> TsoClient`、`async fn TsoFixture::close(self)`。fixture 启动真实 Scheduler，拥有临时目录、shutdown 与 join 生命周期；测试持有 fixture 到请求结束并显式 close，提前退出也不得留下永久服务。固定元数据单元测试可使用对应 cluster_id 的真实 TSO，不能 fake 发号或修改生产语义。

## 源码核验与消费者边界

主模型使用可用 rust-analyzer references 核对 RaftCommand/RaftOutcome、MVCC apply/range/revision、AppliedView range/revision、Peer::new、NodeStorage::new；原生 Tso schema 与模块职责经只读源码核对。Server 侧 scout 的 LSP 设备不可用，其文本调查由主模型关键构造引用查询补证，不声称所有调用点都由 scout 的 LSP 证实。

已知构造迁移涵盖 NodeStorage 的生产 bootstrap 和 node 单测、Peer 的 node 生产出口及 peer/node/raft/global_ctx/router 单测、bootstrap_node 的生产 start 和 service/kv 单测。精确写集在各 Contract 定义；出现新增调用点必须报告，由集成负责人分配 ownership，禁止跨任务自行编辑。
