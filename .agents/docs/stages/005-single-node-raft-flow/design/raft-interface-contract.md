# 接口契约：Raft 调用边界与类型（冻结符号）

**日期**：2026-09-16
**状态**：已冻结（2026-09-16 用户指令执行即批准；实现完成，见 [VERIFY](../verify/VERIFY.md)）
**所属 Stage**：[005-single-node-raft-flow](../STAGE.md)
**架构决策**：[ADR-030](../docs/adr/ADR-030-async-flow-shape-and-router-registry.md)（含用户六项裁定与对抗性审查四项阻塞修正）
**行为规范**：[single-node-raft](../spec/single-node-raft.md)（本文冻结类型与签名，行为语义以规格为准）

## 冻结符号

```rust
// command.rs
pub(crate) enum RaftCommand { Txn(TxnCommand) }        // D 类型：仅写命令，Range 不可表示
pub(crate) enum RaftOutcome { Txn(TxnOutcome), None }   // R 类型；Range 变体删除
// TxnOutcome / RangeOutcome 各增 raft_term: u64；由 raft 层组装并补填，mvcc 不感知该字段
// CommandMeta 保留三字段：根请求头纯转换；region 缺失/0 随 Router 精确匹配 miss → Unavailable，cluster/member 随根头透传
// PeerCommand / PeerOutcome / Served / ResponseContext 删除

// raft.rs
openraft::declare_raft_types!(TypeConfig: D = RaftCommand, R = RaftOutcome, /* 其余不变 */)

// peer.rs
#[derive(Clone)]   // Raft 内部 Arc 共享同一内核；ViewReader/ctx/permits 经 Arc 共享
pub(crate) struct Peer {
    region_id: u64,           // 绑定于 Peer，由装配期计数器分配（非配置）
    ctx: Arc<GlobalCtx>,
    raft: Raft,
    view_reader: ViewReader,
    permits: Arc<Semaphore>,  // per-Region admission 计数器，clone 共享
}
impl Peer {
    pub(crate) fn new(region_id: u64, ctx: Arc<GlobalCtx>, raft: Raft,
                      view_reader: ViewReader, permits: Arc<Semaphore>) -> Self;
    pub(crate) async fn txn(&self, route: CommandMeta, deadline: Instant, command: TxnCommand)
        -> Result<TxnOutcome, PeerError>;
    pub(crate) async fn range(&self, route: CommandMeta, deadline: Instant, command: RangeCommand)
        -> Result<RangeOutcome, PeerError>;
}
// txn 内部（错误三分支，对齐现状 peer.rs:123-128 的分层）：
//   permit 等待超时 / client_write_ff 失败或超时          → Unavailable（未入队）
//   admission 成功后不得再插入任何 await：立即把 permit+receiver 移入 tokio::spawn 的
//   有界完成任务（取消窗口内 receiver 存在而 permit 可被释放即漏洞）；
//     请求任务等待转交结果：超时 / 结果丢失               → OutcomeUnknown
//                           Ok(Err(ClientWriteError))    → Unavailable（原生确定拒绝）
//                           Ok(Ok(response))             → TxnOutcome（RaftOutcome::Txn 解包，None 即不变量破坏 fail-fast）
//   完成任务持有 permit 直至 receiver 终结（无请求方 deadline），openraft 异常不 resolve 则
//   permit 不释放（fail-stop）
// range 内部：完成任务在首次 poll 屏障之前 spawn，内联 ensure_linearizable（不受请求 deadline）
//   并持 permit 至屏障终结，随后把 permit+屏障结果转交请求任务做同步扫描（load/校验/range）；
//   扫描期取消随请求释放 permit；转交时请求方已消失则完成任务 drop 即释放；
//   屏障失败/等待超时 → Unavailable；视图校验同现状
// PeerError 变体集合不变；Proposal / run / execute / COMMAND_TIMEOUT / PeerParams 删除

// router.rs
pub(crate) struct RouterConfig { command_timeout: Duration }   // permit 容量随 Peer 构造归节点装配层
struct PeerState { peer: Peer, closed: bool }   // closed：逻辑关闭，dispatch 拒绝新派发
pub(crate) struct Router { peers: RwLock<HashMap<u64, PeerState>>, command_timeout: Duration }
impl Router {
    pub(crate) fn new(config: RouterConfig) -> Self;             // 空注册表
    pub(crate) fn register(&self, region_id: u64, peer: Peer);   // Peer 在节点装配层构造后登记
    pub(crate) async fn txn(&self, meta: CommandMeta, command: TxnCommand)
        -> Result<TxnOutcome, PeerError>;
    pub(crate) async fn range(&self, meta: CommandMeta, command: RangeCommand)
        -> Result<RangeOutcome, PeerError>;
}
// resolve：读锁内 get(region_id) + closed 过滤 → clone 句柄锁外调用，未命中 Unavailable。
// Region 由原生客户端经请求头显式指定（非零必填），Router 不做任何通配解析。
// PeerMessage / PROPOSAL_MAILBOX_CAPACITY / submit 删除；本阶段无关闭调用方

// node.rs
pub(crate) struct GlobalCtx { cluster_id: u64, member_id: u64 }   // router_sender 删除
pub(crate) struct StoreIdentity { cluster_id: u64, member_id: u64, region_id: u64 }
impl NodeStorage {
    pub(crate) async fn new(node_config: NodeConfig, storage_config: StorageConfig) -> Result<Self>;
    pub(crate) fn identity(&self) -> StoreIdentity;   // region_id 为分配记录（本节点唯一业务 Region）
    fn alloc_region_id(&self) -> u64;                 // 后续分配；fetch_add 取号
    pub(crate) async fn txn(&self, meta: CommandMeta, command: TxnCommand) -> Result<TxnOutcome, PeerError>;
    pub(crate) async fn range(&self, meta: CommandMeta, command: RangeCommand) -> Result<RangeOutcome, PeerError>;
}
// next_region_id: NodeStorage 私有 AtomicU64；装配期初值 1，取出首号后以值 2 移入
// 装配顺序（计数器先行）：
//   bind 后 → 目录创建 → SharedStorage::open → 局部计数器取首号 region_id（=1）
//   → storage.log_store(region_id) → build_raft → GlobalCtx
//   → Peer::new(region_id, ctx, raft, view_reader, Arc::new(Semaphore::new(admission_permits)))
//   → Router::new(RouterConfig) → router.register(region_id, peer) → 计数器移入 NodeStorage

// raft/state_machine.rs
// apply Normal 臂：RaftCommand::Txn(txn) →
//   let applied = mvcc.apply_txn(txn);   // MvccApplied { revision, result }，无 term
//   RaftOutcome::Txn(TxnOutcome { revision, raft_term: entry.log_id.leader_id.term, result })
// AppliedView::range：由 MvccRead { revision, result } 组装 RangeOutcome 并以 last_applied 的 term 补填
// Range panic 臂随类型删除；Blank/Membership/publish/applied_state 不变

// config.rs（NodeConfig 增两字段、移除 region_id；deny_unknown_fields 保持）
pub(crate) struct NodeConfig {
    pub(crate) cluster_id: u64, pub(crate) member_id: u64,
    #[serde(default = "…3000")]  pub(crate) command_timeout_ms: u64,
    #[serde(default = "…128")]   pub(crate) admission_permits: usize,
}
// Config::new 签名去掉 region_id 参数（六参 → 五参）；新字段以默认值填充
// service.rs
pub(crate) fn command_meta(header: Option<RequestHeader>) -> CommandMeta;
// 根请求头纯转换零校验：take 后三字段透传；region 缺失/0 随 Router 精确匹配
// 自然 miss（Unavailable）；未读字段（cluster/member、嵌套操作头）不执法
pub(crate) fn response_header(identity: &StoreIdentity, revision: i64, raft_term: u64)
    -> ResponseHeader;
// KvStore 构造时缓存 identity（静态），per-request 只从 outcome 取 revision 与 raft_term
// service/kv.rs 的 Txn 顶层与嵌套 Put/Delete/Range 响应头组装点一并迁移
```

## 调用关系

```text
gRPC task
  └─ Service::txn/range（转换与错误映射不变；identity 构造时缓存）
       └─ NodeStorage::txn/range ── NodeStorage::identity() ──→ StoreIdentity（静态）
            └─ Router::txn/range
                 ├─ resolve（读锁内：精确查找 region_id + closed 过滤）→ clone Peer，锁外调用
                 └─ Peer::txn/range(deadline, ..)          ← 可并发进入
                      ├─ permits.acquire_owned（timeout_at(deadline)）
                      ├─ txn:  client_write_ff → [permit+receiver 转交完成任务] → 等待转交结果（三分支）
                      └─ range: [完成任务: ensure_linearizable 持 permit 至屏障终结] → 转交 permit+屏障结果 → 请求任务扫描（load/校验/range）
openraft 内部（不在本契约内）：admission 定序、append/fsync、SM worker apply、批次末 publish
```

## apply 行为表

| EntryPayload | MVCC | applied/membership | 结果 |
|---|---|---|---|
| Blank | 不动 | applied 前进 | `RaftOutcome::None` |
| Membership(m) | 不动 | membership 更新；applied 前进 | `RaftOutcome::None` |
| Normal(RaftCommand::Txn) | apply_txn；term 补填进 outcome | applied 前进 | `RaftOutcome::Txn(outcome)` |

Normal 臂类型穷尽，无非法变体分支。批次末无条件 publish、发布先于 apply 返回（ADR-023 不变）。

## 资源生命周期

| 资源 | 获取 | 释放 | 异常路径 |
|---|---|---|---|
| admission permit（Txn） | `Peer::txn` 开始时 `acquire_owned`；ff 成功后立即随 receiver 移入完成任务（中间无 await） | **回执终结时由完成任务释放**（客户端取消不提前释放） | 完成任务数 ≤ 容量；openraft 不 resolve 则不释放（fail-stop，`Unavailable`） |
| admission permit（Range） | `Peer::range` 开始时 `acquire_owned`，随屏障 future 在其首次 poll 前移入完成任务 | 屏障终结后转交请求任务（扫描期随请求释放；请求方已消失则 drop 即释放） | 取消不提前释放——持有至屏障终结；屏障等待超时 → `Unavailable` |
| deadline | Router 派发时构造一次，传值给 Peer；仅约束等待段 | — | permit/admission/回执等待三段共享；同步扫描不可被 deadline 抢占 |
| ClientWrite receiver | admission 成功返回，所有权转交完成任务 | receiver 终结 | 超时/丢失 → `OutcomeUnknown`；原生确定拒绝 → `Unavailable`；drop 不撤销 entry |
| Peer 句柄 | Router 注册（值，含于 PeerState）；派发时 clone | Router 移除/进程退出 | 无内部可变状态；clone 共享同一 raft 内核与 permit 计数器 |
| Region 计数器 | 装配期局部取首号后移入 NodeStorage（私有 `AtomicU64`） | — | 后续分配用 `&self` 方法；分裂取号策略后续 Stage 裁定 |

## 落实 ADR-030 映射

| ADR-030 决定 | 契约落点 |
|---|---|
| §1 提案流水线 + 三分支错误 | Peer::txn 转交机制与错误分支注释 |
| §2 Peer 句柄化 + 统一完成任务 permit | Peer 字段/Clone/串参；Txn/Range 的 raft 侧工作由完成任务持 permit 至终结 |
| §3 Router 注册表化 | Router + PeerState{peer, closed}、resolve 纯精确匹配、GlobalCtx 收敛 |
| §4 读两段分离 | Peer::range 单方法内两段，&self 并发 |
| §5 D/R 收敛与更名 | RaftCommand / RaftOutcome / apply 表 |
| §6 超时进 Config | NodeConfig 两字段 + RouterConfig 转换 |
| §7 结果形状 | outcome.raft_term 补填（apply / AppliedView）；StoreIdentity + response_header 三参签名 + service/kv.rs 组装点 |
| §8 Region 身份由 Node 分配（计数器先行） | 装配顺序注释；NodeConfig 移除 region_id；Config::new 五参 |

## 文件清单

```text
server/src/command.rs            RaftCommand/RaftOutcome 收敛；删 Served/ResponseContext/PeerCommand
server/src/command/result.rs     TxnOutcome/RangeOutcome 增 raft_term
server/src/raft.rs               TypeConfig D=RaftCommand, R=RaftOutcome
server/src/raft/state_machine.rs apply Normal 臂重写 + term 补填；AppliedView::range 补填
server/src/mvcc/state_machine.rs apply_txn 返回 MvccApplied（revision+result，无 term）
server/src/mvcc/view.rs          range 返回 MvccRead（revision+result，无 term）
server/src/peer.rs               可 Clone 句柄 + 统一完成任务 permit + 三分支错误；txn/range 返回裸 outcome
server/src/router.rs             注册表 + register 登记 + 纯精确匹配 resolve；不构造 Peer
server/src/node.rs               GlobalCtx 收敛；StoreIdentity；计数器先行；Peer 构造与 permit 创建
server/src/service.rs            command_meta 纯转换 + response_header；KvStore 缓存 identity
server/src/service/kv.rs         Txn 顶层与嵌套响应头组装点迁移
server/src/config.rs             NodeConfig 增两字段、删 region_id；Config::new 五参
server/config/config.toml        增补两字段（缺省可省略）；[node] 移除 region_id
server/tests/server.rs           Config::new 调用点一行适配；既有 3 用例语义断言零变化；新增两个并发回归
```
