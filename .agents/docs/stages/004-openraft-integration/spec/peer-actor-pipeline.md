# 规格：Peer actor 化与 Router 邮箱管道

## 状态与授权

2026-09-14，主代理依据 ADR-013、ADR-014（用户矫正后）、ADR-016 及用户指示（GlobalCtx 注入、分工规范、CommandMeta 命名）制定并冻结。本轮把 Router→Peer 从同步直调迁移为 ADR-016 邮箱模型，Peer 生命周期职责从 NodeStorage 下移 Router，CommandMeta 贯通 Service→Node→Router。

本规格取代 `adr-interface-integration.md`「NodeStorage 契约」中的过渡形态条款（NodeStorage 持 peer 字段、同步签名、关闭直达 Peer）。协议行为不变：非零身份仍在 Service 边界拒绝，CommandMeta 全零是过渡期唯一可达值。

不实现：raft、Router dispatch 循环、多 Region、Watch、流水线派发、命令超时（loop 内无 raft await 点，活性规则随 raft 提案接入生效）。`PeerMessage` 为无变体枚举——当前不存在任何 Peer 间消息，变体随 raft 轮次定义。

修订（2026-09-14）：Node 对 Service 的错误边界统一为 `ServerError`——执行错误经 `ServerError::PeerUnavailable` 包裹，Service 不再直接消费 PeerError；kv.rs 的 `peer_status(PeerError)` 改为 `server_status(ServerError)`，变体到 Status 的映射规则不变（Unavailable→unavailable、FutureRevision→out_of_range、RegionMismatch→internal），非执行类变体兜底 internal。

修订二（2026-09-14）：按用户指示移除全部显式关闭功能——不存在 begin_shutdown/shutdown/drain/join；Router 持有 cmd_sender 即生命周期锚点，Router 被 drop 或进程退出时发送端释放，actor 排空邮箱后退出；不持有 JoinHandle（spawn 即 detach）。bin 启动阶段（参数、配置、bind、serve）遇错直接 panic，诊断文本不变，`main` 不再返回 Result。

修订三（2026-09-14）：Service 共享辅助函数上移 `service.rs`——`server_status`、`response_header`、`command_meta` 与 `EXPLICIT_ROUTING_METADATA` 供全部 Service 使用；`txn_command_meta`、业务响应构造与 `proto_key_value` 留在 kv（watch 落地时 proto_key_value 再上移）。ResponseHeader 为 proto 生成类型，不能加成员函数，共享形态为自由函数。

修订四（2026-09-14）：按用户指示整体删除 `server/tests/config.rs`；配置行为改由真实进程 smoke 保证。

## 冻结接口

```rust
// command.rs（command-meta 任务）
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct CommandMeta { pub cluster_id: u64, pub member_id: u64, pub region_id: u64 }
pub(crate) enum PeerCommand { Txn(TxnCommand), Range(RangeCommand) }
pub(crate) enum PeerOutcome { Txn(TxnOutcome), Range(RangeOutcome) }

// service/kv/convert.rs（command-meta 任务）
pub(crate) const EXPLICIT_ROUTING_METADATA: &str = "explicit routing metadata is not supported";
pub(crate) fn command_meta(header: Option<&RequestHeader>) -> Result<CommandMeta, Status>;
pub(crate) fn txn_command_meta(request: &TxnRequest) -> Result<CommandMeta, Status>;

// node.rs（actor-pipeline 任务）
pub(crate) struct GlobalCtx { pub(crate) router_sender: mpsc::Sender<PeerMessage> }
impl NodeStorage {
    pub(crate) fn new() -> Self;                                   // 须在 tokio runtime 内调用
    pub(crate) async fn txn(&self, meta: CommandMeta, command: TxnCommand) -> Result<TxnOutcome, ServerError>;
    pub(crate) async fn range(&self, meta: CommandMeta, command: RangeCommand) -> Result<RangeOutcome, ServerError>;
}

// peer.rs（actor-pipeline 任务）
pub enum PeerError { Unavailable, FutureRevision, RegionMismatch }  // RegionMismatch 新增；可见性保持 Stage 003 确立的 pub（公开 ServerError::PeerUnavailable 的 #[source] 需要）
impl Peer {
    pub(crate) fn new(region_id: u64, ctx: Arc<GlobalCtx>) -> Self;
    pub(crate) async fn run(self, cmd_rx: mpsc::Receiver<Proposal>);
}
```

## 语义不变量

- `server/tests/server.rs` 零改动且全部通过（`tests/config.rs` 已于修订四删除）；KV/Txn 语义、revision 行为、非零身份拒绝、错误消息与错误码不变。
- `PeerError::Unavailable`/`FutureRevision` 语义不变；`RegionMismatch` 由 kv.rs `peer_status` 映射 `Status::internal`（落实 ADR-013 §3 的内部错误语义）。
- 无显式关闭协议：Router drop / 进程退出 → cmd_sender 释放 → actor 排空退出；`PeerError::Unavailable` 覆盖查表 miss、通道关闭、锁中毒。
- 锁纪律：`peers: RwLock<HashMap<u64, PeerState>>` 锁内只查表 + clone sender，放锁后再 send/await；锁中毒 fail-closed 映射 Unavailable。
- 邮箱容量：`PROPOSAL_MAILBOX_CAPACITY = 128`（过渡默认值，常量集中在 router.rs）。
- 过渡期单一 Region 以 id 0 注册；非零 meta 已被 Service 拒绝，Router 查表 miss 即 Unavailable。真实 Region ID 分配随 raft/成员轮次。
- Proposal 由 Router 构造（ADR-016 §3）；Peer 执行前校验 `route.region_id == 自身 region_id`，不等即 `RegionMismatch`；Peer 不校验 cluster/member（入口边界职责）。
- `Peer::run` 串行 `while let Some(proposal) = cmd_rx.recv().await`；回执发送失败（调用方已取消）静默丢弃；退出时显式 drop ctx 释放句柄。执行体同步（无 await），select 多臂随 raft 邮箱接入。
- 启动 panic：参数、配置、bind、serve 错误以 panic 终止且诊断文本不变；配置错误行为由真实进程 smoke 验证。

## 文件与任务划分

| 任务 | 独占文件 |
|---|---|
| command-meta | `server/src/command.rs`、`server/src/service/kv/convert.rs` |
| actor-pipeline | `server/src/peer.rs`、`server/src/router.rs`、`server/src/node.rs`、`server/src/server.rs`、`server/src/service/kv.rs` |

B 依赖 A 的冻结类型与函数签名（见上表），允许依签名编写，禁止编译验证。并行期间禁止构建/测试/lint/fmt；禁止改动 proto、`server/tests/**`、`Cargo.*`、`server/config/**`。

## 测试要求

- router.rs 新增 `#[tokio::test]`：proposal 往返（txn 写 + range 读回）、并发 proposal 全部生效。命名 `test_<场景>_<行为>`。
- peer.rs 测试重写：执行核心语义（CAS 冲突、txn/range）保留为同步测试；region 不匹配 → RegionMismatch。关闭/并发/中毒类旧测试按新边界迁移或删除（中毒路径无真实触发手段，不造假）。
- kv.rs 与 server.rs 既有测试仅做 async/签名适配，行为断言不变。
- 死代码纪律：若 GlobalCtx/PeerMessage 触发 dead_code 警告，仅允许在对应字段加 `#[allow(dead_code)]` 并注明「首个消费者随 raft 轮次落地」，禁止其他抑制方式；`PeerMessage` 应为无变体枚举，天然无警告。

## 验收

Main 统一执行：`cargo fmt --all -- --check`、`cargo build --workspace --all-targets`、`cargo test --workspace`、`cargo clippy --workspace --all-targets -- -D warnings`；真实二进制 smoke（server/config/config.toml 监听、TCP 连接、SIGINT 退出 0）。本轮验收后不提交，等用户人工验收。
