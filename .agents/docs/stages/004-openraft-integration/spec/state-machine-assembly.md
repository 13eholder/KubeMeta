# 规格：StateMachine 轮——Raft 装配、批次发布与 Peer 演进

**日期**：2026-09-15
**状态**：已批准（ADR-026 + 用户两项裁定）
**所属 Stage**：[004-openraft-integration](../STAGE.md)
**架构决策**：[ADR-026](../docs/adr/ADR-026-state-machine-assembly.md)；落实 ADR-019/022/023。

## 冻结符号

```rust
// command.rs
pub(crate) enum PeerOutcome { Txn(TxnOutcome), Range(RangeOutcome), None }

// mvcc/state_machine.rs（纯执行器）
impl<B: Backend> MvccStateMachine<B> {
    pub(crate) fn new() -> Self;                       // 不再返回 reader
    pub(crate) fn apply_txn(&mut self, txn: TxnCommand) -> TxnOutcome;  // 语义不变
    pub(crate) fn current(&self) -> (&State<B>, i64);
}
// MvccReader / MvccSnapshot 删除

// raft/state_machine.rs
pub(crate) struct AppliedView { state, revision, last_applied, membership }  // 固定 PrefixBackend
impl AppliedView { pub(crate) fn revision(&self) -> i64; pub(crate) fn range(&self, &RangeCommand) -> RangeOutcome; }
pub(crate) struct ViewReader { .. }   // Clone；load() -> Arc<AppliedView>
impl StateMachine {
    pub(crate) fn new() -> (Self, ViewReader);
}
impl RaftStateMachine<TypeConfig> for StateMachine {
    // applied_state → (self.applied, self.membership.clone())
    // apply → 逐条执行（表见下），批次末 publish() 一次，返回等长结果
    // snapshot 五方法保持 unimplemented!()
}

// raft/net.rs
impl RaftNetworkFactory for NetworkFactory { new_client → Network }
impl RaftNetwork for Network { append_entries/vote/install_snapshot → Err(RPCError::Network(..)) }

// peer.rs
pub(crate) enum PeerError { Unavailable, OutcomeUnknown, FutureRevision, RegionMismatch }
pub(crate) struct ResponseContext { cluster_id, member_id, region_id, raft_term: u64 }
pub(crate) struct Served<T> { outcome: T, context: ResponseContext }
const COMMAND_TIMEOUT: Duration = 3s;
impl Peer {
    // region、GlobalCtx（权威 cluster/member）、raft、view_reader
    pub(crate) fn new(params: PeerParams) -> Self;
    async fn execute(..) -> Result<Served<PeerOutcome>, PeerError>;
}

// router.rs / node.rs / service.rs
Router::txn/range -> Result<Served<..>, PeerError>
NodeStorage::new(config) -> async -> Result<Self, ServerError>   // 含 Raft::new + initialize
ServerError::Internal { context, source }  // Raft 配置/创建/初始化，保留原始 source
response_header(context: &ResponseContext, revision: i64) -> ResponseHeader
server_status(OutcomeUnknown) -> gRPC DeadlineExceeded
```

## apply 行为表

| EntryPayload | MVCC | applied/membership | 结果 |
|---|---|---|---|
| Blank | 不动 | applied 前进 | `PeerOutcome::None` |
| Membership(m) | 不动 | membership=StoredMembership::new(Some(log_id), m)；applied 前进 | `PeerOutcome::None` |
| Normal(Txn) | apply_txn | applied 前进 | `PeerOutcome::Txn(outcome)` |
| Normal(Range) | 不动 | 不动 | Err StorageError（协议违规，fail-closed） |

批次末无条件 publish（含全控制日志批次）；发布先于 apply 返回。

写入等待契约：先调用 `client_write_ff` 完成 admission；admission 前失败为
`Unavailable`，admission 后等待回执超时或 receiver 关闭为 `OutcomeUnknown`。
读屏障超时仍为 `Unavailable`。该区分对客户端可见，不能把 DeadlineExceeded
解释为“写一定没有执行”。

## 文件清单

```text
Cargo.toml                     tokio +time
server/src/command.rs          PeerOutcome::None
server/src/mvcc/state_machine.rs  纯执行器 + 测试改写
server/src/mvcc.rs             导出收敛
server/src/raft/state_machine.rs  AppliedView/ViewReader/StateMachine + 迁移测试
server/src/raft/net.rs         诚实错误
server/src/raft.rs             导出 ViewReader
server/src/peer.rs             PeerParams/Served/ResponseContext/execute async/结果确定性；测试重组
server/src/router.rs           PeerParams 构造 Peer；返回 Served；测试走 NodeStorage
server/src/node.rs             GlobalCtx 权威节点身份；async new + Raft::new + initialize
server/src/server.rs           ServerError 五类语义；TcpSocket 预留后装配、完成后 listen
server/src/service.rs          response_header；五类 ServerError 与 PeerError 穷举映射
server/src/service/kv.rs       txn/range 消费 Served
server/tests/server.rs         region_id 断言与启动副作用边界
```

## 测试策略（原轮回归迁移 + 后续缺陷回归）

- mvcc 单测：执行语义断言保留（经 `current()` 读状态）；快照可见性断言迁 raft 层。
- raft/state_machine.rs 新增迁移性测试：批次发布可见性（旧 view 不变、新 view 前进）、Blank/失败 Txn 推进 applied、Membership 更新。
- peer.rs：roundtrip/CAS 移除（router/service/集成经真实 Raft 覆盖）；RegionMismatch 保留（async 化）。
- router.rs：helper 经 `NodeStorage::new(test)` 走真实装配。
- tests/server.rs：`region_id==0` → `==1`；其余断言零改动（Txn/Range/错误契约不变）。
- 2026-09-16 正确性修订增加行为回归：提交前拒绝与提交后结果未知的 gRPC 状态必须不同；端口冲突与 Region 上界回归见 log spec。

## 验收

```sh
cargo fmt --all -- --check
cargo check --workspace --all-targets
cargo test --workspace            # 集成测试自动走真实 Raft：写→共识→apply→读
cargo clippy --workspace --all-targets -- -D warnings
```

smoke：空目录启动 → TCP → SIGINT 退出 0（与 log 轮同路径）；集成测试输出即共识路径证据。

## 当前边界

- snapshot builder/接收/安装仍未实现；fresh-start 的 `get_current_snapshot -> Ok(None)` 与 `snapshot_policy=Never` 是正式运行门禁；
- 不实现 Raft::shutdown 显式关闭（actor/channel 生命周期随现有模式）；
- 不放开始终等待 leader、成员变更、多 Region、Watch/Lease/Compact；
- 非零请求身份仍拒绝；多节点网络仍为诚实错误实现。
