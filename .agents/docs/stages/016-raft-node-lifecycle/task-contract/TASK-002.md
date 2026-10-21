# Task Contract：节点级 TaskSet 与数据任务纳管

## Status

COMPLETED

## Task

- ID：TASK-002
- Source：`../tasks/todo.md` § TASK-002（AC-01、AC-02）
- Result：新增 `server/src/tasks.rs` 实现节点级 TaskSet（登记、运行期完成结果消费、停止期稳定归零、空集唤醒、单消费者交接、父子登记、panic/非预期取消语义），由 NodeStorage 持有并注入 Peer/PeerExecution，替换 `peer/execution.rs` 四处 `tokio::spawn`；四类数据任务行为不变。

## Authority Sources

- Repository policy：`AGENTS.md` 硬规则（代码不新增注释；只处理当前 Stage）；`.agents/docs/architecture/invariants.md`「请求 Region 与 Peer 错误」「Raft 日志落盘与回调」（行为基线，不得退化）。
- ADR：`../docs/adr/ADR-061-node-storage-lifecycle-router-and-context.md` D7（TaskSet 合同）、D5（PeerExecution 数据面语义保持）。
- Spec：`../spec/raft-node-lifecycle-and-registry.md` R5（TaskSet 条款）、AC07。
- Depends on：TASK-001（context/`NodeContext` 已迁移、peer 已无 node 依赖）。
- Input Revisions：ADR-061 已接受（2026-10-21）；Spec v1（2026-10-21 批准）；`tasks/todo.md` v2；源码符号 2026-10-21 于本工作区逐项核对（含 `peer/execution.rs` 四处 spawn 与其返回值处理现状）。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-002/AC-01 | C1、C3、C4 / P1 | V2、V3、V4 |
| TASK-002/AC-02 | C1、C2 / P2 | V1、V3 |

## Change Targets

### C1：tasks 模块与 TaskSet

- File：`server/src/tasks.rs`（新增）；`server/src/lib.rs`（修改：新增 `mod tasks;`）
- Type / Structure：`TaskSet`（拟新增）、`TaskParent`（拟新增，父任务登记令牌，clone 共享同一父身份）、`TaskSetError`（拟新增）
- Function / Method（拟新增，接口冻结；内部数据结构、完成队列与唤醒机制由执行者决定）：

```rust
pub(crate) struct TaskSet { /* 内部表示由执行者决定 */ }
pub(crate) struct TaskParent { /* 同上 */ }

#[derive(Debug, thiserror::Error)]
pub(crate) enum TaskSetError {
    #[error("task set is closed to new root tasks")]
    Closed,
    #[error("managed data task was cancelled unexpectedly")]
    Cancelled {
        #[source]
        source: tokio::task::JoinError,
    },
}

impl TaskSet {
    pub(crate) fn new() -> Self;
    /// 登记任务：`parent = None` 为顶层任务，`Some(&TaskParent)` 为子任务。
    /// future 由闭包构造，闭包收到该任务自身的 TaskParent 供后续子登记。
    pub(crate) fn spawn<F, Fut>(
        &self,
        parent: Option<&TaskParent>,
        f: F,
    ) -> Result<(), TaskSetError>
    where
        F: FnOnce(TaskParent) -> Fut,
        Fut: std::future::Future<Output = ()> + Send + 'static;
    /// 关闭外部生产者：此后顶层 spawn 确定拒绝（Err(Closed)），
    /// 已接纳父任务登记子任务仍允许；清除运行期空集 waiter。
    pub(crate) fn close_external_producers(&self);
    /// 运行期消费真实完成结果；稳定终止（已关闭且稳定空集）返回 None。
    pub(crate) async fn next_completed(&self) -> Option<Result<(), TaskSetError>>;
    /// 前置：已调用 close_external_producers（未关闭调用属使用错误，fail-fast）。
    /// 等待稳定空集；期间非预期取消以 Err 返回，panic 恢复 unwind。
    pub(crate) async fn wait(&self) -> Result<(), TaskSetError>;
}
```

- Current Behavior：不适用（模块不存在；四类任务经裸 `tokio::spawn`，JoinHandle 丢弃，无退出观察者）。
- Target Behavior（语义冻结，来源 ADR-061 D7 / Spec R5）：
  - `spawn` 登记任务并可唤醒空集消费者；`Err(TaskSetError::Closed)` 仅发生于关闭后的顶层登记。
  - 父任务先登记，子任务须在父任务终结前登记；迟于父任务终结登记子任务是生命周期不变量破坏，fail-fast（panic）。
  - `next_completed` 与 `wait` 共占唯一结果消费者槽，任一时刻至多一个消费者；并发调用属使用错误，fail-fast。运行期空集可被后续 spawn 唤醒；`close_external_producers` 先清除空集 waiter（以 None 终止其等待）再将消费权交接给 `wait`。
  - 稳定空集定义：外部生产者已关闭、集合为空（空集内不可能再出现子登记，因仅在集父任务可登记子任务）。
  - 任务 panic 在观察处恢复 unwind（fail-fast，不进入完成流）；非预期取消（非 panic 的 JoinError）以 `TaskSetError::Cancelled` 进入完成流；正常结束进入完成流。取消等待不当作任务终结。
  - 不提供 `abort_all`；不提前释放 permit；permit 语义完全由数据任务自身持有（WriteJob/ReadJob 的 `_permit`）。
- Interface：见 Interfaces 的 I1。

### C2：TaskSet 单元测试

- File：`server/src/tasks.rs`（新增 `#[cfg(test)] #[path = "../tests/unit/tasks.rs"] mod tests;` 声明）；`server/tests/unit/tasks.rs`（新增）
- Type / Structure / Function：测试符号命名由执行者决定，场景必须覆盖：空集唤醒（parked `next_completed` 被后续 spawn 唤醒）、run→stop 交接（关闭清除空集 waiter，`wait` 接管并归零）、两个结果消费者重叠时 fail-fast 且不破坏内部状态、前一消费者退出后允许后一消费者接管、关闭后顶层 spawn 确定 `Err(Closed)`、关闭后已接纳父任务仍可登记子任务、迟于父终结的子登记 fail-fast、`wait` 覆盖全部后代任务后返回 Ok、任务 panic 经 `resume_unwind` 恢复；非预期取消到 `TaskSetError::Cancelled` 的映射以实现审查验证，不用故意 abort/注入构造。
- Current Behavior：不适用。
- Target Behavior：以上场景全部有明确断言并通过；测试使用真实 tokio 任务，不 mock。
- Interface：不适用（测试）。

### C3：NodeStorage 持有并注入 TaskSet

- File：`server/src/node.rs`（修改）；`server/src/peer.rs`（修改）；`server/src/peer/execution.rs`（修改）
- Type / Structure：`NodeStorage` 新增字段 `tasks: Arc<TaskSet>`（拟新增）；`Peer` 构造链注入
- Function / Method：
  - `NodeStorage::new(ctx: Arc<NodeContext>, storage: SharedStorage, tso: TsoClient) -> Self`：签名不变，内部构造 `Arc::new(TaskSet::new())` 存入字段。
  - `NodeStorage::create_peer`：向 `Peer::new` 追加传参 `Arc::clone(&self.tasks)`。
  - `Peer::new(peer_id, region_id, ctx, raft_group, tso, tasks: Arc<TaskSet>)`：拟新增末位参数，透传 `PeerExecution::new`。
  - `PeerExecution::new(permit_capacity: usize, tso: TsoClient, tasks: Arc<TaskSet>)`：拟新增末位参数；结构新增 `tasks` 字段。
- Current Behavior：`PeerExecution::new(permit_capacity, tso)` 自建 Semaphore 与两个 Coordinator，无任务所有者输入。
- Target Behavior：节点级 TaskSet 单实例经 NodeStorage → Peer → PeerExecution 注入；Peer/PeerExecution 不自建第二套任务集合。
- Interface：见 Interfaces 的 I2。

### C4：四处 tokio::spawn 替换为 TaskSet 登记

- File：`server/src/peer/execution.rs`（修改）
- Type / Structure：`WriteCoordinator`、`ReadCoordinator` 需持有 TaskSet 句柄（构造注入或经参数传递，内部方式由执行者决定）
- Function / Method（替换点已核对）：
  - `WriteCoordinator::enqueue`（`:226-228` 写队列驱动）：改为 `tasks.spawn(None, …)` 顶层登记 `run_write_queue`。拒绝路径：`Err(TaskSetError::Closed)` 时该 job 经现有 `finish_write`/`unavailable` 路径以 `PeerError::Unavailable` 确定结清，不静默丢弃，permit 随 job 结清释放，且不遗留永不处理的 pending 项或虚假 running 状态。
  - `run_write_batch`（`:322` 写回执完成）：改为 `tasks.spawn(Some(&parent), …)` 子任务登记，父令牌为当前队列 worker。
  - `ReadCoordinator::enqueue`（`:590-592` 读队列驱动）：改为顶层登记 `run_read_queue`；`Err(Closed)` 时 job 经现有 finish 路径以 `Unavailable` 结清。
  - `run_read_queue`（`:617-619` 读批次）：改为子任务登记 `process_read_batch`，父令牌为当前队列 worker。
  - 传递父令牌所需的私有函数签名调整（如 `run_write_queue`/`run_write_batch` 增参）由执行者决定。
- Current Behavior：四处 `tokio::spawn` 返回 `JoinHandle` 均被丢弃；worker 队列空时置 `running=false` 返回；写完成任务持有 job 与 permit 直至真实回执；RevisionReject 可重新入队；读批次每请求经自身 oneshot 完成。
- Target Behavior：四类任务全部经 TaskSet 登记且仅经 TaskSet 登记（不再裸 `tokio::spawn`）；上述数据面行为逐项不变——in-flight 写任务持有 permit 直至真实结清、caller 取消不取消已发提案、RevisionReject 子任务可重新入队（其再入队触发的队列 worker 顶层登记在关闭后确定拒绝并结清该 job）、读批次每请求仍经自身 oneshot 完成。
- Interface：见 Interfaces 的 I3。

### C5：调用方与测试更新

- File：`server/src/node.rs`（`create_peer`，已在 C3）；`server/tests/unit/peer.rs`（`peer_over:74`、`peer_with_identity:99`、`test_peer_new_rejects_identity_mismatch:521`）、`server/tests/unit/raft.rs`（`:34`、`:71`）、`server/tests/unit/node.rs`（`:390`）、`server/tests/unit/node/router.rs`（`:69`、`:108`）、`server/tests/unit/context.rs`（TASK-001 迁移后的原 `node/global_ctx.rs:118`）（修改：`Peer::new` 调用补 `Arc::new(TaskSet::new())` 末参）
- Type / Structure / Function：不适用（机械更新）。
- Current Behavior / Target Behavior：仅补参数；断言与测试逻辑不变。`NodeStorage::new` 调用方（`bootstrap/node.rs`、各测试）签名不变、无需修改。
- Interface：见 Interfaces 的 I2 Callers。

## Preconditions

- TASK-001 已完成（`NodeContext`/context 就位、peer 无 node 依赖）。
- 现有源码与本 Contract 符号一致（2026-10-21 核对）。
- 数据面行为基线（permit 至真实结清、取消不撤提案、RevisionReject 重入、oneshot 完成）由既有测试覆盖，作为不退化前提。

## Postconditions

- P1：`server/src/tasks.rs` 存在且 `peer/execution.rs` 中四类数据任务路径无裸 `tokio::spawn`；节点级 TaskSet 单实例注入链完整；锁序为接纳门禁（由 TASK-004 接线；容量 permit 获取不是该门禁）→ 读写队列 → TaskSet，标准锁 guard 不跨 await（`TaskSet::spawn` 为同步函数）。
- P2：C2 全部场景有通过证据；既有读写/取消/RevisionReject 回归不变通过。生产侧暂无 `next_completed`/`wait`/`close_external_producers` 调用方（Server::run 与 NodeStorage::stop 属 TASK-004/005），该能力由单元测试验证。

## Owns

- `server/src/tasks.rs` 模块及其测试的全部实现。
- C3/C4/C5 的注入与替换及其机械测试更新。

## Does Not Own

- `Peer::close` 与接纳门禁、`Peer::stop`、`NodeStorage::start`/`stop`、Router（TASK-004）。
- 心跳、peer listener、client 服务的监督方式（Server，保持现有 `JoinSet`，TASK-005 处理）。
- `NodeRuntimeError`（定义归 TASK-004 的 node 模块）。
- bootstrap/Server 公共切换与生产消费接线（TASK-005）。

## Invariants

- ADR-061 D7 / Spec R5：TaskSet 只纳管四类数据任务；心跳、listener、client 服务不并入；锁序固定接纳门禁 → 读写队列 → TaskSet，标准锁 guard 不跨 await；正常停止不用 `abort_all`；父先子后登记；关闭后仅已接纳父任务可登记子任务。
- ADR-061 D5 / Spec R5：请求路径仍为 permit/admission/入队/等待；写驱动后台提案、StateMachine 应用；读驱动后台屏障/扫描；禁止每请求裸 spawn。
- `invariants.md`「请求 Region 与 Peer 错误」：取消/超时后不重放未知写、permit 不提前释放。
- `tasks.rs` 不得依赖 peer/node/raft/server/bootstrap（通用任务集合，依赖方向由模块位置保证）。

## Interfaces

- Consumes：仅标准库与 tokio（`tokio::task::JoinError`）；thiserror（工作区既有依赖）。
- Produces：`crate::tasks::{TaskSet, TaskParent, TaskSetError}`（模块根出口，`pub(crate)`；不从 crate 根导出）。
- I1 Changes：全部为拟新增接口，签名如 C1 所列并冻结；变体字段（`Cancelled` 携带 `#[source] JoinError`）为冻结内容。
- I2 Changes：`Peer::new`、`PeerExecution::new` 增末位参数 `tasks: Arc<TaskSet>`；`NodeStorage::new` 签名不变、新增私有字段。I2 Callers：生产 `NodeStorage::create_peer`；测试 C5 所列 `Peer::new` 调用点。
- I3 Changes：`WriteCoordinator`/`ReadCoordinator` 的 enqueue 行为按 C4 目标行为变化（拒绝路径确定结清）；对外（`PeerExecution::txn`/`range`）签名与返回语义不变。I3 Callers：`Peer::txn`/`Peer::range` 无需修改。

## Allowed

- 修改 C1–C5 所列文件与符号；`TaskSet` 内部表示（锁种类、完成队列、父子链、句柄保存与 await 机制）由执行者决定。
- `PeerExecution`/Coordinator 私有签名调整以传递父令牌与 TaskSet 句柄。

## Ask First

- 若实现需要让 `tasks.rs` 感知四类任务的业务类型或 peer/node 符号。
- 若需要调整 `PeerExecution::txn`/`range` 对外签名或返回语义。
- 若需要把心跳/listener/client 纳入 TaskSet。

## Forbidden

- `abort_all` 或任何批量取消；把取消等待当作任务终结；提前释放 permit。
- 每请求裸 spawn（请求路径只做 permit/admission/入队/等待）。
- 定义 `Peer::close`/`NodeStorage::stop`/`NodeRuntimeError`（属 TASK-004）。
- 新增依赖、注释、兼容 shim、生产测试钩子；修改 `.agents/docs/**`；故障注入/mock/冒烟测试。

## Verification

- V1（行为）：`server/tests/unit/tasks.rs` 覆盖 C2 全部场景（含两个结果消费者重叠 fail-fast、前一消费者退出后允许接管）→ `cargo test --locked -p server tasks`，全部通过。
- V2（架构）：`server/src/peer/execution.rs` 检索 `tokio::spawn` 仅余零处（四类任务路径全部经 TaskSet）；`server/src/tasks.rs` 的 `use` 集无 peer/node/raft/server/bootstrap。
- V3（行为）：既有回归不变通过：`tests/unit/peer.rs` 的 `test_peer_concurrent_writes_and_noop_use_ordered_revisions`、`test_peer_dropped_read_member_does_not_cancel_batch_member`、`test_peer_expired_write_does_not_consume_revision`、`test_peer_future_revision_reports_real_values`、`test_follower_not_leader_preserves_rejection_and_leader_execution` → `cargo test --locked -p server`。
- V4（架构）：锁序与 guard 不跨 await 的审阅证据：enqueue 在持有队列锁时同步调用 `TaskSet::spawn`，`TaskSet` 内部锁为链尾且不反向获取队列/接纳锁。
- V5（编译/风格）：`cargo clippy --locked --workspace --all-targets -- -D warnings`、`cargo +nightly fmt -p server -- --check` 通过。全仓 nightly fmt 受既有 scheduler 格式基线阻断，统一归 TASK-006/AC10 处理。

## Required Evidence

- 修改文件与符号列表（2026-10-21 实施）：
  - 新增 `server/src/tasks.rs`：`TaskSet::{new, spawn, close_external_producers, next_completed, wait}`、`TaskParent`、`TaskSetError::{Closed, Cancelled}`；私有 `TaskEnd::{Completed, Panicked, Cancelled}`、`TaskEnd::{from_join, settle}`、`ParentLifetime`（Drop 在 `TaskSetState` 锁内标记父终结）、`Shared`、`TaskSetState`、`ConsumerSlot`。
  - 新增 `server/tests/unit/tasks.rs`；修改 `lib.rs`（`mod tasks;`）、`node.rs`（`tasks` 字段与注入）、`peer.rs`（`Peer::new` 末参）、`peer/execution.rs`（四类任务登记与关闭拒绝结清）。
  - 机械更新 `tests/unit/{peer,raft,node,node/router,context}.rs` 的 `Peer::new` 调用。
- 执行的命令与结果：
  - V1：`cargo test --locked -p server tasks` 通过（含 TaskSet 场景测试）。
  - V2：主模型检索 `peer/execution.rs` 无 `tokio::spawn`；`tasks.rs` use 集仅 std/tokio，无 peer/node/raft/server/bootstrap。
  - V3/V5：主模型执行 `cargo test --locked -p server && cargo clippy --locked --workspace --all-targets -- -D warnings && cargo +nightly fmt -p server -- --check`，189 passed/0 failed（4 suites）、clippy 0 warnings、server fmt 通过。
  - V4：主模型源码审阅确认写/读 enqueue 持队列锁同步调用 `TaskSet::spawn`，TaskSet 内部锁为链尾且不反向取队列锁；`settle()`/`resume_unwind` 在锁释放后执行。
- Contract deviation：`next_completed`/`wait`/`close_external_producers` 在 TASK-004/005 接线前无生产调用方，临时使用 `#[cfg_attr(not(test), expect(dead_code))]` 保持 `-D warnings`；接线后必须摘除。两处 enqueue 对 `TaskSetError::Cancelled` 使用 `unreachable!`，因冻结 `spawn` 语义只可能返回 `Closed`，取消结果只进入完成流。
- 与真实代码冲突的上游假设：tokio 稳定 API 无 `JoinError::into_inner`；实现改用 `into_panic()`，仅用于 `Panicked` 分支恢复 unwind，语义等价。主模型验收时发现并修复父子登记线性化竞态：父终结标记与子登记检查现在同在 `TaskSetState` 锁下，迟于父终结的子登记稳定 fail-fast。

## Stop Conditions

- TASK-001 未完成或其前置（peer 无 node 依赖）不成立。
- 四处 spawn 替换需要改变 permit/RevisionReject/oneshot 完成语义才能通过既有测试。
- TaskSet 语义实现与 D7 冻结条款冲突（如必须引入 abort_all 才能归零）。
- 需要 `tasks.rs` 依赖业务模块或需要修改 C4 之外的生产调用方。
