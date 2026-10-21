# Task Contract：启动状态查询与 RaftGroup 窄能力

## Status

COMPLETED

## Task

- ID：TASK-003
- Source：`../tasks/todo.md` § TASK-003（AC-01、AC-02）
- Result：`SharedStorage` 新增 `region_has_state` 窄查询（只返回持久化事实、类型化错误保留来源），`RaftGroup` 新增 metrics/client_write_ff/复制 RPC/shutdown/停止原因窄能力，Peer、PeerExecution、server::raft 的生产调用迁移到窄能力，不再经 raw `raft()`。

## Authority Sources

- Repository policy：`AGENTS.md` 硬规则（代码不新增注释；只处理当前 Stage）；`.agents/docs/architecture/invariants.md`「Raft 日志落盘与回调」「逻辑快照与原子安装」。
- ADR：`../docs/adr/ADR-061-node-storage-lifecycle-router-and-context.md` D8（region_has_state）、D9（RaftGroup 窄能力与 raw 能力退出）。
- Spec：`../spec/raft-node-lifecycle-and-registry.md` R3、R8、R9、AC03、AC09。
- Domain：`.agents/docs/domain/openraft.md` K1/K2（client_write_ff admission 与回执语义）、K10（shutdown 边界与关闭后只读探测）、K13（metrics watch 借用不跨 await）；依赖基线 openraft =0.9.25。
- Depends on：TASK-002（TaskSet 已纳管数据任务；本任务在其后执行）。
- Input Revisions：ADR-061 已接受（2026-10-21）；Spec v1（2026-10-21 批准）；`tasks/todo.md` v2；源码符号与 openraft 0.9.25 API 签名 2026-10-21 于本工作区与发布包源码逐项核对。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-003/AC-01 | C1 / P1 | V1、V4 |
| TASK-003/AC-02 | C2、C3、C4、C5 / P2 | V2、V3、V4 |

## Change Targets

### C1：SharedStorage::region_has_state 与 RaftStateError

- File：`server/src/raft/log_store.rs`（修改）；`server/src/raft.rs`（修改：新增 `pub(crate) use log_store::RaftStateError;` 出口）
- Type / Structure：`RaftStateError`（拟新增，定义于 `log_store.rs`）
- Function / Method：`SharedStorage::region_has_state`（拟新增）
- Current Behavior：`SharedStorage`（`log_store.rs:36-38`）仅有 `open` 与 `log_store` 两个方法；不存在任何 Region 本地状态查询；相邻的 `RaftLogStore::get_log_state`（`RaftLogStorage` trait 方法，`:212-223`）返回 `LogState<TypeConfig>`，属 OpenRaft 存储适配内部能力。
- Target Behavior：判定口径冻结（Spec R9）：该 Region 存在 last log id 或 last purged log id 即返回 `true`（视为需要恢复）；两者皆无返回 `false`；vote/committed 元数据不参与判定。查询失败返回类型化错误并保留来源。不返回启动 mode，不暴露 `LogId`/`LogState` 等日志内部类型（签名仅 `u64`/`bool`）。实现可经 `self.log_store(region_id)` 复用既有私有读取（`read_meta(META_LAST_PURGED)`、`last_entry`）或等价查询，内部实现开放；不得改动 `get_log_state` 及 trait 行为。
- Interface（冻结）：

```rust
#[derive(Debug, thiserror::Error)]
pub(crate) enum RaftStateError {
    #[error("read persisted raft state for region {region_id}")]
    Read {
        region_id: u64,
        #[source]
        source: LogStoreError,
    },
}

impl SharedStorage {
    pub(crate) fn region_has_state(&self, region_id: u64) -> Result<bool, RaftStateError>;
}
```

### C2：RaftGroup 窄能力

- File：`server/src/raft.rs`（修改：`impl RaftGroup` 新增方法；生产 `raft()` getter 删除，成形函数改用 raft 模块私有访问，另增 `#[cfg(test)]` 测试入口）；`server/tests/unit/peer.rs`、`server/tests/unit/raft.rs`、`server/tests/unit/server.rs`、`server/tests/unit/server/raft.rs`、`server/tests/unit/server/snapshot_replication.rs`、`server/tests/unit/server/cluster.rs`（机械迁移现有测试 raw 调用）
- Type / Structure：`RaftGroup`（已有，`raft.rs:46-59`）；拟新增 `#[cfg(test)] pub(crate) fn raft_for_test(&self) -> &RaftNode`
- Function / Method（窄能力全部拟新增；语义均为对内部 `RaftNode` 同名能力的逐字直传委托，无额外映射、重试或日志）：

```rust
impl RaftGroup {
    /// 当前 metrics 快照（owned 克隆，调用方不再持有 watch 借用）。
    pub(crate) fn metrics(&self) -> openraft::RaftMetrics<u64, PeerNode>;
    /// 写提案 admission；返回类型与 openraft::Raft<TypeConfig>::client_write_ff
    /// 完全一致（Result<ResponderReceiverOf<TypeConfig>, Fatal<u64>>，
    /// openraft 0.9.25 src/raft/mod.rs:674；receiver 展开为
    /// tokio oneshot Receiver<ClientWriteResult<TypeConfig>>）。
    /// crate 内可用私有类型别名命名该 receiver，别名不得对外导出。
    pub(crate) async fn client_write_ff(
        &self,
        command: RaftCommand,
    ) -> Result</* 同 RaftNode::client_write_ff */, openraft::error::Fatal<u64>>;
    pub(crate) async fn vote(
        &self,
        rpc: openraft::raft::VoteRequest<u64>,
    ) -> Result<openraft::raft::VoteResponse<u64>, openraft::error::RaftError<u64>>;
    pub(crate) async fn append_entries(
        &self,
        rpc: openraft::raft::AppendEntriesRequest<TypeConfig>,
    ) -> Result<openraft::raft::AppendEntriesResponse<u64>, openraft::error::RaftError<u64>>;
    pub(crate) async fn install_snapshot(
        &self,
        rpc: openraft::raft::InstallSnapshotRequest<TypeConfig>,
    ) -> Result<
        openraft::raft::InstallSnapshotResponse<u64>,
        openraft::error::RaftError<u64, openraft::error::InstallSnapshotError>,
    >; // SnapshotData 的 AsyncRead/AsyncWrite/AsyncSeek + Unpin 约束随直传带入，SnapshotFile 已满足
    /// 直传 openraft shutdown（返回 TokioRuntime::JoinError = tokio::task::JoinError）。
    pub(crate) async fn shutdown(&self) -> Result<(), tokio::task::JoinError>;
    /// 可观察 core 停止原因，运行期健康检查与 shutdown 后最终核对均可调用：
    /// 先读 metrics.running_state——健康运行为 Ok(()) 且未结束的只读探测无错误时返回 None；
    /// metrics 已记录 fatal 或 core 已结束则保真返回 Some(Fatal)。预期正常停止为
    /// Fatal::Stopped，Panicked/StorageError 等其余 fatal 不改写。
    pub(crate) async fn core_stop_reason(&self) -> Option<openraft::error::Fatal<u64>>;
}
```

- Current Behavior：生产调用方经 `pub(crate) fn raft(&self) -> &RaftNode`（`raft.rs:52-54`）取得 raw OpenRaft 能力；测试也经同一入口取得 raw 能力。
- 测试迁移：上述测试文件中的现有 `.raft()` 调用机械改为 `.raft_for_test()`；wait/trigger/client_write/add_learner/get_snapshot 等 raw 测试能力保持不变，断言不放宽、不删除。
- Target Behavior：上述窄能力覆盖全部当前生产 `raft()` 用法（身份/心跳 metrics、Txn/Advance 提案 admission、入站 vote/append_entries/install_snapshot、组停止与停止原因检查）；`metrics()` 以 owned 克隆消除 K13 借用跨 await 风险。生产 `raft()` getter 删除；`start_bootstrap`/`start_join`/`create_raft`（raft 模块内成形函数，ADR D9 组内私有能力）改用模块私有访问；测试 raw 能力仅经 `raft_for_test()`。
- Interface：见 Interfaces 的 I2。

### C3：peer 消费迁移

- File：`server/src/peer.rs`（修改）
- Function / Method：`Peer::heartbeat_snapshot`（`:151-197`，`self.raft_group.raft().metrics()` 改 `self.raft_group.metrics()`，后续 `.borrow()` 用法改为直接读 owned 快照，快照字段语义不变）；`Peer::raft_node_id`（`:199-201`，改 `self.raft_group.metrics().id`）
- Current Behavior：经 raw `raft().metrics()` 借用 watch 读取 `id`、membership、leader、term、last_log_index、replication。
- Target Behavior：经窄能力 `metrics()` 获得同一快照；心跳快照内容与断言语义不变。
- Interface：见 Interfaces 的 I3。

### C4：PeerExecution 消费迁移

- File：`server/src/peer/execution.rs`（修改）
- Function / Method：`run_write_batch`（`:303-307`，`raft.raft().client_write_ff(RaftCommand::Txn { revision, command })` 改 `raft.client_write_ff(…)`）；`process_read_batch`（`:721-728`，`raft.raft().client_write_ff(RaftCommand::Advance { revision })` 改 `raft.client_write_ff(…)`）
- Current Behavior：两处提案 admission 经 raw `raft()`。
- Target Behavior：经窄能力直传；admission 语义（K1：成功仅代表入队）与回执三分类（K2：外层丢失/内层拒绝/成功）不变；错误路径 `unavailable(error.to_string())`、`client_write_error(error)` 不变。
- Interface：见 Interfaces 的 I3。

### C5：server::raft 消费迁移

- File：`server/src/server/raft.rs`（修改）
- Function / Method：`RaftService::vote`（`:85-89`，`group.raft().vote(rpc)` 改 `group.vote(rpc)`）；`RaftService::append_entries`（`:109-113`，改 `group.append_entries(rpc)`）；`RaftService::install_snapshot`（`:133`，改 `group.install_snapshot(rpc)`）
- Current Behavior：入站复制 RPC 经 raw `raft()`；vote/append 的 `error.into_fatal().unwrap()` 与 install_snapshot 结果直交 wire 编码。
- Target Behavior：经窄能力直传；错误处理与 wire 编码逐字不变；`RaftService::route` 返回 `RaftGroup` 的现状不变（NodeStorage 复制窄入口属 TASK-004/005）。
- Interface：见 Interfaces 的 I3。

### C6：region_has_state 单元测试

- File：`server/src/raft/log_store.rs`（新增 `#[cfg(test)] #[path = "../../tests/unit/raft/log_store.rs"] mod tests;` 声明）；`server/tests/unit/raft/log_store.rs`（新增）
- Type / Structure / Function：测试符号命名由执行者决定；使用真实 `SharedStorage::open`（唯一临时目录）与 `log_store(region_id)`。
- Target Behavior（场景冻结）：全新存储的未写 Region → `Ok(false)`；经 `RaftLogStorage::append` 写入日志条目后 → `Ok(true)`；`purge` 清空全部日志（仅存 last purged 元数据）后 → `Ok(true)`。错误来源保留经 `RaftStateError::Read` 的 `#[source] LogStoreError` 类型与签名审阅验证，不做故障注入。
- Interface：不适用（测试）。

## Preconditions

- TASK-002 已完成（数据任务已纳管；本任务不触碰 `peer/execution.rs` 的任务结构）。
- 现有源码与 openraft 0.9.25 API 签名同本 Contract 核对结果一致（2026-10-21）。
- 生产 `raft()` 调用点全集已核对：`peer.rs:152,200`、`peer/execution.rs:305,721-728`、`server/raft.rs:86,110,133`，以及 raft 模块内部 `raft.rs:186-269`（成形函数）。

## Postconditions

- P1：`region_has_state` 可用且判定口径、错误形态如 C1；生产暂无调用方（bootstrap 启动计划接线属 TASK-005），由 C6 单元测试验证。
- P2：`peer.rs`、`peer/execution.rs`、`server/raft.rs` 生产代码不再出现 `.raft()`；`RaftGroup` 窄能力为唯一生产取用方式；生产 `raft()` getter 不存在，测试 raw 能力仅经 `raft_for_test()`；入站复制、提案 admission、心跳 metrics、既有成形与回归行为不变。

## Owns

- C1–C6 全部文件与符号的实现、迁移与测试新增。

## Does Not Own

- NodeStorage 复制窄入口与 `route` 改造、`RaftStopError`/`Peer::stop`/`core_stop_reason` 的生产消费（TASK-004）。
- bootstrap 启动计划构造、`region_has_state` 进入启动错误、BindError/RunError 与公共出口收口（TASK-005）。
- 活文档同步与最终 raw/旧入口残留检查（TASK-006）；生产 `raft()` 删除与测试迁移由本任务完成。

## Invariants

- Spec R3/R9：`region_has_state` 只回答持久化 Raft 状态事实；不返回 mode、不暴露日志内部类型；失败保留来源并（由 TASK-005）进入启动错误；`NodeStorage` 不提供该查询。
- ADR D9 / Spec R8：`RaftGroup` 保持私有字段与同源 ViewReader 配对；`view()` 保留；成形函数留在 raft 模块只用组内私有能力；测试 raw 能力仅限 cfg(test) 基础设施。
- `domain/openraft.md` K10：`shutdown()` 返回 Ok 不证明无 core fatal；`core_stop_reason` 可先读 metrics.running_state，core 已结束时用只读探测取得最终原因，不追加业务命令。K13：metrics 快照不携带 watch 借用跨 await。K1/K2：admission 与回执分类语义不变。
- `invariants.md`「Raft 日志落盘与回调」：`get_log_state`/append/purge 等 trait 行为与回调约定不变。

## Interfaces

- Consumes：openraft 0.9.25 公开类型（`RaftMetrics`、`error::{Fatal, RaftError, InstallSnapshotError, ClientWriteError}`、`raft::{VoteRequest, VoteResponse, AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse}`，路径与 `raft/wire.rs`、`raft/net.rs` 现有导入一致）。
- Produces：`SharedStorage::region_has_state`、`RaftStateError`（经 raft 根 `pub(crate)` 出口）、`RaftGroup::{metrics, client_write_ff, vote, append_entries, install_snapshot, shutdown, core_stop_reason}`（全部 `pub(crate)`，不从 crate 根导出）、`RaftGroup::raft_for_test`（仅 `cfg(test)`）。
- I1 Changes：`RaftStateError` 与 `region_has_state` 为拟新增，签名如 C1 冻结。I1 Callers：本任务内无生产调用方；TASK-005 的 bootstrap 启动计划是既定消费者。
- I2 Changes：`RaftGroup` 新增七个 `pub(crate)` 方法与 `cfg(test)` 的 `raft_for_test`，签名与直传语义如 C2 冻结；生产 `raft()` 删除，成形函数改用 raft 模块私有访问。I2 Callers：C3/C4/C5 所列生产调用点同步迁移；`start_bootstrap`/`start_join`/`create_raft` 与全部测试改用私有访问或 `raft_for_test`。
- I3 Changes：`Peer::heartbeat_snapshot`、`Peer::raft_node_id`、`run_write_batch`、`process_read_batch`、`RaftService::{vote, append_entries, install_snapshot}` 的对外行为与签名不变，仅内部取用方式改为窄能力。I3 Callers：`NodeStorage::heartbeat_snapshot`、server 心跳函数群、wire 编码路径无需修改。

## Allowed

- 修改 C1–C6 所列文件与符号；`client_write_ff` receiver 类型在 crate 内的命名方式（私有类型别名或限定路径）由执行者决定。
- `core_stop_reason` 的内部实现由执行者决定：先读 metrics.running_state；需要最终原因时用 K10 已核实的只读探测（如 `is_initialized` 错误路径）确认已结束 core 的 fatal，不向运行中的组追加业务命令。
- C6 测试场景的编排细节由执行者决定。

## Ask First

- 若迁移需要修改 `RaftService::route`、入站信封校验或 wire 编解码。
- 若 `metrics()` owned 克隆无法覆盖某生产调用（如需 watch 等待能力）。

## Forbidden

- 保留生产 `raft()` getter、新增任何生产代码对 raw getter 的依赖，或把 `raft_for_test` 暴露到 `cfg(test)` 之外。
- 新增 NodeStorage 复制入口、Peer::stop、RaftStopError（属 TASK-004/005）。
- 改变 `start_bootstrap`/`start_join`/`create_raft` 的行为、签名或错误分类；仅允许其内部 raw 访问替换为 raft 模块私有访问。`get_log_state` 与 trait 行为不变。
- 新增依赖、注释、兼容 shim、生产测试钩子；修改 `.agents/docs/**`；故障注入/mock/冒烟测试。

## Verification

- V1（行为）：`server/tests/unit/raft/log_store.rs` 三场景（fresh false / append true / purge-only true）→ `cargo test --locked -p server raft::log_store`，全部通过。
- V2（架构）：检索 `server/src` 生产代码无 `.raft()` 与 `pub(crate) fn raft(`；`raft_for_test` 仅在 `#[cfg(test)]` 下定义且仅测试调用；C2 所列测试中的 raw 调用均已机械迁移 → 检索结果符合预期。
- V3（行为）：既有回归不变通过：`tests/unit/server/raft.rs` 的 `test_inbound_append_entries_dispatch`、`test_inbound_vote_dispatch`、`test_inbound_install_snapshot_dispatch`；`tests/unit/peer.rs` 的 `test_peer_heartbeat_snapshot_matches_raft_state`、`test_peer_without_leader_rejects_write_and_read_barrier`；`tests/unit/raft.rs` 的 `test_expired_bootstrap`、`test_join_without_leader`。新增真实场景断言：健康运行组的 `core_stop_reason()` 为 `None`，正常 shutdown 后为 `Some(Fatal::Stopped)` → `cargo test --locked -p server`。
- V4（架构/编译）：`RaftStateError::Read` 保留 `#[source] LogStoreError` 的审阅证据；`cargo clippy --locked --workspace --all-targets -- -D warnings`、`cargo +nightly fmt -p server -- --check` 通过。全仓 nightly fmt 受既有 scheduler 格式基线阻断，统一归 TASK-006/AC10 处理。

## Required Evidence

- 修改文件与符号列表（2026-10-21 实施）：
  - `raft/log_store.rs`：新增 `SharedStorage::region_has_state`、`RaftStateError::Read`（保留 `#[source] LogStoreError`）与真实三场景测试；新增 `#[cfg(test)] #[path]` 测试模块声明。
  - `raft.rs`：新增 `RaftGroup::{metrics, client_write_ff, vote, append_entries, install_snapshot, shutdown, core_stop_reason}`、私有类型别名 `ClientWriteReceipt`、`#[cfg(test)] raft_for_test` 与 `RaftStateError` re-export；删除生产 `raft()`；`start_bootstrap/start_join` 改用模块私有字段访问。
  - `peer.rs` 心跳/身份 metrics、`peer/execution.rs` Txn/Advance 提案、`server/raft.rs` 三个复制 RPC 改窄能力。
  - `tests/unit/{peer,raft,server}.rs`、`tests/unit/server/{raft,cluster,snapshot_replication}.rs` 机械迁移 raw 调用；`tests/unit/raft/log_store.rs` 新增；`tests/unit/raft.rs` 新增 `test_core_stop_reason_observes_lifecycle`。
- 执行的命令与结果：
  - V1：`cargo test --locked -p server raft::log_store` 通过，覆盖 fresh=false、append=true、purge-only=true。
  - V2：主模型检索 `server/src` 仅剩 `raft.rs` `#[cfg(test)] raft_for_test` 定义，无 `.raft()` 或生产 `fn raft(`；测试 raw 能力均经 `raft_for_test()`。
  - V3/V4：主模型执行 `cargo test --locked -p server && cargo clippy --locked --workspace --all-targets -- -D warnings && cargo +nightly fmt -p server -- --check`，191 passed/0 failed（4 suites）、clippy 0 warnings、server fmt 通过；源码审阅确认错误 source 与 K10/K13 边界。
- Contract deviation：`shutdown`、`core_stop_reason`、`region_has_state` 及 `RaftStateError` re-export 在 TASK-004/005 接线前暂无生产调用方，临时使用 `expect(dead_code/unused_imports)` 维持 `-D warnings`；后继接线时会因 expectation fulfilled 暴露并必须摘除。
- 与真实代码冲突的上游假设：none。openraft 0.9.25 的 `client_write_ff`、`is_initialized`、`shutdown`、`Fatal::Stopped` 与 metrics Clone 能力均与本机依赖源码核对一致。

## Stop Conditions

- 生产 `raft()` 调用点超出 C3/C4/C5 与 raft 模块内部清单（出现清单外的生产依赖）。
- 直传委托无法表达某生产用法（需暴露 raw RaftNode 才能保持行为）。
- openraft 实际签名与本文核对不一致（如 shutdown/探测语义偏离 K10 记录）。
- 迁移需要触碰 TASK-004/005 边界（route/NodeStorage 入口、bootstrap、公共错误收口）。
