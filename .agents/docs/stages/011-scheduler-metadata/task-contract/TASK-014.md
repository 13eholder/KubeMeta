# Task Contract：实现 Metadata 硬状态提交

## Status

COMPLETED

2026-10-15 前置 TASK-013 COMPLETED（R1 AGREE），经 READY 门禁转 READY。
2026-10-15 B3 主模型验收通过（V1～V5 证据见下）；deviation none。

## Task

- ID：TASK-014
- Source：`.agents/docs/stages/011-scheduler-metadata/tasks/todo.md` 的“TASK-014：实现 Metadata 硬状态提交”
- Result：实现 Scheduler 硬状态的条件计划、同步持久化、完整发布、幂等与 poison 生命周期。

## Authority Sources

- Repository policy：`AGENTS.md`；系统不变量、错误处理和测试规范。
- ADR：ADR-050 D2、D4、D5、D6、D8。
- Spec：Scheduler Spec §9、§10.2、§11、AC-03～AC-05、AC-09、AC-11。
- Depends on：TASK-013 COMPLETED；TASK-012 的模型/FatalState。
- Input Revisions：ADR-050／Spec 当前已接受；生产基线 jj commit `34074a7f2733`。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-014/AC-01 | C1、C2 / P1 | V1 |
| TASK-014/AC-02 | C3 / P2 | V2 |
| TASK-014/AC-03 | C4 / P3 | V3 |
| TASK-014/AC-04 | C2～C4 / P4 | V4、V5 |

## Change Targets

### C1：Metadata 模块和 PublishedMetadata

- File：`scheduler/src/metadata.rs`（拟新增）、`scheduler/src/lib.rs`（修改，声明模块）。
- Type / Structure：Metadata、PublishedMetadata、StoreRegistry、StoreEntry、RegionRuntime、RegionEntry、RegionView 和 claims；这些索引／runtime 类型仅在 metadata.rs 定义，model.rs 不重复定义。
- Function / Method：Spec §10.2 的 `Metadata::open`、`cluster_id`、`member`、`ensure_serving`、`subscribe_fatal`、`is_bootstrapped`、`get_store`、`all_stores`；软状态方法留给 TASK-016。
- Current Behavior：不存在。
- Target Behavior：Metadata 是唯一硬状态提交／内存发布协调者，并代理 FatalState 的 serving 检查与订阅；Config 不存为运行时业务字段；published 只持短同步锁。
- Interface：见 Interfaces 的 C1。

### C2：启动恢复与 allocator 持久化桥

- File：`scheduler/src/metadata.rs`。
- Type / Structure：恢复后的 StoreRegistry、Bootstrap、RegionView、claims。
- Function / Method：`Metadata::open`、`persist_allocator`。
- Current Behavior：不存在。
- Target Behavior：消费 LoadedMetadata 重建并复核全部索引/claim；member 来自当前 canonical advertise_url；`persist_allocator` 在 Metadata.commit 下同步写，失败 poison 且不发布其他状态。
- Interface：见 Interfaces 的 C2。

### C3：PutStore 硬状态切片

- File：`scheduler/src/metadata.rs`。
- Type / Structure：StoreRegistry 双索引、Store claim。
- Function / Method：Spec §10.2 `put_store`、`get_store`、`all_stores`。
- Current Behavior：不存在。
- Target Behavior：不可取消 inner task；新 claim、规范幂等、同 ID 原子换址、跨 client/peer 唯一集合和 client 优先冲突报告；同步写后同一 published 写锁发布记录/claim/双索引。
- Interface：见 Interfaces 的 C3。

### C4：Bootstrap 硬状态切片

- File：`scheduler/src/metadata.rs`。
- Type / Structure：BootstrapRecord、RegionView 静态记录和 Store/Region/Peer claims。
- Function / Method：Spec §10.2 `bootstrap`、`is_bootstrapped`。
- Current Behavior：不存在。
- Target Behavior：验证 Store、issued proof 后的三 ID、固定区间/epoch/单 Peer；唯一同步提交；完整逐字段幂等；发布时 Bootstrap、RegionView、claims 同一线性化点可见。
- Interface：见 Interfaces 的 C4。

### C5：硬状态行为测试

- File：`scheduler/tests/unit/metadata.rs`（拟新增），由 metadata.rs 挂载。
- Type / Structure：真实 MetaStore、真实临时目录和并发任务。
- Function / Method：恢复、PutStore、Bootstrap、poison/cancellation 场景。
- Current Behavior：不存在。
- Target Behavior：测试消费者可见结果与重开磁盘状态；不使用 mock、注入钩子、源码顺序断言或 trivial getter 测试。
- Interface：见 Interfaces 的 C5。

## Preconditions

- TASK-013 的 LoadedMetadata 和提交方法已验收；磁盘布局不由本任务修改。
- TASK-012 的模型字段足以表达 Store/Bootstrap/Region/claims；缺失字段触发 Stop Condition。
- TASK-015 在生产路径提供 issued proof；本任务的 metadata 单元测试可按 Allowed 中唯一例外构造已验证 IssuedId fixture。

## Postconditions

- P1：合法恢复重建唯一内存权威，损坏不会开放服务。
- P2：PutStore 满足幂等、换址、全局 URL 唯一和同步后完整发布。
- P3：Bootstrap 唯一完整记录与静态 Region/claims 同时发布。
- P4：所有硬写不可取消；首次 DB 错误不发布并永久 poison，后续业务停止。

## Owns

- Metadata 硬状态串行化、条件计划、MetaStore 调用、published 完整发布和 poison 决策。

## Does Not Own

- ID 分配算法、心跳/路由软状态、wire 转换、gRPC、Server 生命周期或持久化字节定义。

## Invariants

- 固定锁序 `Allocator.state → Metadata.commit → Metadata.published`；Metadata 不反向获取 allocator 锁。
- published 锁不跨 await；同步写成功前不发布。
- DB 错误结果未知，当前实例不得读盘猜测或继续服务。
- `AGENTS.md`：不得新增代码注释。

## Interfaces

- Consumes：TASK-013 的 MetaStore/LoadedMetadata、TASK-012 模型/FatalState/Config getter。
- Produces：Spec §10.2 的 Metadata 硬状态方法及 fatal 订阅代理。
- C1 Changes：metadata.rs 独占 PublishedMetadata、StoreRegistry/Entry、RegionView/Entry/Runtime；`subscribe_fatal(&self) -> watch::Receiver<bool>` 精确代理内部 FatalState；crate 外无导出。
- C1 Callers：TASK-015～017；TASK-017 用订阅终止空闲流。
- C2 Changes：`Metadata::open(&Config, Arc<FatalState>) -> Result<(Arc<Self>, AllocatorRecord), StartupError>`、`persist_allocator(&self, AllocatorRecord) -> Result<(), Arc<FatalError>>` 精确按 Spec。
- C2 Callers：start、Allocator。
- C3 Changes：put_store 精确签名；get/all 返回 TASK-012 领域记录。
- C3 Callers：TASK-017 service。
- C4 Changes：bootstrap 精确签名；完整记录错误返回 RequestError。
- C4 Callers：TASK-017 service。
- C5 Changes：测试模块，无生产 API。

## Allowed

- 新增 metadata.rs/C5，修改 lib.rs 模块声明。
- 私有条件计划和索引 helper 由执行者决定；不得改变锁／发布／错误合同。
- `scheduler/tests/unit/metadata.rs` 仅可为 Metadata 领域入口测试调用 `IssuedId::new` 构造已验证输入；生产代码仍只有 Allocator 获准构造，测试不得借此绕过 TASK-017 的 wire proof。

## Ask First

- StoreRegistry/RegionView 模型不足以原子发布已接受状态。
- Tokio 取消语义无法用 detached inner task 保证完整提交。
- 需要新持久化 key、错误变体、重试或 recovery fallback。

## Forbidden

- 直接使用 RocksDB 绕过 MetaStore；Allocator 逻辑；心跳／查询；tonic/native 类型。
- 跨 await 持有 published 锁、失败后发布、错误后继续服务。
- mock/failure injection、存储 trait、新增注释。

## Verification

- V1：恢复合法硬状态并核对 stores/bootstrap/regions/claims；损坏输入由 TASK-013 路径拒绝。
- V2：PutStore 新建、幂等、换址、双索引冲突和并发唯一获胜，重开磁盘一致。
- V3：Bootstrap 唯一、完整幂等、任一字段冲突、发布原子性和并发唯一获胜。
- V4：外层 future 取消后 inner commit 完成；DB 错误路径的资源生命周期／来源审查证明不发布和首错 poison。
- V5：锁序、依赖、无 wire/tonic/直接 DB/注释的架构检查。

## Required Evidence

- 修改：新增 `scheduler/src/metadata.rs`（583 行：Metadata、PublishedMetadata、StoreRegistry/Entry、RegionView/Entry/Runtime、StorePlan/BootstrapPlan；`open/persist_allocator/put_store/get_store/all_stores/bootstrap/is_bootstrapped/cluster_id/member/ensure_serving/subscribe_fatal`；私有 `bootstrap_committed/put_store_committed/plan_store/plan_bootstrap/publish_store/publish_bootstrap/join_commit/check_url_availability/restore/checked_meta_id/canonical_url/claim`）；`scheduler/src/lib.rs` 仅 `mod metadata;`；`scheduler/tests/unit/metadata.rs`（998 行，17 tests）。
- V1 通过：恢复三测试——空态首开 allocator (1,1)；重开 stores/bootstrap/regions/claims 全量重建（member 取当次 canonical advertise_url，幂等重试 Ok、跨 claim 拒绝）；cluster mismatch 经 TASK-013 路径拒绝。
- V2 通过：PutStore 新建/幂等/换址/URL 冲突（client 优先）+ 并发 8 任务争同 URL 恰 1 胜者、8 同记录并发全 Ok，重开磁盘一致。
- V3 通过：Bootstrap 唯一提交、完整幂等、字段冲突 AlreadyBootstrapped（携胜者）、非法输入 InvalidArgument 无残留；4 并发不同记录恰 1 胜者，败者 ID 未 claim，重开可幂等重试。
- V4 通过：外层 future 取消后 inner commit 仍完成并发布（真实 commit 锁驻留 + Waker::noop，无 mock/sleep）；poison 后三类硬写均 Fatal 且未发布、首错保留（Arc::ptr_eq）、重开磁盘证明 DB 写未发生；DB 错误分支在任何 publish 前返回；`persist_allocator` 与 `put_store` 并发同锁串行。
- V5 通过：`cargo test --workspace` 134/0（scheduler lib 75=31+27+17，7 次重跑无抖动）、`cargo clippy --workspace --all-targets -- -D warnings` EXIT=0、fmt 通过；grep 零命中 tonic/native/rocksdb 直用/注释；published 锁只在同步函数体；`jj diff --stat` 恰为 Allowed 文件集。
- Contract deviation：none。执行者五项边界内裁定：① Bootstrap 先校验输入前提再比较既有记录（区间/epoch 不符属 InvalidArgument）；② 跨域 ID 复用与 client_url==peer_url 在 metadata 拦截；③ inner Join 失败以既有 `MetaStoreError::Join` poison；④ 同 ID 换址保留既有 heartbeat 统计；⑤ 计划期不可达状态 fail-fast 并由 poison 收束。
- 上游假设冲突：none（测试按 MetaStore 前置先 persist_allocator 再构造 fixture，模拟 TASK-015 真实前置；`IssuedId::new` 仅 C5 例外用于测试 fixture）。

## Stop Conditions

- TASK-013 未完成或持久接口变化。
- 实现需要违反锁序、跨 await published 锁或失败后继续服务。
- Store/Bootstrap/claims 语义需要未决架构选择。
