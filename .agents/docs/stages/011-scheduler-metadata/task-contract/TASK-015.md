# Task Contract：实现统一 ID Allocator

## Status

COMPLETED

2026-10-15 前置 TASK-014 COMPLETED，经 READY 门禁转 READY。
2026-10-15 B4 主模型验收通过（V1～V4 证据见下）；deviation none。

## Task

- ID：TASK-015
- Source：`.agents/docs/stages/011-scheduler-metadata/tasks/todo.md` 的“TASK-015：实现统一 ID Allocator”
- Result：实现 Store／Region／Peer 共用的持久化批量 ID 序列与 issued proof。

## Authority Sources

- Repository policy：`AGENTS.md`；系统不变量、错误和测试规范。
- ADR：ADR-050 D1、D3、D4。
- Spec：Scheduler Spec §6 的 ID 类型、§9 锁域、§10.3、AC-02、AC-09。
- Depends on：TASK-014 COMPLETED；Metadata::persist_allocator/FatalState 已验收。
- Input Revisions：ADR-050／Spec 当前已接受；生产基线 jj commit `34074a7f2733`。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-015/AC-01 | C1 / P1 | V1 |
| TASK-015/AC-02 | C2 / P2 | V2 |
| TASK-015/AC-03 | C2、C3 / P3 | V2、V3 |
| TASK-015/AC-04 | C4 / P4 | V4 |

## Change Targets

### C1：Allocator 构造和恢复

- File：`scheduler/src/allocator.rs`（拟新增）、`scheduler/src/lib.rs`（修改，声明模块）。
- Type / Structure：Spec §9 的 Allocator、AllocatorState。
- Function / Method：`Allocator::new(metadata, persisted, window) -> Result<Arc<Self>, CorruptState>`。
- Current Behavior：不存在。
- Target Behavior：验证 `1 <= issued_end <= reserved_end`，以 `next=issued_end` 恢复 state，并以 Release/初始化值发布 issued_end；不直接持有 MetaStore。
- Interface：见 Interfaces 的 C1。

### C2：批量 allocate

- File：`scheduler/src/allocator.rs`。
- Type / Structure：IdRange、AllocatorRecord、HardStateOperation::Allocate。
- Function / Method：`Allocator::allocate(self: &Arc<Self>, count: NonZeroU32) -> Result<IdRange, OperationError>`。
- Current Behavior：不存在。
- Target Behavior：输入是已经过 service 边界 1..=10000 校验的 NonZeroU32；不可取消 inner task 持 state guard 贯穿计算、Metadata::persist_allocator 和内存/Atomic 发布；checked end、饱和扩窗、每批 issued_end 同步；ID 0/u64::MAX 永不返回，耗尽 IdExhausted。
- Interface：见 Interfaces 的 C2。

### C3：窗口和并发边界

- File：`scheduler/src/allocator.rs`。
- Type / Structure：state.next/reserved_end、AtomicU64 issued_end。
- Function / Method：allocate 内部计划／发布 helper（私有）。
- Current Behavior：不存在。
- Target Behavior：`reserved_end=max(old,next+saturating(max(window,count)))`；并发调用严格串行且区间不重叠；请求取消只丢响应，不回滚或重复 ID。
- Interface：见 Interfaces 的 C3。

### C4：issued proof

- File：`scheduler/src/allocator.rs`。
- Type / Structure：IssuedId。
- Function / Method：`Allocator::require_issued(&self, id: MetaId) -> Result<IssuedId, RequestError>`。
- Current Behavior：不存在。
- Target Behavior：Acquire 读取 issued_end，只接受有效且 `id < issued_end` 的 MetaId；有效但未发号或仅预留的 ID 映射 InvalidRequest。0/MAX 在 MetaId decode 前已拒绝，不属于本方法输入。
- Interface：见 Interfaces 的 C4。

### C5：Allocator 行为测试

- File：`scheduler/tests/unit/allocator.rs`（拟新增），由 allocator.rs 挂载。
- Type / Structure：真实 Metadata/MetaStore fixture。
- Function / Method：恢复、分配、并发、取消、耗尽、issued proof 场景。
- Current Behavior：不存在。
- Target Behavior：用真实同步存储和重开状态验证；不使用 mock、时序 sleep 或注入钩子。
- Interface：见 Interfaces 的 C5。

## Preconditions

- Metadata::persist_allocator 已保证 commit 串行化、同步写、poison 和来源。
- `count` 的 1..=10000 wire 验证由 TASK-017；allocate 输入已是 NonZeroU32，但仍必须处理算术耗尽。
- 本任务不创建 Store/Region/Peer claim，只证明数值已消费。

## Postconditions

- P1：Allocator 从持久化 issued_end 精确恢复，未消费预留尾部可复用。
- P2：每个成功范围先同步持久化 issued_end，再发布／响应，永不重叠或回绕。
- P3：并发和取消保持唯一性；`Metadata::persist_allocator`／同步硬写错误不发布新前沿且触发 poison。checked-add 耗尽只返回 IdExhausted，不写盘、不发布、不 poison。
- P4：issued proof 只基于 Acquire 已发布前沿，不把 reserved_end 当消费证明。

## Owns

- 统一 ID 序列的状态、窗口、分配、原子前沿和 issued proof。

## Does Not Own

- claims、Store/Bootstrap 条件、MetaStore 直接写、wire count 校验、RPC 错误编码。

## Invariants

- ADR-050 D3：issued_end 与 reserved_end 是排他边界，每批同步推进 issued_end。
- 锁序：Allocator.state → Metadata.commit → Metadata.published；Metadata 不调用 Allocator。
- 仅持久化错误的结果未知并使实例 poison；算术耗尽是确定业务错误，Allocator 不读盘猜测。
- `AGENTS.md`：不得新增代码注释。

## Interfaces

- Consumes：Metadata::persist_allocator、AllocatorRecord、ID/错误类型。
- Produces：Allocator::new/allocate/require_issued。
- C1 Changes：新增私有模块和精确构造签名。
- C1 Callers：TASK-018 start。
- C2 Changes：精确异步签名按 Spec。
- C2 Callers：TASK-017 AllocId。
- C4 Changes：精确同步 proof 签名。
- C4 Callers：TASK-017 PutStore/Bootstrap decode。
- C5 Changes：测试模块，无生产接口。

## Allowed

- 新增 allocator.rs/C5，修改 lib.rs 模块声明。
- 私有算术／commit helper 由执行者决定；不得改变锁、取消或持久化顺序。

## Ask First

- u64 边界、窗口公式或 NonZero 类型无法按 Spec 表达。
- 需要让 Allocator 直接访问 MetaStore/published 或新增持久化记录。
- 测试取消安全需要生产钩子或时间依赖。

## Forbidden

- 直接 DB 写、claim 管理、RPC/native/tonic 依赖、ID 回收或重用。
- 请求取消传播到 inner commit；用 reserved_end 证明已发号。
- mock、failure injection、新增注释。

## Verification

- V1：合法/非法 AllocatorRecord 恢复及重开 next 行为。
- V2：单批、扩窗、跨窗口、边界/耗尽、每批持久 issued_end。
- V3：高并发范围无重叠；取消后重开无重复，允许合法空洞。
- V4：require_issued 对有效但未发号、已发号和仅预留 MetaId 的行为；0/MAX 由 TASK-017 decode 测试覆盖。

## Required Evidence

- 文件与方法：新增 `scheduler/src/allocator.rs`（Allocator{metadata,window,state:Mutex<AllocatorState>,issued_end:AtomicU64}、`new/allocate/require_issued`、私有 `allocate_committed`；锁序 `Allocator.state → Metadata.commit`，写失败不发布，耗尽 IdExhausted 不写盘不 poison）；`scheduler/src/lib.rs` 仅 `mod allocator;`；新增 `scheduler/tests/unit/allocator.rs`（8 tests，真实 Metadata fixture）。
- V1 通过：`{5,12}`+window 4 连续三批 `[5,8)[8,11)[11,14)`、第三批扩窗、重开精确 `{14,15}`；`(0,0)/(0,5)/(5,4)` 拒绝 CorruptState；`{1,MAX}` 可发、`{MAX,MAX}` 立即 IdExhausted。
- V2 通过：每批重开 `issued_end` 精确落地（`{3,11}`→`{6,13}`）；count>window 时 reserved==end、重开扩窗；饱和加法 `{MAX-2,MAX}`→`{MAX,MAX}` 不回绕；耗尽后 IdExhausted 且实例未 poison、重开仍耗尽；预 poison 后 allocate 返回同一 `Arc<FatalError>`（ptr_eq）且前沿不变。
- V3 通过：32 竞争任务（multi_thread）排序后 1..81 严格连续无重叠无空洞、重开 issued_end==81；持锁驻留 + poll_once 确认 Pending 后 drop 外层 future，detached task 仍持久化发布（合法空洞），后续发号不回滚不重复、重开一致。
- V4 通过：`{2,100}` 下已发号 1 可证、未发号 2 与仅预留 99 均 `InvalidArgument{field:"id"}`；发 `[2,5)` 后 1..=4 可证、5 拒绝。
- 主模型串行验证：`cargo test --workspace` 152/0（scheduler lib 93=75+8+10）、`cargo clippy --workspace --all-targets -- -D warnings` EXIT=0（主模型修正 1 处 unused 变量绑定）、fmt 通过；新增注释为零；`jj diff --stat` 恰为 Allowed 文件集。
- Contract deviation：none。执行者裁量（供 R2 复核）：① inner JoinError 因 Metadata 无 FatalState 访问器（metadata.rs 非本任务 Allowed）采用 `resume_unwind` fail-fast；唯一 panic 点位于持久化之前，无"盘已发号、内存未发布"窗口；若需 typed poison 由 TASK-018 增访问器后替换。② `require_issued` 的 InvalidArgument.field 固定 `"id"`。③ 测试等待用 100_000 次 yield 吸收真实写盘延迟。④ 下界校验写 `== 0`。
- 上游假设冲突：none。

## Stop Conditions

- TASK-014 未完成或 Metadata 持久化语义变化。
- 需要改变前沿定义、窗口公式、取消合同或 ID 边界。
- 继续工作需要 claim/RPC/存储直连。
