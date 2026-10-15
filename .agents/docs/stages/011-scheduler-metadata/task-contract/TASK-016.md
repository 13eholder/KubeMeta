# Task Contract：实现心跳软状态与 Region 查询

## Status

DRAFT

内容已由 `SchedulerContractReviewer` 最终 AGREE；TASK-014 未完成，保持 DRAFT。

## Task

- ID：TASK-016
- Source：`.agents/docs/stages/011-scheduler-metadata/tasks/todo.md` 的“TASK-016：实现心跳软状态与 Region 查询”
- Result：在 Metadata 已发布硬状态上实现不持久化的 Store/Region 观察与有限区间路由查询。

## Authority Sources

- Repository policy：`AGENTS.md`；系统不变量、错误与测试规范。
- ADR：ADR-050 D4、D6、D8。
- Spec：Scheduler Spec §9 锁域、§10.2 软方法、§12、AC-06、AC-07、AC-11。
- Depends on：TASK-014 COMPLETED；PublishedMetadata/StoreRegistry/RegionView 已验收。
- Input Revisions：ADR-050／Spec 当前已接受；生产基线 jj commit `34074a7f2733`。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-016/AC-01 | C1 / P1 | V1 |
| TASK-016/AC-02 | C2 / P2 | V2 |
| TASK-016/AC-03 | C3 / P3 | V3 |
| TASK-016/AC-04 | C1～C4 / P4 | V1～V4 |

## Change Targets

### C1：StoreHeartbeat 软状态

- File：`scheduler/src/metadata.rs`（修改）、`scheduler/tests/unit/metadata.rs`（修改）。
- Type / Structure：StoreStats、StoreEntry.heartbeat。
- Function / Method：`Metadata::store_heartbeat(&self, StoreId, StoreStats) -> Result<(), RequestError>`。
- Current Behavior：TASK-014 后方法尚未实现。
- Target Behavior：只接受已注册 Store 和 `available<=capacity`；同一 published 写锁更新统计；不注册 Store、不改 URL/claims/Region、不写 DB。
- Interface：见 Interfaces 的 C1。

### C2：RegionHeartbeat 软状态

- File：`scheduler/src/metadata.rs`、`scheduler/tests/unit/metadata.rs`（修改）。
- Type / Structure：RegionHeartbeat、RegionRuntime、PeerProgressRecord、HeartbeatOutcome。
- Function / Method：`Metadata::region_heartbeat`。
- Current Behavior：尚未实现。
- Target Behavior：精确验证 Bootstrap Region、静态描述、leader Store、term、水位、progress；epoch 任一分量提高或一高一低返回 EpochMismatch，两分量均不高且至少一个较低或 epoch 相等但 term 回退返回 StaleDropped；只有 epoch 完全相等且 term 不回退时同锁发布 runtime；不创建 Region 或写 DB。
- Interface：见 Interfaces 的 C2。

### C3：Region 查询和扫描

- File：`scheduler/src/metadata.rs`、`scheduler/tests/unit/metadata.rs`（修改）。
- Type / Structure：RegionView、RegionRoute、ScanQuery、ScanResult。
- Function / Method：`get_region`、`get_region_by_id`、`scan_regions`。
- Current Behavior：尚未实现。
- Target Behavior：有限 `[start,end)` 路由；按 start_key 升序；相交过滤、limit、more、未命中；Bootstrap 后无 heartbeat 仍返回静态 Region 且 leader/term absent。
- Interface：见 Interfaces 的 C3。

### C4：恢复和锁域边界

- File：`scheduler/src/metadata.rs`、`scheduler/tests/unit/metadata.rs`（修改）。
- Type / Structure：PublishedMetadata/RegionView。
- Function / Method：上述同步方法。
- Current Behavior：TASK-014 仅恢复静态记录。
- Target Behavior：所有软操作只持短同步锁、不 await；重开后 runtime/statistics 为空且不会从 DB 重建。
- Interface：见 Interfaces 的 C4。

## Preconditions

- TASK-014 已建立合法静态 stores/bootstrap/regions/claims 和 published 锁。
- wire 解码和 Unix 时间转换属于 TASK-017；本任务接收已验证领域输入。
- 当前只有一个 Bootstrap Region，不设计多 Region 创建或调度。

## Postconditions

- P1：Store heartbeat 只改变对应内存统计。
- P2：Region heartbeat 严格单调更新或明确丢弃旧观察，不改变静态描述。
- P3：三种查询在无/有 runtime 时均返回正确有限区间结果。
- P4：软状态无持久化、副作用越界或跨 await 锁；重启清空。

## Owns

- Metadata 内存软状态、RegionView 查询和扫描行为。

## Does Not Own

- wire/header/时间转换、流任务、硬状态、ID 分配、Region 创建、调度命令或持久化。

## Invariants

- RegionHeartbeat 不创建未知 Region；StoreHeartbeat 不注册 Store。
- published 锁不跨 await；软状态不得改硬字段/claims。
- 恢复只含静态 Region，leader/term/statistics 为空。
- `AGENTS.md`：不得新增代码注释。

## Interfaces

- Consumes：TASK-014 Metadata/PublishedMetadata 和 TASK-012 领域输入。
- Produces：Spec §10.2 的六个同步软状态／查询方法。
- C1/C2/C3 Changes：签名与 Spec 一致；无 crate 外导出。
- Callers：TASK-017 service。

## Allowed

- 修改 C1～C4 两个既有文件；增加私有 RegionView/StoreRegistry helper。
- 扩充 metadata 单元测试的行为场景。

## Ask First

- 单 Bootstrap Region 模型无法满足查询合同。
- 需要 await、持久写、新索引类型或新增业务状态。
- epoch/term 规则存在 Spec 未覆盖的交叉情况。

## Forbidden

- 新建 Region、持久化软状态、更新 URL/claims、下发调度指令。
- tonic/native/系统时钟依赖、后台任务、无界队列。
- 新增代码注释。

## Verification

- V1：Store 不存在、容量非法和成功更新；硬记录/URL/DB 重开值不变。
- V2：Region 描述/leader/progress 拒绝、epoch 交叉、旧 epoch、term 回退和合法更新。
- V3：Get/GetById/Scan 的边界、排序、limit/more、未命中和静态路由。
- V4：重开软状态清空；依赖和锁域审查无 DB/await/wire/注释。

## Required Evidence

- 修改方法、私有 helper 和测试场景列表。
- V1～V4 命令与结果。
- Contract deviation，或 `none`。
- 上游假设冲突，或 `none`。

## Stop Conditions

- TASK-014 未完成或 PublishedMetadata 结构相关变化。
- 需要持久化、新 Region 生命周期或未决调度语义。
- 继续工作需要协议层或后台任务。
