# Task Contract：实现心跳软状态与 Region 查询

## Status

COMPLETED

2026-10-15 前置 TASK-014 COMPLETED，经 READY 门禁转 READY。
2026-10-15 B4 主模型验收通过（V1～V4 证据见下）；deviation none。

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

- 修改：`scheduler/src/metadata.rs`（+210/−4，删除全为 import 替换）新增五个同步方法 `store_heartbeat/region_heartbeat/get_region/get_region_by_id/scan_regions`（签名与 Spec §10.2 逐字一致）；私有 `RegionView::entry`、`route`、`intersects`、常量 `MAX_SCAN_LIMIT=10_000`；`scheduler/tests/unit/metadata.rs` +566（9 场景测试 + 9 helper，真实 RocksDB fixture）。Contract C1～C3 实列 5 个方法（任务描述"六个"为笔误），全部实现。
- V1 通过：未注册 → StoreNotFound 且不注册；available>capacity → InvalidArgument("available_bytes") 不写入；成功仅同锁替换统计；硬记录/URL/claims/DB 重开值不变。
- V2 通过：九类逐字段拒绝（未知 Region/静态描述/leader∉peers/term=0/watermark<0/compact<0/progress 未知或重复）且 runtime 保持 None；epoch `(2,1)/(1,2)/(2,2)`→EpochMismatch、`(0,0)/(1,0)/(0,1)`→StaleDropped；同 epoch term 回退丢弃、term 提高或同 term 发布；4 线程并发 8 term 终值恒 8 无回退；重开 runtime 清空。
- V3 通过：get_region 空 key 拒绝、start 闭端命中、key==end 与区间两侧未命中；get_region_by_id 未命中携 ID；scan 升序、limit 1..10000/10001 边界、more 仅按相交项、半开边界过滤、start>=end 拒绝、空结果成功；无 heartbeat 时静态路由 leader/term absent。
- V4 通过：软状态重开清空；五方法全同步、无 DB 写、无系统时钟、无 tonic/native、锁域仅 published 短锁不跨 await。
- 主模型串行验证：`cargo test --workspace` 152/0、`cargo clippy --workspace --all-targets -- -D warnings` EXIT=0、fmt 通过；新增注释为零；`jj diff --stat` 恰为 Allowed 两文件。
- Contract deviation：none。执行者裁量（供 R2 复核）：① scan 排序/limit/more 在单 Bootstrap Region 公共路径不可达，测试经模块内可见性注入 2 个附加 Region fixture（同步注入 claims 保持硬状态形态），生产路径不新建 Region；② StoreHeartbeat 未注册与容量非法并存时先报 StoreNotFound（§12.1/§15 枚举顺序），字段名 `available_bytes`；③ "leader store is not registered" 防御分支按 C2 保留（现行不变量下不可达）。
- 上游假设冲突：none。

## Stop Conditions

- TASK-014 未完成或 PublishedMetadata 结构相关变化。
- 需要持久化、新 Region 生命周期或未决调度语义。
- 继续工作需要协议层或后台任务。
