# Raft 状态机与快照协同设计审查

**审查日期**：2026-10-20

**审查视角**：当前处于重构阶段。本报告只依据模块划分、所有权归属与执行边界评估设计是否干净，不引用既往裁定与系统不变量文档。

**审查范围**：`server/src/raft/state_machine.rs`、`server/src/raft/snapshot/{builder,file,format,store}.rs`、`server/src/raft/log_store.rs`、`server/src/mvcc/backend/prefix.rs`，以及 OpenRaft 0.9.25 的对应调用链。

**依赖基线**：OpenRaft 0.9.25（workspace 固定 `=0.9.25`，features `storage-v2`、`serde`），`AsyncRuntime = TokioRuntime`，快照载体 `SnapshotData = SnapshotFile`（`server/src/raft.rs:36-38`）。OpenRaft 行为引证以本地 registry 的 openraft-0.9.25 源码逐行核对为准。

## 结论

需要局部重构，不建议推倒重写。顶层分层（StateMachine / SnapshotBuilder / format / file / SnapshotStore / SnapshotManager）基本合理，问题不在 `apply()` 的业务执行逻辑，而集中在三类结构性缺陷：

1. **跨模块缺失依赖**：日志 purge 完全不感知快照持久化进度；
2. **文件生命周期所有权分散**：删除权限分散在句柄 Drop、调用方 `set_keep` 与 Store 接纳判定三处；
3. **阶段化不完整**：不可逆动作（删除旧文件、接纳 current）发生在校验或重建完成之前。

本次审查未修改生产代码。下文区分源码事实与 `[INFERENCE]` 标记的故障推导。

## 一、正确性与协同问题

### 1. P1：purge 不感知快照持久化进度

应用侧事实：

- [`state_machine.rs:247-263`](server/src/raft/state_machine.rs#L247-L263)：安装先异步解码 payload，再进入文件提交；
- [`store.rs:202-208`](server/src/raft/snapshot/store.rs#L202-L208)：`persist()` 按 write → sync file → rename → sync dir 完成，快照才形成持久恢复基线；
- [`log_store.rs:295-316`](server/src/raft/log_store.rs#L295-L316)：`purge()` 删除 `[0, index]` 日志并写入 `last_purged`，同步落盘，全程不查询快照层。

OpenRaft 0.9.25 事实：

- `src/engine/handler/following_handler/mod.rs:321-325`：`install_full_snapshot` 先把安装命令推给状态机 worker，**同一同步段内**随即推进 `purge_upto` 并调用 `purge_log()`；
- `src/engine/command.rs:193`：`Command::PurgeLog` 的等待条件为 `None`；
- `src/core/raft_core.rs:1659-1661`：RaftCore 收到 `PurgeLog` 后直接调用 `log_store.purge()`；
- `src/storage/adapter.rs:164-166`：v2 适配层直转 `purge_logs_upto`，无任何快照保护。

安装（StateMachine worker）与 purge（RaftCore 命令循环）在不同执行体上并行，purge 可以先于安装的持久化完成落盘。

**[INFERENCE] 崩溃窗口**：磁盘已有快照 B，持久 committed 为 C，满足 B<C；收到新快照 S，S>C。若 `purge(S)` 先落盘、进程在正式快照 rename 前崩溃：重启扫描删除 incoming 临时文件，只剩 B 可恢复，而重放 `(B,C]` 所需日志已被删除。此时本地持久状态自相矛盾——快照基线为 B、日志已 purge 到 S——该 Store 无法仅凭本地数据恢复到已提交点 C。具体故障表现（启动失败或依赖 leader 重发快照）取决于 OpenRaft 重启路径，本报告不断言；能确定的是本地恢复基线缺口本身。这不是断言集群数据丢失：多副本下数据仍存在于其他 Store。

**架构定性**：purge 的允许权限完全归 LogStore 所有，快照持久化进度归 SnapshotStore 与状态机 worker 所有，两个模块之间没有建立任何依赖。修复方向是把这个依赖显式化：由快照层暴露"已持久化推进点"（如 `persisted_through() -> Option<LogId>`），`RaftLogStore::purge` 在该点未覆盖目标时拒绝或等待。仅调整 `restore_snapshot()` 的调用位置不能消除 RaftCore 与 worker 之间的窗口。

### 2. P2：重启后同点重建会删除 current——已在适配器层复现

事实链条（均已核对）：

- [`store.rs:65-66`](server/src/raft/snapshot/store.rs#L65-L66)：启动恢复把计数器置为已有文件后缀的最大值；
- [`store.rs:167-170`](server/src/raft/snapshot/store.rs#L167-L170)：`fetch_add()` 返回旧值，重启后第一次分配复用同一后缀，得到与 current 相同的 snapshot_id；
- [`builder.rs:30-32`](server/src/raft/snapshot/builder.rs#L30-L32)：构建时才分配 id；[`store.rs:205`](server/src/raft/snapshot/store.rs#L205)：rename 覆盖同名正式路径；
- [`builder.rs:45-47`](server/src/raft/snapshot/builder.rs#L45-L47)：publish 因同 LogId 判为 `Obsolete`，不执行 `set_keep()`；
- [`file.rs:59-63`](server/src/raft/snapshot/file.rs#L59-L63)：句柄 Drop 时按路径删除文件。

链条：**重开目录 → 同 LogId 重建 → snapshot_id 与 current 相同 → rename 覆盖原路径 → publish 判过时 → 新句柄释放时删除 current**。

使用未修改的生产模块运行，观察到：

```text
rebuilt: id=3-9-1, same_id=true, path_exists=true
after_rebuilt_drop: path_exists=false
```

随后 `get_current_snapshot()` 返回 `No such file or directory (os error 2)`（`open_current` 打开该路径失败）。

**可达性边界**：触发前提是"重启后同 LogId 重建"。当前自动快照策略在 committed 推进后构建，重启后 applied 从快照点重新起步，未找到自动触发同点重建的路径，因此不能表述为"正常重启后的下一次自动快照必坏"。但文件生命周期缺陷是接口本身的问题，与触发频率无关。

修复不能只给计数器 `+1`：

- ID 分配需保证跨重启、跨 producer 唯一。当前 `term-index-local_counter` 也不满足 OpenRaft 对 snapshot_id 的全局唯一约定（openraft `src/raft_types.rs:4-8`）；未证明当前模型下会造成不同快照内容的错误续接，按设计卫生问题处理；
- 未接纳候选的清理权限不应能指向已有 current；
- freshness 判断、正式路径接纳与删除权限应收归 Store 统一管理。

### 3. P2：启动扫描在完整校验之前删除正式文件

- [`store.rs:91-135`](server/src/raft/snapshot/store.rs#L91-L135)：`recover()` 只解码 `SnapshotDataMeta`，校验 Region 与文件名中的 term/index；不检查 records、尾部字节与 CRC；
- [`store.rs:70-79`](server/src/raft/snapshot/store.rs#L70-L79)：`new()` 据此选择 current 并删除其余正式文件；
- 完整解码校验只在 `applied_state()` 恢复路径发生（[`state_machine.rs:111-137`](server/src/raft/state_machine.rs#L111-L137)）。

**[INFERENCE] 当目录保留多个正式候选时**：损坏的是旧文件——被静默删除，启动成功；损坏的是最新文件——先删除有效旧文件，再在完整解码时报错，丢失可回退项。

**架构定性**：不可逆动作（删除）先于完整校验执行，且"部分校验 → 选择 → 清理"三个阶段交织在 `new()` 内。建议所有正式候选先完成统一的完整校验（与安装路径复用同一有效性定义），全部通过后再选择与清理；这不是建议损坏时回退旧快照，而是校验完成前不做不可逆清理。

## 二、执行边界与阶段化

### 4. 全量快照物化发生在状态机串行通道内

[`state_machine.rs:219`](server/src/raft/state_machine.rs#L219) 在 `get_snapshot_builder()` 内执行 `self.mvcc.view().snapshot().records`，进入 [`prefix.rs:52-59`](server/src/mvcc/backend/prefix.rs#L52-L59)，收集全部历史记录并按 `mod_revision` 排序。

OpenRaft `src/core/sm/worker.rs:184-191` 先 `await get_snapshot_builder()` 返回，才 spawn builder 任务；且 `worker_loop` 串行处理 apply、安装等命令（`src/core/sm/worker.rs:101-124`）。OpenRaft 对 builder 的合同（`src/core/sm/worker.rs:170-175`）明确：builder 持有一致视图，重活放后台。当前实现把全量遍历、收集、排序留在了串行段，后台任务只承担编码与文件写入，会阻塞该组后续 apply、安装命令。

这是确定的执行边界问题；未测量具体延迟。

**建议**：`get_snapshot_builder()` 只捕获不可变 MVCC view 与同点元数据，物化、排序、编码一起放入后台任务。`MvccView::view()` 是 COW 结构的 O(1) 克隆（[`mvcc/state_machine.rs:51-53`](server/src/mvcc/state_machine.rs#L51-L53)），基础已经具备，不需要新增快照框架。

### 5. 安装的两阶段缺少回滚：先接纳 current，后重建内存

[`state_machine.rs:259-273`](server/src/raft/state_machine.rs#L259-L273) 先 `store.commit()`（含 persist、publish、删除旧文件），后 `restore_snapshot()`；后者才在 [`state_machine.rs:145`](server/src/raft/state_machine.rs#L145) 重建 MVCC 并发布视图。

需要准确界定问题性质：

- 对 reader 的发布是单次 ArcSwap（`restore_snapshot` 末尾的 `publish()`），未发现 reader 看到半份 MVCC 的路径——**这不是并发问题**；
- 未复现有效 payload 导致重建失败。

真正的缺陷是失败语义：commit 已不可逆（旧文件删除、current 接纳），若其后的重建或发布失败，持久 current 与内存状态分叉且无回滚路径；重建包含分配与索引恢复，被放在不可逆接纳之后进一步拉长分叉窗口。

**建议**：先解码并构造完整候选状态，再提交文件，最后执行无 await、无重建工作的状态替换与发布。注意：此调整与第 1 条正交，它不消除 RaftCore 与 worker 之间的 purge 窗口。

## 三、格式与事实源

### 6. 持久格式没有版本字段

[`format.rs:10-15`](server/src/raft/snapshot/format.rs#L10-L15) 的 `SnapshotDataMeta` 与编码入口（[`format.rs:98-111`](server/src/raft/snapshot/format.rs#L98-L111)）都没有显式格式版本。CRC 只能发现损坏，不能识别格式代际；任何未来格式演进都无法与历史文件区分。持久格式应在头部携带版本，未知版本明确拒绝。

### 7. membership 存在双事实源（设计选择，待裁定）

[`state_machine.rs:23-27`](server/src/raft/state_machine.rs#L23-L27) 的 `AppliedView` 只发布 MVCC、水位与应用点；membership 一侧，readiness 的 `heartbeat_snapshot`（[`peer.rs:151-196`](server/src/peer.rs#L151-L196)）取自 raft metrics（`membership_config`、`current_leader`、`last_log_index`、replication matched），同一函数又从 `AppliedView` 取 watermark（[`peer.rs:193`](server/src/peer.rs#L193)）——同一次快照混用两个事实源，且进度核验只用 index（`matched.map(|log| log.index)`、`metrics.last_log_index`），不是完整 LogId。

当前没有消费者需要 `AppliedView` 携带 membership，直接加上去会扩大接口面。待裁定的选择：要么 membership 进 `AppliedView` 统一发布，要么明确 raft metrics 为 membership 的唯一事实源、`AppliedView` 只承载读路径所需字段。按开放设计记录，不作为缺陷断言。

## 四、经核对可以排除的候选问题

以下候选经调用链核对后排除，不应据此做大重构：

- **正常旧 builder / 新 install 交错不会回退 current**：接受安装要求 `S > committed`（openraft `following_handler/mod.rs:284`），已取得 builder 的构建点 B≤committed，故 B<S；Store 的完整 LogId 单调判断（[`store.rs:278-283`](server/src/raft/snapshot/store.rs#L278-L283)）能拒绝晚到旧 builder。
- **旧 builder 的完成通知不会回退 OpenRaft 内部 snapshot meta**：消费侧有单调更新门禁（openraft `raft_core.rs:1410` → `snapshot_handler/mod.rs:55-62`）。
- **重复、过时 install 在进入应用前被库过滤**（同上两处门禁）。不能把应用中的 `Obsolete → StorageError` 直接认定为"普通重试导致 Fatal"，也不宜简单改成静默成功。
- **惰性恢复位置正确**：`applied_state()` 返回前完成恢复，符合 OpenRaft 启动顺序，无须在每个 `apply()` 中重复恢复。
- `apply()` 的 revision 拒绝、无数据变化时推进水位、Blank/Membership 推进应用点、返回前发布视图，行为正常。
- 不同名文件的 current 打开与清理配合合理；读取句柄 `remove_on_drop=false`（[`store.rs:270`](server/src/raft/snapshot/store.rs#L270)），已打开的 POSIX 句柄不因旧路径 unlink 失效。
- 成功持久化路径的 `sync file → rename → sync dir`（[`store.rs:202-208`](server/src/raft/snapshot/store.rs#L202-L208)）与完整解码路径的 CRC、尾随字节检查（[`format.rs:113-153`](server/src/raft/snapshot/format.rs#L113-L153)）正确。

## 五、模块划分与重构建议

**顶层边界清晰，内部事务所有权不集中。**

| 模块 | 应保持的职责 | 建议调整 |
|---|---|---|
| `StateMachine` | Raft apply、MVCC writer、恢复候选状态、视图发布 | 区分"准备恢复状态"与"替换发布状态"两个阶段 |
| `SnapshotBuilder` | 持有一致构建点并后台构建 | 持有冻结 view，而不是已物化的 records |
| `format` | 持久格式、版本、编解码、完整校验 | 扫描与安装复用同一有效性定义 |
| `file` | 异步流句柄与临时文件 RAII | 收紧删除权限，不用一个布尔值同时表达临时与正式文件所有权 |
| `SnapshotStore` | 文件接纳、current 单调更新、ID 与清理 | 对外提供完整提交操作，隐藏 `publish`/`set_keep` 的手工组合 |
| `SnapshotManager` | Store 生命周期内的 per-Region 注册表 | 当前职责保留 |

目前最值得消除的组合是：

```text
build/commit → publish → 调用方 set_keep → Drop 按路径删除
```

一次提交的正确性分散在多个对象、多个调用方之间；第 2 条的"同点重建删除 current"就是这种所有权分散的直接后果。

**处理顺序**：

1. 建立 purge 对快照持久化进度的依赖；
2. 收拢 Store 的文件接纳、ID 与删除权限；
3. 将全量物化、恢复候选构造移出串行 worker 的同步执行段；
4. 补齐格式版本，裁定 membership 事实源。

不需要新增顶层 snapshot 服务，也不需要改变 `raft → mvcc` 的依赖方向。

## 六、验证边界

- 已运行真实生产模块的孤立复现程序，确认"重开目录后同点重建删除 current"；临时程序及本次专用编译产物已清理。
- OpenRaft 行为引证全部来自本地 registry 的 openraft-0.9.25 源码逐行核对；未运行测试套件，未做故障注入或多节点崩溃实验。
- `[INFERENCE]` 条目为源码时序推导，未做崩溃注入验证。
- 重复创建 SnapshotStore 的测试在审查结束前已改为 `#[should_panic]`（`server/tests/unit/raft/snapshot.rs:80-87`），其原有预期差异已消除，未列为问题。
