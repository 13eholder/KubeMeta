# Task Contract：Scheduler TSO 上界与发号核心

## 状态（Status）

COMPLETED

静态验收（2026-10-17）+ 统一验证回填：`cargo test -p scheduler` 全绿；e2e 真实 Tso 流通过。证据索引见 [implementation.md](../verify/implementation.md)。

## 父任务（Task）

- ID：TASK-002。
- Source：[任务列表 TASK-002](../tasks/todo.md#task-002)，修订 1。
- Result：独立 TSO 状态、真实上界持久化与取消安全的全局发号。

## 权威输入（Authority Sources）

阅读顺序：仓库规则 → [ADR-053](../docs/adr/ADR-053-tso-watermark-read-write.md) D02/D03/D07/D09 → [Spec](../spec/tso-integration.md) R01/R02 → [接口输入](../spec/interfaces.md) S1 → C1～C4；`scheduler/src/allocator.rs` 仅参考提交所有权。

版本：ADR 已接受 2026-10-17；Spec 修订 4；接口修订 2；Task 修订 1；Plan 修订 2；设计摘要 `e51c6c1ad1db1f1f605aa26c0c332516bbb7e8a75a572b389b4c88053588ca1f`。前置 TASK-001；TASK-003 消费 S1 的构造与运行接口。

## 验收映射（Acceptance Mapping）

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-002/AC-01 | C1、C2 / P1 | V1 |
| TASK-002/AC-02 | C2、C3 / P2 | V2 |
| TASK-002/AC-03 | C1～C4 / P3 | V3 |

## 变更对象（Change Targets）

### C1：独立持久化记录

- File：`scheduler/src/meta_store.rs`，修改 LoadedMetadata、EntryKey、RawEntries、initialize、load_metadata；新增 TsoRecord、commit_tso 与必要私有编解码。
- 当前：只有 cluster/allocator/bootstrap/store，无 TSO 状态；首次 cluster 与 allocator 同一同步批次写入。
- 目标：S1.1 的独立 TSO key/版本记录，同首开原子批次写 H=1；正常重开读取，缺失/损坏不猜测为空；commit_tso 经共享机制同步写，所有 DB 操作保持 spawn_blocking。ID/Store/Bootstrap 记录不变。
- Interface：S1.1；MetaStore::open 返回类型名不变，LoadedMetadata 新增 tso 字段。

### C2：统一硬状态协调

- File：`scheduler/src/metadata.rs`，修改 Metadata::open；新增 persist_tso、report_tso_task_failure。
- 当前：open 返回 `(Arc<Metadata>, AllocatorRecord)`，persist_allocator 经 commit 锁与 fatal 协调。
- 目标：S1.2 返回独立 TsoRecord；persist_tso 持有相同硬状态协调锁，先 ensure_serving、失败 poison；监督任务失败通过明确出口通知现有 FatalState。
- Interface：S1.2；生产调用方 `scheduler/src/server.rs::start` 由 TASK-003 迁移；本任务迁移 allocator/metadata 镜像测试中的 tuple 解构，service fixture 由 TASK-003 迁移。

### C3：全局 TSO 业务状态

- Files：`scheduler/src/tso.rs`（拟新增）及 `scheduler/src/lib.rs`（新增私有模块声明）。
- 拟新增 TsoAllocator::{new,allocate,peek}、TsoAllocation，签名与字段见 S1.3。
- 目标：只持 C/H 和固定私有窗口步长，全局串行化各流请求；候选值覆盖后才发布；H 足够时不重复写 current；restart C=H。取消不能打断已启动提交的必要收尾，不回收号码；批量只计算端点。
- 不共享 ID 序列，不持有 MetaStore，不引入通用多后端框架；精确锁/私有 helper 由执行者决定。

### C4：fatal 操作类别

- File：`scheduler/src/error.rs`，为 HardStateOperation 新增 Tso。
- 当前：Allocate/PutStore/Bootstrap。
- 目标：复用既有 FatalState、FatalError、MetaStoreError::Join 表达 TSO 提交或任务失败，不新增普通耗尽错误；Task panic 必须在等待方取消后仍能被监督通知。
- Interface：S1.2；现有公开 Error 结构和 source 保留。

## 接口（Interfaces）

S1.1～S1.3 是本任务精确目标；既有 Config::new、id_window、Allocator::{new,allocate}、Store/Bootstrap 业务接口保持。TSO 窗口使用私有常量，不扩公共配置，也不受 ID allocator 的 MAX_ALLOC_COUNT 约束。

Metadata::open 的返回变化由本任务和 TASK-003 分别迁移各自调用方；已知调用点在 server.rs 与 allocator/metadata/service 镜像测试。执行前用 LSP 再核对，发现其他调用点交集成负责人分配，不越界。

## 前置与后置（Preconditions / Postconditions）

- 前置：handler 将传入合法非负 min_revision 和 NonZeroU32；不在业务层重复 wire 模式校验。
- P1：首开三条必要记录同一同步批次，重开不复用窗口余号。
- P2：所有成功/取消/丢响应路径都保持 C≤H 和号码唯一性，非法候选无部分发布。
- P3：超过 i64::MAX 的分配计算时 fail-fast；数据库失败保留原因，任务 panic 不被 detached handle 吞掉。

## 职责（Owns / Does Not Own）

Owns：C1～C4 的 5 个生产文件；`scheduler/tests/unit/meta_store.rs`、`metadata.rs`、`allocator.rs`、`error.rs` 的受影响 fixture/行为；拟新增 `scheduler/tests/unit/tso.rs`。
Does Not Own：service.rs、server.rs、Config、ID allocator 源码、proto、共享 RocksDB crate、Server 数据面。service/server 测试由 TASK-003 拥有。

## 不变量（Invariants）

C/H 采用包含端点；ID allocator 的排他端点不能照搬。真实 I/O 不当作不变量 panic，只有指定算术/内部不变量 fail-fast。计算与提交任务监督均不依赖 RPC waiter 存活；负值不得持久化或发布。

## 权限（Allowed / Ask First / Forbidden）

- Allowed：仅上述写集及其文件内私有 helper；新增镜像测试声明，不新增生产注释。
- Ask First：需要新的公共配置、错误类型、DB CF、跨模块框架或改变 S1。
- Forbidden：每号持久化 current、复用 ID 计数器、饱和成功发号、TSO 缺记录自动迁移、备份回滚纠偏、生产注入钩子。

## 验证（Verification）

编写测试，集成后由负责人执行 `cargo test -p scheduler`/workspace 检查：

- V1：真实临时 RocksDB 首开 H=1、分配扩窗后关闭重开、缺失/非法版本/负上界启动拒绝；不恢复 Store 数据。
- V2：调用真实 allocator 检查跨并发区间、peek 下界抬升、窗口内不改 H、取消后的已分配号不重用；具体断言返回端点与记录值，不断言私有锁布局。
- V3：直接构造合法极值记录验证 MAX peek、超界分配 fail-fast、无非法写入；核对取消安全监督和错误来源，禁止通过故障注入或 mock echo 伪造。

## 必交证据（Required Evidence）

实际新增符号和编码布局、构造调用方迁移清单、S1 符合性、V1～V3 测试位置及最终执行结果；deviation/前提冲突或 none。中途不运行构建/测试/格式化，不提前标完成。

### Required Evidence 回填（2026-10-17）

- 修改符号：TsoRecord/LoadedMetadata.tso/commit_tso（meta_store.rs）、Metadata::open 三元组/persist_tso/report_tso_task_failure（metadata.rs）、HardStateOperation::Tso（error.rs）、TsoAllocator/TsoAllocation/TsoState/TSO_WINDOW 与私有 helper（tso.rs 新增）；测试 meta_store/metadata/allocator 镜像迁移 + tso.rs 新增（端点、peek 下界、窗口、重开、并发、取消不复用、最大批量、i64 边界、panic 监督）。
- V1～V3：`cargo test -p scheduler` 通过（含 16 用例集成二进制）；e2e 真实发号序列观测正确（空库头 1、首号 2、稀疏至 14）。
- Contract deviation：none。上游冲突：none。

## 停止条件（Stop Conditions）

无法沿用既有硬状态协调或需要恢复旧目录/修改外部协议时，停止并报告；不能以普通 IdExhausted 代替批准的 fail-fast。
