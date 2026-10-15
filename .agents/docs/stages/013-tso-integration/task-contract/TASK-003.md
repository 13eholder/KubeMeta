# Task Contract：Tso 流与 Scheduler 服务装配

## 状态（Status）

COMPLETED

静态验收（2026-10-17）+ 统一验证回填：`cargo test -p scheduler` 全绿（含流同序/监督/fatal 收束）；审查点①阻断 1 已修复复验。证据索引见 [implementation.md](../verify/implementation.md)。

## 父任务（Task）

- ID：TASK-003。
- Source：[任务列表 TASK-003](../tasks/todo.md#task-003)，修订 1。
- Result：生产 Tso 双向流真实可用，逐请求语义与 fatal 生命周期闭合。

## 权威输入（Authority Sources）

阅读顺序：仓库规则 → [ADR-053](../docs/adr/ADR-053-tso-watermark-read-write.md) D02/D03/D07/D09 → [Spec](../spec/tso-integration.md) R01/R02/R08 → [接口输入](../spec/interfaces.md) S1 → service/server 与镜像测试。

版本：ADR 已接受 2026-10-17；Spec 修订 4；接口修订 2；Task 修订 1；Plan 修订 2；设计摘要 `e51c6c1ad1db1f1f605aa26c0c332516bbb7e8a75a572b389b4c88053588ca1f`。TASK-002 提供 TsoAllocator、Metadata 新返回与 fatal 通知。

## 验收映射（Acceptance Mapping）

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-003/AC-01 | C1 / P1 | V1 |
| TASK-003/AC-02 | C1、C2 / P2 | V2 |
| TASK-003/AC-03 | C2、C3 / P3 | V3 |

## 变更对象（Change Targets）

### C1：协议适配

- File：`scheduler/src/service.rs`，修改 Scheduler 字段/new、Scheduler trait 的 tso/TsoStream；新增必要私有 decode/encode/流驱动 helper。
- 当前：Scheduler 只有 metadata/allocator；tso 忽略输入并立即 UNIMPLEMENTED。
- 目标：S1.4 注入 TsoAllocator。逐条 ensure_serving、校验 header/cluster/mode/min_revision，调用业务层并同序编码；peek count=0，分配非零 uint32，不套用 MAX_ALLOC_COUNT=10000。错误信封占响应槽位但流可继续。
- Interface：S1.4；既有 proto 与 Tso trait 签名保持，业务计算归 TASK-002。

### C2：流任务与服务监督

- Files：`scheduler/src/service.rs` 的 TSO 流任务生命周期；`scheduler/src/server.rs` 的 Server::serve/start。
- 当前：serve 监听 FatalState；既有 RegionHeartbeat 流是 detached spawn，新 TSO 不能照搬未监督的 panic 路径。
- 目标：TSO 流保持有界输入/输出（默认沿用容量 1 模式），监督任务 panic 并经 Metadata::report_tso_task_failure 通知 fatal。等待方取消后提交任务仍由业务层收尾。保持 fatal→serve失败→shutdown 优先级，不让溢出只结束单流而整个进程继续服务。
- Interface：公开 start(Config)->Result<Server,StartupError>、Server::serve<F>(self,shutdown:F)->Result<(),ServeError> 无变化，复用 S1 通知能力；不重构无关心跳机制。

### C3：构造调用方

- File：`scheduler/src/server.rs::start`，以及 `scheduler/tests/unit/service.rs`、`scheduler/tests/unit/server.rs`。
- 当前：Metadata::open 解构二元组，Scheduler::new 两参数。
- 目标：解构三元组，构造 TsoAllocator 后注入 Scheduler；fixture 同步，不建立 TSO fake。保持先 bind、后元数据打开、最后 listen；Config 公共签名无变化。
- Interface：S1.2/S1.4。

## 接口（Interfaces）

S1 输入由 TASK-002 独占生产者；本任务消费 TsoAllocation、TsoAllocator、report_tso_task_failure，不修改其签名。service 对 native 错误沿用现有业务信封与 fatal 分类策略；具体私有 helper 名称无需固定。proto、Config、Allocator 的公开行为保持。

## 前置与后置（Preconditions / Postconditions）

- 前置：TASK-002 的提交原子性与取消安全成立；非空 Scheduler 缺 TSO 记录拒绝启动。
- P1：逐条请求与响应精确一一对应，模式拒绝不动状态且不使后续合法请求错配。
- P2：fatal 或 panic 不能变成无人监督的静默降级；输出关闭不回滚已发号。
- P3：生产服务真正接线，其他 12 个 RPC 与启动顺序保持。

## 职责（Owns / Does Not Own）

Owns：service.rs、server.rs 及两个镜像测试文件。
Does Not Own：meta_store/metadata/tso/error/lib/config、ID allocator、proto、Server 数据面。生产只经本 crate 模块根出口消费 TSO。

## 不变量（Invariants）

保留双向流字段编号、逐消息 cluster 校验与原生业务信封。发号越界不是参数错误或 IdExhausted。硬写失败经 fatal 返回 transport unavailable，参数错误才是 gRPC OK 业务信封。

## 权限（Allowed / Ask First / Forbidden）

- Allowed：上述四文件；必要私有流 helper 和既有样式的测试。
- Ask First：需要新共享错误接口、修改现有元数据 RPC、扩大 write set。
- Forbidden：全局改造心跳、无界逐请求 spawn、脱离服务生命周期的永久任务、模拟 TSO、修改 schema、生产注释/注入钩子。

## 验证（Verification）

集成后由负责人运行 `cargo test -p scheduler` 和真实服务场景：

- V1：真实流中非法模式/负下界/错误 cluster 后仍可处理合法请求，逐项断言响应信封、端点和计数；跨流区间互斥。
- V2：正常关闭流与输出取消可收束；检查 task panic/fatal 通知连接及预算内终结。数值极值由 TASK-002 单元覆盖，不能为此加入生产故障注入。
- V3：真实 start/serve 的 Tso 可调用，既有元数据套件回归；Config 不扩参数，schema 不改，ID allocator 原限额不被应用到 TSO。

## 必交证据（Required Evidence）

改动符号、构造调用方清单、流/任务监督出口、V1～V3 的测试位置和最终输出；deviation/输入不一致或 none。只提交编译结构不算交付，不中途运行构建/测试/格式化。

### Required Evidence 回填（2026-10-17）

- 修改符号：Scheduler 注入 TsoAllocator、decode_tso_request/TsoRequestMode/tso_response/run_tso_stream/send_tso_status/supervise_tso_task（service.rs）；server.rs::start 三元组解构与注入。测试：test_tso_stream_responses_match_input_order、test_serve_tso_stream、test_tso_stream_fatal_unblocks_backpressured_error 等。
- V1～V3：`cargo test -p scheduler` 通过；e2e 真实 Tso 双向流（peek/分配、同序、模式拒绝）通过。
- Contract deviation：none。上游冲突：none。

## 停止条件（Stop Conditions）

S1 没有提供必要提交或 fatal 出口，或必须改变外部协议才能闭合时报告；不得把业务错误改成断流来绕过关联要求。
