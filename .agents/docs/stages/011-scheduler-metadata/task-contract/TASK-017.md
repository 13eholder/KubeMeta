# Task Contract：实现 Scheduler tonic Service

## Status

COMPLETED

2026-10-15 前置 TASK-011／015／016 COMPLETED，经 READY 门禁转 READY。
2026-10-15 B5 主模型验收通过（V1～V5 证据见下）；deviation none。

## Task

- ID：TASK-017
- Source：`.agents/docs/stages/011-scheduler-metadata/tasks/todo.md` 的“TASK-017：实现 Scheduler tonic Service”
- Result：把已验证领域接口适配为完整 Scheduler tonic service、业务错误信封和有界心跳流。

## Authority Sources

- Repository policy：`AGENTS.md`；API、错误和测试规范。
- ADR：ADR-050 D2、D4、D6、D7。
- Spec：Scheduler Spec §3、§13～§15、AC-03～AC-08、AC-10。
- Depends on：TASK-011、TASK-015、TASK-016 COMPLETED。
- Input Revisions：ADR-050／Spec 当前已接受；生产基线 jj commit `34074a7f2733`。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-017/AC-01 | C1 / P1 | V1 |
| TASK-017/AC-02 | C2 / P2 | V2、V3 |
| TASK-017/AC-03 | C3 / P3 | V4 |
| TASK-017/AC-04 | C2～C4 / P4 | V2～V5 |

## Change Targets

### C1：协议适配函数

- File：`scheduler/src/service.rs`（拟新增）、`scheduler/tests/unit/service.rs`（拟新增）。
- Type / Structure：native 模块别名、领域模型转换，以及 service.rs 唯一定义的 `pub(crate) const MAX_ALLOC_COUNT: u32 = 10_000`。
- Function / Method：Spec §13 的 `request_cluster`、`response_header`、`request_error`、全部 decode/encode 函数。
- Current Behavior：不存在。
- Target Behavior：字段存在性、0/MAX ID、URL、有限区间、issued proof、AllocId count 1..=10000、scan 边界与错误 kind 精确映射；Metadata/Allocator 不感知 tonic/native，Allocator 只接收已校验 NonZeroU32。
- Interface：见 Interfaces 的 C1。

### C2：Scheduler 与 unary RPC

- File：`scheduler/src/service.rs`、`scheduler/src/lib.rs`（修改，声明 service 模块）。
- Type / Structure：`pub struct Scheduler { metadata: Arc<Metadata>, allocator: Arc<Allocator> }`。
- Function / Method：`pub(crate) fn Scheduler::new(metadata: Arc<Metadata>, allocator: Arc<Allocator>) -> Self`；生成 trait 的 11 个 unary 方法。
- Current Behavior：不存在。
- Target Behavior：全部 12 个元数据 RPC 首先 `ensure_serving`；GetMembers 不校验请求 header，其余 RPC 再严格校验 header/cluster；成功和业务失败均 gRPC OK且错误响应不带成功载荷；Fatal/transport 才 Status。
- Interface：见 Interfaces 的 C2。

### C3：RegionHeartbeat 双向流

- File：`scheduler/src/service.rs`、`scheduler/tests/unit/service.rs`。
- Type / Structure：`RegionHeartbeatStream` 精确关联类型、容量 1 mpsc。
- Function / Method：生成 trait `region_heartbeat`。
- Current Behavior：不存在。
- Target Behavior：建立流时先 ensure_serving 并取得 `Metadata::subscribe_fatal`；每个输入流一个任务，以 fatal signal 与输入读取并行 select，空闲流也能立即终止；逐条消息再次 ensure_serving、decode、处理、发送同序一响应；业务错误同样响应；输入错误、客户端关闭或输出关闭终止，无永久任务和无界队列。
- Interface：见 Interfaces 的 C3。

### C4：Tso 明确未实现

- File：`scheduler/src/service.rs`。
- Type / Structure：`TsoStream` 精确关联类型。
- Function / Method：生成 trait `tso`。
- Current Behavior：不存在。
- Target Behavior：立即返回 `Status::unimplemented`，不创建流任务、时间戳状态或兼容 fallback。
- Interface：见 Interfaces 的 C4。

## Preconditions

- TASK-011 生成 trait 和消息形状已固定。
- Metadata/Allocator 的所有业务条件、锁和持久化已由 TASK-014～016 验收。
- 本任务不绑定 socket、不启动 tonic Server。

## Postconditions

- P1：全部 wire/领域转换集中在 service 边界，错误 kind/field 稳定。
- P2：11 个 unary RPC 实现完整，业务错误信封和 poisoned Status 边界一致。
- P3：RegionHeartbeat 保持容量 1 背压、逐输入响应和完整终止条件。
- P4：Tso 仅 UNIMPLEMENTED，无额外能力或未授权行为。

## Owns

- Scheduler tonic trait、协议适配、业务错误编码和单流任务生命周期。

## Does Not Own

- 网络 bind/listen、tonic Server、Config 加载、DB/锁/业务规则、Go 客户端、TSO 实现。

## Invariants

- 业务错误仅 ResponseHeader.error 且 gRPC OK；错误响应无成功载荷。
- 所有元数据 RPC 在入口检查 FatalState；RegionHeartbeat 每消息重查。
- 一流一任务、mpsc 容量 1、无无限队列或 detached 永久任务。
- `AGENTS.md`：不得新增代码注释。

## Interfaces

- Consumes：TASK-011 native API、Metadata（含 ensure_serving/subscribe_fatal）、Allocator 和领域模型。
- Produces：生成 `scheduler_server::Scheduler` trait 的完整实现。
- C1 Changes：service.rs 唯一定义 MAX_ALLOC_COUNT；新增 Spec §13 的内部函数，签名固定；decode_alloc_count 独占 0、>MAX_ALLOC_COUNT wire 校验，ID decode 独占 0/MAX 拒绝。
- C1 Callers：C2/C3。
- C2 Changes：新增 `Scheduler::new(Arc<Metadata>, Arc<Allocator>) -> Self` 和 11 个 unary trait 方法；GetMembers 只豁免 header/cluster，不豁免 fatal 门禁。
- C2 Callers：TASK-018 server。
- C3 Changes：关联类型和方法签名按 Spec §14；fatal receiver 在无输入时也终止流。
- C3 Callers：tonic runtime/client。
- C4 Changes：Tso 关联类型存在但方法总是 UNIMPLEMENTED。

## Allowed

- 新增 service.rs/test，修改 lib.rs 模块声明。
- 私有统一响应构造 helper 可提取；不得移动业务条件到 service。

## Ask First

- 生成 trait 与 Spec §14 签名不一致。
- 业务错误无法用当前 Error.kind 表达。
- 流终止需要新后台 owner、缓冲策略或错误语义。

## Forbidden

- 绑定网络、实现 Server/main、直接访问 MetaStore/published/Allocator state。
- transport Status 表达业务失败；Tso fallback；无界 channel；重试。
- mock 业务层、测试注入、新增注释。

## Verification

- V1：每个 decode/encode 成功与拒绝形状，覆盖 ID 0/MAX、count 0/>10000、错误 field/kind 和无成功载荷。
- V2：11 个 unary RPC 的成功、cluster mismatch、业务失败和 poison Status；GetMembers 无 header 但 poisoned 时仍 UNAVAILABLE。
- V3：GetMembers 单成员/leader 与 Store/Bootstrap/查询映射。
- V4：RegionHeartbeat 多消息同序、业务错误响应、容量 1 背压，以及空闲/活跃流在 fatal、input、output 关闭时终止。
- V5：Tso UNIMPLEMENTED；依赖检查无 socket/DB/业务锁/注释。

## Required Evidence

- trait 方法与 helper：`Scheduler{metadata,allocator}`（`#[derive(Clone)]`，`pub(crate) new`）实现生成 trait 11 个 unary + `region_heartbeat`（`RegionHeartbeatStream=Pin<Box<dyn Stream...>>`，每流一任务、mpsc(1)、同序响应）+ `tso`（立即 UNIMPLEMENTED）；Spec §13 helper 全量（request_cluster/response_header/request_error/decode_*/encode_*）与私有 `run_region_heartbeat/ensure_serving/unavailable/invalid_argument/cluster_id_mismatch/error_header/decode_meta_id/decode_peer_id/decode_url/scheduler_time_unix_ms/encode_epoch/encode_peer/encode_region` 及 11 个错误信封构造；`MAX_ALLOC_COUNT=10_000` 全仓唯一定义于 service.rs。`scheduler/tests/unit/service.rs` 31 tests（真实 RocksDB+Metadata+Allocator fixture，`wait_until` 确定性等待无 sleep）。
- V1 通过：decode/encode/error 11 项测试（ID 0/MAX、count 0/10001/u32::MAX、错误 field/kind 逐字段、错误信封无成功载荷）。
- V2 通过：缺 header 10 RPC→field="header"、cluster mismatch→expected/actual、poisoned 11 RPC（含 GetMembers）→`Code::Unavailable`；成功与 StoreNotFound/AddressOccupied/IdExhausted/AlreadyBootstrapped/available_bytes/limit 业务失败信封全覆盖。
- V3 通过：GetMembers 单成员 id=1+leader_member_id=1；Bootstrap 注册/逐字节幂等/三 ID 冲突；all_stores 升序；静态路由 leader absent→heartbeat 后 leader+term。
- V4 通过：4 条输入（含错误）逐条同序；容量 1 背压（`rx.len()==1` 且第三条未消费，消费后恢复）；fatal（空闲/活跃）、input 关闭、input Err、output 关闭四种终止均以 JoinHandle 完成断言无永久任务。
- V5 通过：Tso UNIMPLEMENTED；grep 无 socket/DB/业务锁/retry/注释；`Cargo.toml` 零 diff；`jj diff --stat` 恰为 Allowed 三文件。主模型复验：`cargo test --workspace` 183/0（scheduler lib 124=93+31）、clippy `-D warnings` EXIT=0、fmt 通过、新增注释为零。
- Contract deviation：none。执行者裁量（供 R2 复核）：① `run_region_heartbeat` 为泛型私有 helper（生产传 `tonic::Streaming`，单测用真实 `mpsc::ReceiverStream` 驱动同一循环；scheduler 无 tonic-prost/http-body dev 依赖且 Cargo.toml 不在 Allowed；transport 层由 TASK-018 真实客户端集成覆盖）。② `EpochMismatch.region_id` 无来源，proto3 缺省 0。③ `decode_scan_bounds` 仅拒 limit==0，>10000 上限由 `Metadata::scan_regions` 独占（不复制业务常量）。
- 上游假设冲突：none。

## Stop Conditions

- TASK-011/015/016 未完成或接口发生相关变化。
- 需要修改 wire schema、业务规则或错误边界。
- 流实现无法在容量 1 和现有 FatalState 下安全终止。
