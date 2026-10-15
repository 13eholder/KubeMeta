# Task Contract：scheduler 模块与 Server 启动编排

## Status

COMPLETED

## Task

- ID：TASK-004
- Source：`../tasks/todo.md` 的 TASK-004（scheduler 模块与 Server 启动编排）。
- Result：Server 经真实 Scheduler 完成动态身份装配，首次心跳 ACK 后才 listen，心跳受监督。

## Authority Sources

- Repository policy：`AGENTS.md`（代码不新增注释）；`.agents/docs/architecture/`（TASK-001 迁移后）的两阶段启动、心跳 panic、模块白名单。
- ADR：`../docs/adr/ADR-052-cold-start-scheduler-integration.md` D1/D3。
- Spec：`../spec/integration.md` 修订3「Server 合同与 ownership」全部条目、「运行边界」。
- Depends on：TASK-002（S1 Config）、TASK-003（S2 身份、S3 快照）。
- Input Revisions：Spec 修订3；Plan 共享语义 S1～S3 与两阶段 socket 机制（`scheduler/src/server.rs::reserve` :70）；scout 符号清单 2026-10-16（bootstrap.rs:20-54、server.rs:14-54、bootstrap/node.rs:21、bootstrap/region.rs:14）；proto 字段（scheduler.proto Store/RegionHeartbeat 消息）。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-004/AC-01 | C1, C2 / P1 | V1 |
| TASK-004/AC-02 | C2 / P2 | V2 |
| TASK-004/AC-03 | C2, C3 / P3 | V3 |
| TASK-004/AC-04 | C3 / P4 | V4 |
| TASK-004/AC-05 | C1, C3 / P5 | V5 |

## Change Targets

### C1：scheduler 顶层模块（拟新增）

- File：`server/src/scheduler.rs`（新增）；`server/src/lib.rs`（修改：注册模块）
- Type / Structure：`Client`（tonic SchedulerClient 封装，拟新增）；`Error`（类型化远端失败，拟新增）；`ControlPlaneOperation { Discover, AllocId, PutStore, Bootstrap }`（拟新增）；`StoreHeartbeatInput`、`RegionHeartbeatInput`（协议无关 DTO，拟新增）
- Function / Method：`connect`、`get_members`、`alloc_id`、`put_store`、`bootstrap`、`store_heartbeat`（unary）、`region_heartbeat`（双向流）（均拟新增）
- Current Behavior：不适用（新模块）。
- Target Behavior：
  - 只依赖 kubemeta_proto/tonic/tokio 与自有类型，不依赖 node/peer/raft。
  - 控制面方法带单次 2s deadline；`Error` 区分 Transport、DeadlineExceeded/响应超时、Business（native::Error 信封）、Protocol（响应缺字段/不合法）；可重试分类：连接拒绝、Unavailable、响应超时/DeadlineExceeded、响应前 EOF/reset。
  - 提供按 Spec 预算的重试执行器：总预算 10s、50ms 起步退避；GetMembers/AllocId 超时重试按新申请；PutStore/Bootstrap 复用调用方保存的同一完整请求。
  - `region_heartbeat`：每条输入消费一条响应；每次 StoreHeartbeat 与每个 RegionHeartbeat 输入设 5s ACK deadline，超时取消并重建流；ACK 校验公共信封（header 存在、cluster 匹配、无业务错误）+ RPC 专属（RegionHeartbeat 校验 region_id；StoreHeartbeat 校验 store_state=UP 且时间字段可表示）。
  - DTO 字段按 proto 需要：`StoreHeartbeatInput { store_id, capacity_bytes, available_bytes, replica_count }`；`RegionHeartbeatInput { region_id, peer_id, epoch, leader_id, leader_term, watermark, leader_last_log_index }`（compact_revision 固定 0，progress 由单 voter 推导）。
- Interface：见 Interfaces C1。

### C2：bootstrap 两阶段启动

- File：`server/src/bootstrap.rs`（修改）；`server/src/bootstrap/node.rs`（修改）；`server/src/bootstrap/region.rs`（修改）
- Type / Structure：`BootstrapError`（增变体）；`start`
- Function / Method：`start`、`bind_client_listener`（改两阶段）
- Current Behavior：固定 REGION_ID=1 StoreMeta → bind+listen client → bootstrap_node；`BootstrapError` 五变体。
- Target Behavior：
  - 顺序：校验网络配置（见下）→ `TcpSocket::bind`（不 listen，机制参照 `scheduler/src/server.rs::reserve`）→ GetMembers（取 cluster_id）→ AllocId(1)（store_id）→ PutStore（client_url 经 advertise 规则、peer_url）→ AllocId(2)（region_id、peer_id）→ Bootstrap（完整请求，丢响应同请求重试共 3 次）→ 构造 StoreMeta（动态 ID、RegionMeta::interval 带 peer_id）→ bootstrap_node → 返回 `Server`。
  - advertise 规则：client_listen_address 端口 0 且 client_url 端口也是 0 时，以实际 bind 端口替换 client_url 端口（保留 host/scheme）；否则保持独立通告值。
  - 配置拒绝（`BootstrapError::Network`，具名字段与原因）：peer_url 端口 0；scheduler_endpoint/client_url/peer_url 非 http scheme（含 https）。
  - `BootstrapError::Scheduler { operation: ControlPlaneOperation, source: scheduler::Error }` 保留 operation 与 source。
  - Scheduler 返回 AlreadyBootstrapped（已有 Bootstrap 记录）：违反不变量，`panic!`，不产生错误变体。
  - 删除 REGION_ID 常量与 standalone 装配；`bootstrap_region` 的 create_peer → start → add_peer 顺序不变。
- Interface：见 Interfaces C2。

### C3：Server 心跳监督与 listen 时机

- File：`server/src/server.rs`（修改）
- Type / Structure：`Server`（字段变化）
- Function / Method：`Server::new`、`Server::serve`
- Current Behavior：`Server { client_listener: TcpListener, node }`；serve 直接 `serve_with_incoming_shutdown`。
- Target Behavior：`Server` 持有已 bind 未 listen 的 `TcpSocket`（及 local_addr）、`Arc<NodeStorage>`、scheduler `Client`、心跳配置（间隔 store 10s/region 60s、ACK deadline 5s、重连 1s 退避、上限 5 次）。
  - `serve`：启动 store/region 两个心跳任务（JoinSet），心跳内容经 `NodeStorage::heartbeat_snapshot` 采集并显式转换为 DTO；等待首次 RegionHeartbeat ACK 校验通过后 `listen` 并服务 gRPC；`select!` gRPC、外部 shutdown、任务完成——心跳任务 panic（连续 5 次失败触发）经 JoinSet 观测后 `resume_unwind`；正常关闭先取消两个任务并 await，再释放 Scheduler 连接与 Node。
  - StoreHeartbeat 数据来自 Server/配置层面（容量等），不穿透 Peer/Raft。
- Interface：见 Interfaces C3。

### C4：单元测试

- File：`server/tests/unit/` 下 bootstrap/server/scheduler 镜像文件（修改/新增）
- Target Behavior：覆盖：重试分类与预算、Bootstrap 同请求重试复用 ID、advertise 端口 0 替换与独立端口保持、peer_url 端口 0 与 https 拒绝、ACK 信封校验（公共+专属）、连续失败计数与 panic 触发、关闭顺序。可用进程内真实 Scheduler（scheduler crate lib）或按现有测试基础设施；不引入 mock Scheduler 业务替身。
- Interface：不适用。

### C5：测试依赖声明

- File：`server/Cargo.toml`（修改）
- Current Behavior：`[dev-dependencies]` 无 scheduler。
- Target Behavior：新增 scheduler 的 path dev-dependency（仅测试用途，不进入生产依赖）；其余 manifest 不动。
- Interface：不适用。

## Preconditions

- TASK-002 完成（S1 Config 可用，含心跳间隔字段）；TASK-003 完成（S2/S3 可用）；两阶段 socket 机制已在 Plan 冻结。

## Postconditions

- P1：Server 启动经真实 Scheduler 完成动态身份装配，控制面预算/重试/deadline 符合 Spec。
- P2：配置拒绝、AlreadyBootstrapped panic!、BootstrapError 类型化出口就位。
- P3：首次 RegionHeartbeat ACK 前 client 端口不可连接（未 listen），ACK 后可服务。
- P4：心跳断流 5 次 panic! 且经 serve 传播；正常关闭无遗留任务。
- P5：心跳内容来自 S3 快照显式转换，两条流响应均被消费。

## Owns

- scheduler 模块、bootstrap 启动编排、Server 生命周期与心跳监督、server/Cargo.toml 的 scheduler path dev-dependency 及其单元测试。

## Does Not Own

- Config 结构（TASK-002，只读消费）；RegionMeta/Peer/raft 与快照出口（TASK-003，只读消费）；参数校验收窄（TASK-005）；`server/tests/server.rs` 与 devstart（TASK-007）；scheduler crate。

## Invariants

- invariants（迁移后）：两阶段启动顺序；装配顺序（描述→create_peer→start→add_peer）；StoreMeta 构造完整后才共享；共享后不可变。
- Spec：不重发非同一 Bootstrap 请求；不猜测恢复身份。
- `AGENTS.md`：代码不新增注释；一次性例外允许改写本任务文件中被作废的旧注释（bind_client_listener 的 bind+listen、Server::new 的已监听 listener、bootstrap.rs::start 的固定 Region 1）。

## Interfaces

- Consumes：S1（Config/S1 签名、心跳字段）、S2（RegionMeta::interval 三参）、S3（heartbeat_snapshot）、`kubemeta_proto` Scheduler 服务、scheduler crate 的 AlreadyBootstrapped 信封（经 native::Error kind）。
- Produces：`server::scheduler` 模块 API（C1）；`BootstrapError` 新变体；`Server::new` 新签名。
- C2 Changes：`start(config: Config) -> Result<Server, BootstrapError>` 签名不变、行为重排；`BootstrapError` 增 `Scheduler`、`Network` 变体。
- C2 Callers：`server/src/bin/server.rs`（签名不变，无需修改）；`server/tests/server.rs`（TASK-007 迁移）。
- C3 Changes：`Server::new` 改为接收 TcpSocket/local_addr、node、scheduler client 与心跳配置（精确签名由执行者按 C3 字段定，属新增装配参数而非兼容接口）。
- C3 Callers：`server/src/bootstrap.rs::start`（本任务 C2 同步）；`server/src/bin/server.rs`（serve 调用形式不变）。

## Allowed

- 修改/新增 C1～C5 列出文件；重试执行器、流管理、任务监督的内部实现由执行者决定。

## Ask First

- 需要修改 Config/RegionMeta/Peer/raft 公开接口；需要 proto 变更或新增依赖（tonic/tokio 现有特性外）；需要在 scheduler crate 侧改动才能识别 AlreadyBootstrapped。

## Forbidden

- 重新 AllocId 或改写 Bootstrap 请求内容来"修复"冲突；mock Scheduler 业务行为；隐藏 listen 时机（提前 listen）；穿透 Peer/Raft 取心跳数据；新增注释（例外范围除外）；保留 standalone 装配任何残留路径。

## Verification

- V1：AC-01 → C4 测试：预算内成功序列、超时分级、Bootstrap 同请求 3 次复用相同 ID（进程内真实 Scheduler + 可注入丢响应的传输层或等价手段）。
- V2：AC-02 → C4 测试：peer_url 端口 0、https、AlreadyBootstrapped panic（should_panic）、BootstrapError 变体保留 operation/source。
- V3：AC-03 → C4 测试：serve 启动后在首次 ACK 前连接 client 端口被拒绝，ACK 后接受；端口 0 advertise 替换后 PutStore 记录为实际端口。
- V4：AC-04 → C4 测试：心跳流断开后按 1s 退避重连、5 次 panic 且 serve 观测传播；shutdown 后任务全部结束。
- V5：AC-05 → 代码核查：RegionHeartbeatInput 构造处唯一来源为 heartbeat_snapshot 转换；StoreHeartbeat unary 响应被 await 并通过 ACK 校验；RegionHeartbeat 每条输入执行一次流式 receive 与 ACK 校验。
- V6：范围 → `jj diff --summary` 仅限 C1～C5 文件；server/Cargo.toml 仅在 dev-dependencies 增 scheduler path 行。

## Required Evidence

- 修改文件与符号列表（含 server/Cargo.toml 的实际 diff，仅限 dev-dependencies 增 scheduler path 行）
- 测试符号与覆盖点对照
- Contract deviation，或 `none`
- 与真实代码冲突的上游假设，或 `none`
（2026-10-16 验收：C1～C5 落地。主模型波界修复三处（network_violation 取 config.scheduler.endpoint、代理流 item 解包、oneshot 类型标注）与 TASK-002 fixture 补 [node]；执行者随后修复两处测试不稳定：根因为夹具观测缺口（ACK deadline 取消使代理 `.await` 后的失败计数不可达）与 SchedulerHarness 优雅停机留下 backlog 监听，改为硬停机 + 一元委派逐次新建连接 + serve() TCP 就绪屏障。执行者申报偏离：①RegionHeartbeatInput 增 proto 必需静态字段 store_id/start_key/end_key（取自 StoreMeta，不穿透 Peer/Raft）；②Error 以 Transport/Endpoint 两变体承载传输失败、Business 装箱（clippy result_large_err）；③bootstrap/node.rs、region.rs 实际零改动；④Store 心跳容量数据无配置来源，capacity=available=0、replica_count=Region 数（登记技术债候选）；⑤module-boundaries.md crate 根导出清单需增 SchedulerError/ControlPlaneOperation（归主模型收口）。验证：主模型复跑 `cargo test -p server --lib` 86 通过、`cargo fmt --all -- --check` 与 `cargo clippy -p server --lib -- -D warnings` 零告警；执行者连续 5 次全量 lib 测试全绿；`tests/server.rs` 编译断裂归 TASK-007 计划内。）
（2026-10-16 审查修复轮：I3——server.rs 撤销 `command::KeyRange` import，region_heartbeat_input 改用 node 根出口 `RegionMeta::interval_bounds`（新增于 global_ctx.rs，见 TASK-003 修复扩展记录），server 模块依赖边回到 node/service/scheduler 白名单；M8——`tokio::spawn(shutdown)` 句柄改为 AbortHandle 并在全部退出路径 abort，无残留分离任务。验证：cargo fmt/clippy(-p server --lib) 干净、lib 86 测试×3 全绿。）

## Stop Conditions

- proto/Scheduler 响应无法区分 AlreadyBootstrapped 与其他业务错误（报告具体 kind）。
- tokio TcpSocket 机制无法满足先 bind 后 listen（报告与 scheduler crate 实现的差异）。
- 需要越权修改 TASK-002/003 产出接口。
- scout 符号清单与真实代码不符。
