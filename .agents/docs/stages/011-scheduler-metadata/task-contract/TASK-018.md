# Task Contract：实现 Scheduler 网络运行时与端到端服务

## Status

COMPLETED

2026-10-15 前置 TASK-017 COMPLETED（R2 AGREE），经 READY 门禁转 READY；C5 活文档按用户指令由主模型执行。
2026-10-15 B6 主模型验收通过（V1～V6 证据见下）；deviation none。

## Task

- ID：TASK-018
- Source：`.agents/docs/stages/011-scheduler-metadata/tasks/todo.md` 的“TASK-018：实现 Scheduler 网络运行时与端到端服务”
- Result：装配并运行真实 Scheduler gRPC 服务，落实用户选择的 TcpSocket 两阶段生命周期及端到端验收。

## Authority Sources

- Repository policy：`AGENTS.md`；架构、错误、测试和委派规范。
- ADR：ADR-050 D7～D9。
- Spec：Scheduler Spec §4～§5、§14～§18、AC-01～AC-11。
- Depends on：TASK-017 COMPLETED；TASK-011～016 的接口和证据保持有效。
- Input Revisions：用户明确选择保留 TcpSocket 两阶段并新增 ServeError::Listen；生产基线 jj commit `34074a7f2733`。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-018/AC-01 | C1、C3 / P1 | V1、V2 |
| TASK-018/AC-02 | C2 / P2 | V2、V3 |
| TASK-018/AC-03 | C3 / P3 | V1、V4 |
| TASK-018/AC-04 | C4、C5 / P4 | V3～V6 |

## Change Targets

### C1：TcpSocket 预留与 start 装配

- File：`scheduler/src/server.rs`（拟新增）、`scheduler/src/lib.rs`（修改）。
- Type / Structure：`Server { socket: TcpSocket, local_addr: SocketAddr, scheduler: Scheduler, fatal: Arc<FatalState> }`。
- Function / Method：`pub async fn start(Config) -> Result<Server, StartupError>`；server 私有 socket reserve/helper。
- Current Behavior：Scheduler 只有打印占位。
- Target Behavior：按 listen_address 地址族创建 TcpSocket 并 bind，读取实际地址；bind 成功后才 Metadata::open、Allocator::new、Scheduler 构造；不调用 listen。bind 失败不得创建新 data_dir/DB。
- Interface：见 Interfaces 的 C1。

### C2：Server::serve 生命周期

- File：`scheduler/src/server.rs`、`scheduler/tests/unit/server.rs`（拟新增）。
- Type / Structure：Server 与私有 shutdown cause helper。
- Function / Method：`Server::local_addr`、`Server::serve<F>` 精确签名按 Spec。
- Current Behavior：不存在。
- Target Behavior：serve 首先 `socket.listen(1024)`，I/O 失败为 ServeError::Listen；注册真实 SchedulerServer。serve 收束后先读取 `FatalState::error`，存在则返回首个 Fatal；否则 tonic 返回错误则 Serve；两者均无且外部 shutdown 完成才 Ok。start 成功、serve 前端口不监听；start 不接收 shutdown。
- Interface：见 Interfaces 的 C2。

### C3：crate 出口、配置和薄二进制

- File：`scheduler/src/lib.rs`、`scheduler/src/main.rs`、`scheduler/config/config.toml`（修改／新增配置）。
- Type / Structure：crate 最终模块图和 public exports。
- Function / Method：删除旧 `run`；main 加载 Config、调用 start/serve 和报告完整 source 链。
- Current Behavior：run/main 只打印文本。
- Target Behavior：crate 外只导出 Config、CONFIG_FILE、ConfigError、ConfigLoadError、UrlError、StartupError、ServeError、Server、start；main 不承载业务、重试或 fallback。
- Interface：见 Interfaces 的 C3。

### C4：真实 gRPC 集成

- File：`scheduler/tests/scheduler.rs`（拟新增）、`scheduler/tests/unit/server.rs`。
- Type / Structure：真实临时 RocksDB、真实 tonic client、显式 shutdown。
- Function / Method：Spec 12 个元数据 RPC、RegionHeartbeat stream、Tso。
- Current Behavior：不存在。
- Target Behavior：真实可达路径覆盖 Spec AC-01～AC-11 的 RPC、并发、重启、背压、外部 shutdown 和两阶段网络行为；Listen/Serve/Fatal 及硬写失败以源码、错误来源和资源生命周期证据验收，不使用 mock/注入伪造运行结果。
- Interface：见 Interfaces 的 C4。

### C5：当前架构文档

- File：`.agents/docs/architecture/overview.md` 的分层／运行形态、`module-boundaries.md` 的 Scheduler 白名单与出口、`request-flow.md` 的独立 Scheduler 启动／请求流、`.agents/docs/conventions/error-handling.md` 的 Scheduler startup/serve/fatal 小节（修改）。
- Type / Structure：Scheduler 模块白名单、启动/请求/错误路径。
- Function / Method：不适用。
- Current Behavior：Scheduler 仍描述为未实现或仅设计。
- Target Behavior：只在上述章节记录实际交付能力；明确 Scheduler 两阶段 TcpSocket、listen 非 start、Fatal 生命周期和 Server 接入仍未实现；保留 Server 单阶段 bind+listen 合同，不重写其流程。
- Interface：见 Interfaces 的 C5。

## Preconditions

- TASK-011～017 均 COMPLETED；当前 READY 接口与 Contract 输入版本一致。
- 用户已选择 Scheduler 特有的 bind/listen 两阶段；不得改为 TcpListener 单阶段。
- Server 数据面启动接入和 Go 网络客户端仍不在范围。

## Postconditions

- P1：bind 在任何 Scheduler 持久副作用前完成，start 返回 bound 但未 listen 的 Server。
- P2：serve 对 Listen/Serve/Fatal/外部 shutdown 四类结果明确，流与服务共同终止。
- P3：占位 run 被 clean cutover，公开 crate 和 main 保持薄而完整。
- P4：真实 gRPC/DB 行为证据与 Listen/Serve/Fatal/硬写失败的源码、错误来源和资源生命周期证据合并覆盖 AC-01～AC-11，当前活文档与实然一致。

## Owns

- Scheduler socket、tonic Server、start 装配、serve/shutdown、二进制、端到端集成和当前架构文档。

## Does Not Own

- 领域业务重设计、schema、Server 数据面接入、Go 网络客户端、Scheduler HA、TSO、恢复范围扩张。

## Invariants

- ADR-050 D9：start 只 bind，serve 才 listen；Listen 是具名 ServeError。
- bind 失败无持久副作用；listen 不是 readiness，start 成功也不是 readiness。
- FatalState 关闭所有元数据 RPC/流并返回首错；serve 最终原因固定 Fatal → Serve → 外部 shutdown，start 不处理 shutdown。
- `AGENTS.md`：不得新增代码注释；迁移占位代码时保留其已有注释（当前无注释）。

## Interfaces

- Consumes：Config、Metadata、Allocator、Scheduler service、FatalState。
- Produces：Spec §5 的 start/Server/public errors 和可运行 scheduler binary。
- C1 Changes：`run` 最终删除；新增 start 和 Server 精确字段。
- C1 Callers：main、集成测试、后续部署。
- C2 Changes：新增 local_addr/serve；ServeError 四结果语义固定。
- C2 Callers：main、集成测试。
- C3 Changes：crate public exports clean cutover，无旧 run alias。
- C3 Callers：外部启动者。
- C4/C5 Changes：测试与文档，不新增生产 API。

## Allowed

- 新增/修改 C1～C5；提取私有 socket/shutdown helper。
- 用真实 client/DB 编写确定性集成 fixture；更新活文档当前事实。

## Ask First

- TcpSocket 两阶段无法在不持久化前 bind 或无法表达 Listen 错误。
- 端到端验收要求修改已完成的领域接口或 schema。

## Forbidden

- 改为 TcpListener 单阶段；把 listen 失败塞入 tonic Serve 或 StartupError。
- Go 网络、Server 接入、HA、TSO、调度指令、重试、readiness 伪造。
- mock/failure injection/生产测试钩子、旧 run shim、新增注释。

## Verification

- V1：行为测试覆盖 bind 冲突无 data_dir、IPv4/IPv6/端口 0 local_addr、start 后/serve 前未监听。
- V2：真实 tonic 集成覆盖 listen 成功和外部 shutdown；Listen/Serve/Fatal 的映射、来源链、优先级与收束通过源码／资源生命周期审查，不伪造不可稳定触发的运行结果。
- V3：真实客户端覆盖 12 个元数据 RPC、流背压/终止和 Tso UNIMPLEMENTED。
- V4：重启恢复 cluster/allocator/store/bootstrap，软状态清空，配置 mismatch/损坏拒绝。
- V5：并发 AllocId/PutStore/Bootstrap、幂等、查询和业务错误信封覆盖 Spec AC-01～AC-11；硬写失败按 Spec §17 审查真实可达传播链。
- V6：workspace/Go 生成回归、依赖/导出/指定文档章节/无注释范围检查；不执行实际二进制 smoke。

## Required Evidence

- 修改/新增/删除：新增 `scheduler/src/server.rs`（`Server{socket,local_addr,scheduler,fatal}`、`pub async fn start(Config)`、`Server::local_addr/serve<F>`、私有 `reserve`）；`scheduler/src/lib.rs` 最终模块图与出口（仅 Config、CONFIG_FILE、ConfigError、ConfigLoadError、UrlError、StartupError、ServeError、Server、start），删除 `run` 无 shim；`scheduler/src/main.rs` 重写为 Config::load → start → serve(ctrl_c) + source 链输出；`scheduler/config/config.toml` 既有 5 字段已满足 RawConfig，无内容改动（非 deviation）；新增 `scheduler/tests/unit/server.rs`（8 tests）与 `scheduler/tests/scheduler.rs`（17 个真实 tonic client + 真实临时 RocksDB 集成测试）。
- V1 通过：bind 冲突 → `StartupError::Io(AddrInUse)` 且 data_dir 不存在；IPv4/IPv6/端口 0 取实际地址；start 后 serve 前 connect 被拒且同址重绑被拒；仅 serve 后可连。
- V2 通过：真实 client 两阶段生命周期（serve 前 connect 失败 → serve 后 GetMembers 成功 → 外部 shutdown 返 Ok → 端点释放可重绑）；`test_serve_fatal`（无外部信号仅 poison 即收束 Fatal、首错 `Arc::ptr_eq`）与 `test_serve_fatal_priority`（Fatal 优先于外部 shutdown）；流断开后无遗留任务；Listen/Serve 映射经源码路径审查（不可稳定触发的 I/O 失败不伪造运行结果）。
- V3 通过：12 个元数据 RPC 真实 gRPC 全覆盖（GetMembers/IsBootstrapped/AllocId/PutStore/GetStore/GetAllStores/StoreHeartbeat/Bootstrap/GetRegion/GetRegionById/ScanRegions/RegionHeartbeat 流）；背压 32 条不读后逐条同序送达、term 单调 1..=64；Tso `Code::Unimplemented`。
- V4 通过：重启恢复 cluster/allocator（下一批 first_id=5）/store/bootstrap，静态路由 leader/term 为空、新心跳生效；cluster mismatch → `StartupError::CorruptState` 且目录保持，正确配置可再启动。
- V5 通过：16 并发 AllocId 铺满 `[1,137)` 无重叠无空洞；同 URL 竞争恰一胜者（败者 AddressOccupied 携胜者）；并发 Bootstrap 恰一胜者、完整相同重试幂等；4×64 重叠读 flag=true ⇒ Region 必可见；幂等/换址/信封/limit 边界覆盖 Spec AC-01～AC-11 映射；硬写失败传播链（write_sync→MetaStoreError→poison 不发布→ServeError::Fatal→main source 链）经源码与资源生命周期审查。
- V6 通过（主模型）：`cargo test --workspace` 208/0（scheduler lib 132=124+8、集成 17）、`cargo clippy --workspace --all-targets -- -D warnings` EXIT=0、fmt 通过、`go test ./...` 通过且 generate.sh 再生成零 diff、`jj diff` 恰为 Allowed 代码文件集、新增注释为零；C5 活文档（overview/module-boundaries/request-flow/error-handling 与 api-subset 现状行）由主模型更新；不执行二进制 smoke（按合同）。
- Contract deviation：none。裁量：① config.toml 无需改动（C3 为"按需补配置"）；② AllocId 耗尽在真实 gRPC 下需预置近 `u64::MAX` 前沿，不可由全新目录稳定构造，按合同 §17 由既有单测覆盖。
- 上游假设冲突：none。

## Stop Conditions

- TASK-017 未完成或前序接口相关变化。
- 两阶段网络、Fatal 收束或错误优先级无法按已接受合同实现。
- 需要新增产品能力、兼容路径或修改已完成 schema/业务合同。
