# Task Contract：实现 Scheduler 配置、模型与错误基础

## Status

COMPLETED

2026-10-15 `SchedulerContractReviewer` 多轮复审最终 AGREE；前置依赖已满足。
2026-10-15 B1 主模型串行验收通过（V1～V5 证据见下）。

## Task

- ID：TASK-012
- Source：`.agents/docs/stages/011-scheduler-metadata/tasks/todo.md` 的“TASK-012：实现 Scheduler 配置、模型与错误基础”
- Result：建立 Scheduler 后续持久化、领域逻辑和 RPC 共用的依赖、配置、模型与错误边界。

## Authority Sources

- Repository policy：`AGENTS.md` 的模块、错误、测试和注释规则；`.agents/docs/conventions/{error-handling,testing,delegation}.md`。
- ADR：ADR-050 D1、D2、D5、D7。
- Spec：Scheduler Spec §4～§7、§9 的类型定义。
- Depends on：TASK-009 已完成；Scheduler crate 当前仅有打印占位入口。
- Input Revisions：用户于 2026-10-15 接受 ADR-050／Spec；生产基线 jj commit `34074a7f2733`。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-012/AC-01 | C1、C2 / P1 | V1、V2 |
| TASK-012/AC-02 | C2 / P2 | V2 |
| TASK-012/AC-03 | C3 / P3 | V3 |
| TASK-012/AC-04 | C4 / P4 | V4、V5 |

## Change Targets

### C1：依赖与模块入口

- File：`Cargo.toml`、`Cargo.lock`、`scheduler/Cargo.toml`、`scheduler/src/lib.rs`（修改）。
- Type / Structure：workspace `url = "2"`；scheduler 依赖 bytes、serde、bincode、tokio、tonic、thiserror、toml、url 及两个 kubemeta crates。
- Function / Method：crate module 声明与基础类型 re-export。
- Current Behavior：Scheduler 只有两个共享 crate 依赖和 `run()` 打印占位。
- Target Behavior：新增 `config`、`error`、`model` 模块；对外只导出 Config/ConfigLoadError/ConfigError/UrlError 及 Spec 要求的公开错误；现有 `run` 在 TASK-018 clean cutover 前保持，不新增替代占位。
- Interface：见 Interfaces 的 C1。

### C2：配置和 CanonicalUrl

- File：`scheduler/src/config.rs`、`scheduler/config/config.toml`、`scheduler/tests/unit/config.rs`（拟新增）。
- Type / Structure：Spec §5 的 `RawConfig`、`Config`、`CanonicalUrl`；Config 字段保持私有；`pub const CONFIG_FILE` 定义在 config.rs。
- Function / Method：`default_id_window`、`Config::load`、`Config::new`、`CanonicalUrl::parse/as_str`，以及 Spec §9 后冻结的五个 `pub(crate)` Config getter。
- Current Behavior：不存在。
- Target Behavior：精确实现平铺 TOML、非零 cluster/window 与 Spec §7 的 URL 解析顺序和 canonical 字节；无 DNS、别名或进程唯一性判断。
- Interface：见 Interfaces 的 C2。

### C3：ID 与领域模型

- File：`scheduler/src/model.rs`、`scheduler/tests/unit/model.rs`（拟新增）。
- Type / Structure：`pub(crate) const SCHEDULER_MEMBER_ID`、ID、IdKind、IssuedId、IdRange、SchedulerMemberRecord、StoreRecord/StoreStats、BootstrapRecord、PeerRecord、RegionEpoch/RegionRecord、PeerProgressRecord、RegionHeartbeat/Route、BootstrapInput、HeartbeatOutcome、ScanQuery/Result；不包含 StoreRegistry、StoreEntry、PublishedMetadata、RegionRuntime、RegionEntry、RegionView。
- Function / Method：`MetaId::try_from/get`、`ClusterId::try_from/get`；StoreId/RegionId/PeerId 的 `From<MetaId>`、`meta_id/get`；`IssuedId::new/meta_id`；`IdRange::first/count`。
- Current Behavior：不存在。
- Target Behavior：上述跨模块记录的 Spec 字段精确使用 `pub(crate)`；ID tuple 字段保持私有；跨 Store/Region/Peer ID 无转换；metadata 私有索引结构明确归 TASK-014，不在 model 定义。
- Interface：见 Interfaces 的 C3。

### C4：错误与 FatalState

- File：`scheduler/src/error.rs`、`scheduler/tests/unit/error.rs`（拟新增）。
- Type / Structure：Spec §6 的 UrlError、ConfigError、ConfigLoadError、MetaStoreError、CorruptState、StartupError、`HardStateOperation { Allocate, PutStore, Bootstrap }`、FatalError、ServeError、RequestError、OperationError、FatalState；初始化失败只走 StartupError，不构造 FatalError。
- Function / Method：`CorruptState::new`；`FatalState::new`、`ensure_serving`、`subscribe`、`error`、`poison`，精确签名见 Interfaces C4。
- Current Behavior：不存在。
- Target Behavior：来源链具名；FatalState 字段私有，只记录首错、原子标记并发送 watch 信号；后续错误返回首错，不覆盖；ServeError 包含用户裁定的 Listen/Serve/Fatal。
- Interface：见 Interfaces 的 C4。

## Preconditions

- TASK-011 与本任务无写路径重叠，可独立实施；后续生产模块尚不存在。
- `url` 2.x、bincode 2.0.1 和 Tokio watch 语义以已记录依赖事实为准。
- 本任务只建立基础，不实现存储、Metadata、Allocator、RPC 或网络。

## Postconditions

- P1：Scheduler crate 具备后续模块所需依赖且基础模块可编译，外部导出面不提前包含 Server/start。
- P2：配置和 URL 的所有接受／拒绝／规范化边界可由行为测试证明。
- P3：领域模型字段与 ID 隔离完整，无 wire/tonic 依赖进入 model。
- P4：错误来源和 FatalState 首错／信号／门禁合同完整，无 anyhow 或测试注入。

## Owns

- Scheduler 依赖、配置、基础模型、错误和 FatalState。

## Does Not Own

- protobuf、MetaStore key/编码、Metadata 业务、Allocator、RPC、socket/server/main 最终切换。

## Invariants

- ADR-050 D1/D5：身份非零、URL canonical 持久化兼容。
- ADR-050 D2：config/model/error 不反向依赖 service/server。
- Spec §6：公开错误保留具名来源，CorruptState 仅启动期。
- 用户网络裁定：ServeError 必须含 Listen(std::io::Error)。
- `AGENTS.md`：不得新增代码注释；现有占位迁移不得改写已有注释。

## Interfaces

- Consumes：标准库、workspace 依赖、后续 TASK-011 生成类型不作为本任务依赖。
- Produces：Config、CanonicalUrl、领域模型和错误/FatalState crate 内接口。
- C1 Changes：新增依赖和模块；`run` 暂留到 TASK-018，不新增 shim。
- C1 Callers：TASK-013～018。
- C2 Changes：config.rs 唯一定义并公开导出 `CONFIG_FILE`；Config/URL 公共签名按 Spec；getter 精确为 `cluster_id() -> ClusterId`、`listen_address() -> SocketAddr`、`advertise_url() -> &CanonicalUrl`、`data_dir() -> &Path`、`id_window() -> NonZeroU64`。
- C2 Callers：MetaStore/Metadata/start/service。
- C3 Changes：model.rs 唯一定义 `pub(crate) SCHEDULER_MEMBER_ID=1`；跨模块领域记录全部字段 `pub(crate)`；ID tuple 字段私有并只提供 C3 所列显式构造／取值方法；IssuedId::new 虽为 crate 内可见，但生产代码仅 Allocator 获准调用。
- C3 Callers：TASK-013～017；Metadata 用 SCHEDULER_MEMBER_ID 构造 member；StoreRegistry/RegionView 私有结构由 TASK-014 定义。
- C4 Changes：`CorruptState::new(detail: impl Into<String>) -> Self`；`FatalState::new() -> Arc<Self>`、`ensure_serving(&self) -> Result<(), Arc<FatalError>>`、`subscribe(&self) -> watch::Receiver<bool>`、`error(&self) -> Option<Arc<FatalError>>`、`poison(&self, HardStateOperation, MetaStoreError) -> Arc<FatalError>`。
- C4 Callers：TASK-013～018；Metadata 在 TASK-014 产出订阅代理。

## Allowed

- 修改 C1；新增 C2～C4 和对应分文件单元测试。
- 仅可提取不跨模块的私有 helper；C2～C4 已列 crate 内接口不得由执行者改名、改变可见性或增加替代访问路径。

## Ask First

- URL crate 行为无法满足 Spec 的显式端口或 canonical 字节要求。
- 下游需要新的 crate 外公共类型、字段或错误变体。
- 基础类型必须依赖 native/tonic、MetaStore 或网络模块。

## Forbidden

- 实现存储、Metadata、Allocator、RPC、Server 或最终 main。
- anyhow、可替换 trait、测试注入、DNS、alias、兼容 shim。
- 新增代码注释，或改写迁移代码已有注释。

## Verification

- V1：C1/P1 → scheduler 基础模块构建和依赖边界检查。
- V2：C2/P2 → Config/TOML/URL 成功和全部拒绝形状行为测试。
- V3：C3/P3 → ID 边界、跨类型不可混用和模型相等／排序测试；不测 trivial getter。
- V4：C4/P4 → FatalState 首错、并发 poison、watch 信号和 ensure_serving 行为测试。
- V5：范围检查 → 无存储/RPC/network、无新增注释、无生产测试钩子。

## Required Evidence

- 修改／新增：根 `Cargo.toml` 增 `url = "2"`（`Cargo.lock` 随之更新）；`scheduler/Cargo.toml` 增 bytes／serde／bincode／tokio／tonic／thiserror／toml／url；`scheduler/src/lib.rs` 声明并导出 config／error／model 公开项；新增 `scheduler/src/{config,model,error}.rs`、`scheduler/config/config.toml`、`scheduler/tests/unit/{config,model,error}.rs`（31 tests）；`run()` 原样保留。
- V1 通过：`cargo build --workspace` EXIT=0；model 无 native/tonic 依赖（源码核对）。
- V2 通过：config 17 tests（TOML 缺项／未知字段／零值／URL 接受与规范化／8 类拒绝形状）。
- V3 通过：model 8 tests（ID 边界、跨类型不可混用、排序、记录相等；不测 trivial getter）。
- V4 通过：error 6 tests（首错保留、并发 poison 同一实例、watch 信号、迟订阅可见、服务门禁）。
- V5 通过：`cargo test --workspace` 90 passed／0 failed；`cargo fmt --all -- --check` 通过（主模型执行 fmt 修正后复验 31/31）；无存储／RPC／网络代码、无生产测试钩子、新增注释为零。
- Contract deviation：none。必要 crate 内新增（未改已列接口名或可见性）：`model::InvalidId`（`try_from` 错误出口）、`IdRange::new`（字段保持私有）、私有 `Config::from_toml` 与 `checked_cluster_id`／`validate_explicit_port`／`raw_authority` helper；三模块顶部暂置 `#![allow(dead_code)]`（冻结接口在本任务无消费者，沿用 `server/src/command.rs` 既有做法，TASK-013～017 接入后移除）。
- 与真实代码冲突的上游假设：Spec §4 布局注释把配置错误归 `config.rs`，与 Contract C4 的 `error.rs` 口径不一致，按 Contract 实施；`UrlError::{MissingHost,ZoneIdNotAllowed}` 在 url 2.5.8 下被 `Url::parse` 先拒绝而不可达，按 Spec 保留为防御分支；`ClusterId` 仅拒绝 0，`u64::MAX` 合法。

## Stop Conditions

- 需要改变 Spec 中公开 Config/错误接口或增加架构类型。
- 需要依赖后续业务模块才能完成基础行为。
- 任何已接受 URL、ID、FatalState 或网络错误语义冲突。
