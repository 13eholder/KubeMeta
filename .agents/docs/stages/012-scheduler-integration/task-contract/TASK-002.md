# Task Contract：Server 配置重构

## Status

COMPLETED

## Task

- ID：TASK-002
- Source：`../tasks/todo.md` 的 TASK-002（Server 配置重构）。
- Result：server 配置面与 S1 冻结语义一致。

## Authority Sources

- Repository policy：`AGENTS.md`（代码不新增注释）；config 只解析原则（Spec Server 合同）。
- ADR：`../docs/adr/ADR-052-cold-start-scheduler-integration.md` D3/D4。
- Spec：`../spec/integration.md` 修订3「Server 合同与 ownership」config 条目；`../tasks/plan.md` 共享冻结语义 S1。
- Depends on：TASK-001（权威文档已迁移）。
- Input Revisions：Spec 修订3；Plan 共享冻结语义 S1（本任务产出方）；scout 符号清单 2026-10-16（`server/src/config.rs:22-99`、`server/src/bin/server.rs:7-36`）。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-002/AC-01 | C1 / P1 | V1 |
| TASK-002/AC-02 | C2 / P1 | V1 |
| TASK-002/AC-04 | C4 / P2 | V2 |

## Change Targets

### C1：配置结构与构造

- File：`server/src/config.rs`（修改）
- Type / Structure：`Config`（增 `scheduler: SchedulerConfig`）；`NetworkConfig`（增 `peer_url: String`）；`SchedulerConfig`（拟新增）；`NodeConfig`（删除 `cluster_id`、`member_id`，保留 `command_timeout_ms`、`admission_permits` 及 serde 默认）
- Function / Method：`Config::new`（签名变化）；`Config::with_heartbeat_intervals`（拟新增）
- Current Behavior：`Config::new(client_listen_address, client_url, data_dir, snap_dir, cluster_id, member_id)`；无 SchedulerConfig。
- Target Behavior：
  - `SchedulerConfig { endpoint: String, store_heartbeat_interval_ms: u64, region_heartbeat_interval_ms: u64 }`，后两项 serde 默认 `10000`/`60000`，全部结构保持 `#[serde(deny_unknown_fields)]`。
  - `Config::new(client_listen_address: SocketAddr, client_url: String, peer_url: String, scheduler_endpoint: String, data_dir: PathBuf, snap_dir: PathBuf) -> Self`（S1）。
  - `Config::with_heartbeat_intervals(store: Duration, region: Duration) -> Self`（消费 builder，覆盖两个毫秒字段）。
  - config 只解析：不新增 URL/scheme/端口校验（属 TASK-004 的 server::start）；`Config::load` 与固定相对路径行为不变（入口经子进程工作目录提供配置，无 --config CLI）。
- Interface：见 Interfaces C1。

### C2：示例配置

- File：`server/config/config.toml`（修改）
- Current Behavior：`[network]` 两项；`[node]` 含 cluster_id=1、member_id=1。
- Target Behavior：`[network]` 增 `peer_url = "http://127.0.0.1:2381"`；新增 `[scheduler] endpoint = "http://127.0.0.1:2380"`；`[node]` 删除 cluster_id/member_id 两行；心跳间隔不写（用默认）。
- Interface：配置键与 C1 结构一一对应。

### C4：配置单元测试

- File：`server/tests/unit/config.rs`（修改；路径按现有 tests/unit 镜像，由 `server/src/config.rs` 的 `#[path]` 纳入 lib 测试）
- Current Behavior：覆盖旧六参数与旧字段。
- Target Behavior：覆盖 serde 默认（10000/60000）、deny_unknown_fields 拒绝、六参数构造、builder 覆盖、from_toml 新结构（含 peer_url/scheduler 节）。
- Interface：不适用。

（原 C3「server 二进制 --config」已撤销，编号不复用：入口改用子进程工作目录与固定相对配置路径，不新增 CLI；bin/server.rs 不在本任务范围。）

## Preconditions

- TASK-001 完成；S1 签名已在 Plan 冻结；scout 核对的现行符号有效。

## Postconditions

- P1：C1/C2 落地，`Config` 不再含 cluster_id/member_id 任何踪迹；S1 成为代码事实。
- P2：C4 用例通过（本任务不运行，由集成波次统一执行；测试代码就位）。

## Owns

- server 配置结构、示例 toml、配置单元测试。

## Does Not Own

- URL/scheme/端口校验与 BootstrapError（TASK-004）；S1 其余消费点迁移：`server/src/node.rs::test_support::configs` 与 node/peer/raft/router 单元测试中的 Config::new、config.node.cluster_id/member_id 读取（归 TASK-003）；tests/unit/service 镜像中的同类读取（归 TASK-005）；`server/tests/server.rs`（归 TASK-007，本任务合入后该文件可能暂不编译，由集成波次收口）；scheduler crate；任何 client/go 文件；`server/src/bin/server.rs`。

## Invariants

- Spec：config 只解析；校验在 server::start。
- `AGENTS.md`：代码不新增注释。
- serde `deny_unknown_fields` 语义不削弱。

## Interfaces

- Consumes：S1（Plan 共享冻结语义）。
- Produces：S1 的代码实现。
- C1 Changes：`Config::new` 旧六参 → 新六参（cluster_id/member_id 出参，peer_url/scheduler_endpoint 入参）；`NodeConfig` 删两字段；新增 `SchedulerConfig`、`with_heartbeat_intervals`。
- C1 Callers：`server/tests/server.rs::server_config`（TASK-007 迁移，本任务不改）；`server/src/node.rs::test_support::configs`（TASK-003 迁移，本任务不改）；node/peer/raft/router 单元测试与 tests/unit/service 镜像中的字段读取（TASK-003/TASK-005 迁移，本任务不改）；`server/tests/unit/config.rs` 用例（本任务 C4 同步）；无生产调用方（生产走 load）。

## Allowed

- 修改 C1～C4 列出文件；函数内部实现、私有 helper 由执行者决定。

## Ask First

- 需要修改 `server/tests/server.rs` 才能编译；需要给 config 增加校验逻辑；需要动 scheduler crate。

## Forbidden

- 在 config 层实现 URL/端口/scheme 校验；保留 cluster_id/member_id 任何兼容别名或 serde alias；新增注释；引入新依赖（toml/serde 现有即可）。

## Verification

- V1：C1/C2 → `cargo test -p server --lib config`（集成波次执行）→ C4 用例全过；grep `cluster_id|member_id` 在 `server/src/config.rs`、`server/config/config.toml` 无命中。
- V2：C4 → 测试符号清单与上述覆盖点一一对应。
- V3：范围 → `jj diff --summary` 仅限 C1、C2、C4 文件。

## Required Evidence

- 修改文件与符号列表
- 测试符号与覆盖点对照
- Contract deviation，或 `none`
- 与真实代码冲突的上游假设，或 `none`
（2026-10-16 验收：S1 六参签名、SchedulerConfig serde 默认 10000/60000、deny_unknown_fields、示例 toml 与 C4 八用例落地；V1 grep `cluster_id|member_id` 在 config.rs/config.toml 零命中；主模型核验写集仅 C1/C2/C4；`cargo fmt --all -- --check` 通过，cargo test 归集成波次统一执行；deviation `none`。附注：`server/tests/unit/server.rs` 旧签名消费已确认归 TASK-004 C4 写集，无 ownership 缺口。）

## Stop Conditions

- S1 与现行调用方冲突无法在允许文件内解决。
- 需要给 Config 增加校验或新依赖。
- scout 符号清单与真实代码不符（报告具体符号差异）。
