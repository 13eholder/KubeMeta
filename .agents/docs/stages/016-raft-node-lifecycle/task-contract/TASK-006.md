# Task Contract：调用方回归与统一收口

## Status

COMPLETED

## Task

- ID：TASK-006
- Source：`.agents/docs/stages/016-raft-node-lifecycle/tasks/todo.md` TASK-006（AC-01～AC-03）
- Result：全部 tests/fixtures 迁移到 bind/run 生命周期与 stage/register 语义，删除 raw getter、旧入口、双重停止与实现形状断言并保留真实行为断言；同步活文档；执行 V01～V04 统一验证并核对 Spec AC01～AC10 全覆盖。

## Authority Sources

- Repository policy：`AGENTS.md`（硬规则：不新增注释、只处理当前 Stage、文档防腐与链接检查）；`.agents/docs/conventions/testing.md`（测试边界）；`.agents/docs/architecture/invariants.md`（优先于历史表述，冲突以本文为准并修正）
- ADR：`docs/adr/ADR-061-node-storage-lifecycle-router-and-context.md` D2～D9 全量落地核查（尤其 D6 能力出口、D9 raw 能力删除与 `cfg(test)` 例外）
- Spec：`spec/raft-node-lifecycle-and-registry.md` AC01～AC10、§2 排除项（不做注入/mock/冒烟；不新增依赖、DTO、兼容 alias、旧新双入口、生产测试钩子）
- Depends on：TASK-005 COMPLETED（bind/run 唯一公共生命周期、BootstrapError 内部化、lib.rs 六符号导出）
- Input Revisions：ADR-061 已接受（2026-10-21）；Spec v1 已批准（2026-10-21）；todo v2；源码与文档符号均按 2026-10-21 工作区 `KubeMeta.stage16` 核对（行号仅辅助）

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-006/AC-01 | C1、C2、C3 / P1、P2 | V01、V02 |
| TASK-006/AC-02 | C4 / P3 | V04 |
| TASK-006/AC-03 | C5、C6、C7、C8 / P4、P5 | V02、V03、V04、V05 |

## Change Targets

### C1：集成测试迁移到 bind/run

- File：`server/tests/server.rs`（修改）
- Type / Structure：不适用（集成测试）
- Function / Method：`Deployment::{start, launch, shutdown}`（`tests/server.rs:438-499`）、`test_bind_conflict`（:501）、`test_client_addr_ephemeral_port`（:548）、`test_client_address_ephemeral_port_route`（:564）、`test_network_rejections`（:585）等全部用例的装配路径
- Current Behavior：`Deployment::launch` 调用 `start(config)` 后 `tokio::spawn(server.serve(...))`；bind 冲突/网络拒绝断言匹配 `BootstrapError::BindClient/Network`；`Deployment` 持有 `JoinHandle<anyhow::Result<()>>`。
- Target Behavior：装配统一为 `Server::bind(config)` + `server.run(shutdown future)`（`JoinHandle<Result<(), RunError>>`）；bind 冲突与网络拒绝在独立集成测试中只断言 `BindError`、Display/source 链与 AddrInUse/目录不存在等外部事实，不匹配公开变体；业务矩阵、并发写读、范围门禁等既有真实断言全部保留；`anyhow` 不再出现在测试类型中。
- Interface：见 Interfaces 的 C1 条目。

### C2：多节点与 bootstrap/服务 fixtures 迁移

- File：`server/tests/unit/server/cluster.rs`、`server/tests/unit/bootstrap.rs`、`server/tests/unit/bootstrap/test_support.rs`、`server/tests/unit/service/kv.rs`、`server/tests/unit/service/kv/convert.rs`（按需）、`server/tests/unit/server.rs`、`server/tests/unit/peer.rs`（修改）
- Type / Structure：不适用（测试 fixtures；peer.rs 中依赖 `StoreHandle.node` 的类型化 PeerError 与角色 guard 用例属于内部 Node fixture 消费者）
- Function / Method：`serve_three_stores`（`cluster.rs:26-96`）、`stop_three_stores`（`cluster.rs:98-113`，含 raw 双重停止）、`start_three_stores`（`bootstrap.rs:207-252`）、`stop_three_stores`（`bootstrap.rs:254-261`）、`StoreFixture` 与 `bootstrap_node` 调用（`kv.rs:181-215, 610-614`）、`tests/unit/server.rs` 的私有字段访问、`tests/unit/peer.rs:638-678` 的 `StoreHandle.node.txn/range` 消费者
- Current Behavior：fixtures 经 `crate::start` 返回的 `Server` 直接读私有字段（`server.node.store_meta()`、`server.heartbeats = ...` 注入心跳节奏），停止路径混用 raw `raft().shutdown()`、`PeerServer::into_parts` 与 `serve` 收尾；`bootstrap` 单测以 `start` 的副作用（scheduler 视图）断言装配。
- Target Behavior：
  - 服务级多节点 fixtures：每 Store 独立 `Server::bind` + 并发 `run`（各自 shutdown future）；Store 身份与 leader 经 Scheduler 视图/`wait_for_route_leader` 等真实外部观察取得，不再读 `Server` 私有字段；心跳节奏改由 `config.scheduler` 间隔字段驱动，依赖固定 ACK/退避常数的时序注入删除后以顺序/预算断言表达。
  - 内部 Node fixtures：确需直接调用 `NodeStorage::{txn,range}` 验证类型化 PeerError、leader/角色 guard 或节点快照的既有用例，可在同 crate 测试中经 `NodeStorage::new/start/stop/finish_stop` 构造真实节点；不得读取 run 内部状态或恢复生产 getter，组级 raw 观察仅经 `cfg(test)` 入口。
  - 停止统一：服务级 `stop_three_stores`/`Deployment::shutdown` 仅发送 shutdown future 并等待 `run` 完成；内部 Node fixture 依次调用 `NodeStorage::stop` 与 listener 退出后的 `finish_stop`。删除 raw `raft().shutdown()` 双重停止与 `PeerServer` 手工拼装（`snapshot_replication.rs:125-129` 的结构字面量构造）。
  - `kv.rs` fixtures：经 bind+run 或最小真实装配取得 KvStore 服务端，保留既有写读/分页/错误信封断言。
  - `bootstrap.rs` 单测：装配断言改经 `Server::bind`/`run` 的可观察结果与 Scheduler 视图；Initialize/Join/采纳/拒绝/重试等既有真实断言保留。
- Interface：见 Interfaces 的 C2 条目。

### C3：入站复制与快照单测迁移

- File：`server/tests/unit/server/raft.rs`、`server/tests/unit/server/snapshot_replication.rs`（修改）
- Type / Structure：不适用（测试 fixtures）
- Function / Method：`Inbound`（`raft.rs(unit):28-49`，close 经 raw shutdown）、`inbound_node`（:55-112，`create_peer`+手工 `start_bootstrap`）、formation fixtures（:402-449，raw metrics/shutdown 断言）、`Replica::{open, group, close}`（`snapshot_replication.rs:69-167`）
- Current Behavior：fixtures 经 `node.create_peer`/`node.raft_group()`/raw `raft()` 构造与观察；TASK-004 后已按过渡方式迁移。
- Target Behavior：装配改经 `NodeStorage::start(plan)`（未成形复制场景利用 start 失败留驻 stage 的合同行为）与 `NodeStorage::stop/finish_stop`；需要组级 raw 能力的测试先经 `NodeStorage::registered_raft_group_for_test(region_id)` 取得同一已登记 RaftGroup，再调用 TASK-003 的 `raft_for_test()`；身份拒绝、unreachable Region、membership 校验、快照分块传输/恢复/断点续传等真实行为断言全部保留；删除对生产 getter/实现形状（私有字段直读、PeerServer 结构字面量）的断言。
- Interface：见 Interfaces 的 C3 条目。

### C4：活文档同步与旧叙述清理（主模型执行，不委派代码 sub agent）

- File：`.agents/docs/architecture/overview.md`、`.agents/docs/architecture/module-boundaries.md`、`.agents/docs/architecture/request-flow.md`、`.agents/docs/conventions/error-handling.md`、`.agents/docs/domain/openraft.md`（修改）
- Type / Structure：不适用（活文档章节）
- Function / Method：不适用
- Current Behavior：叙述仍描述双注册表、`create_peer/add_peer` 分步、`bootstrap::start`+`Server::serve` 生命周期、crate 根旧导出清单、`bootstrap/region.rs` 布局、"已有业务状态不用于重启恢复"等与 ADR-061/不变量冲突或过时的表述。
- Target Behavior：
  - `overview.md`：分层图中 node 行（"两类注册表"→Router 单表 stage/register 两阶段）与 `node::router` 行、横向职责段（bootstrap/server 的 bind/run 描述）、文件布局（`node/global_ctx.rs`→`context.rs`、新增 `tasks.rs`、`bootstrap/region.rs` 删除、bootstrap 只构造）、运行形态段对齐 `region_has_state` 分流与重启恢复前提（修正 `overview.md:59` 与 invariants 适用范围的冲突表述）。
  - `module-boundaries.md`：核心规则的 crate 根导出清单（:9）改为六符号；白名单表 bootstrap/server/node/peer 行按新职责改写（bootstrap 只构造资源与计划、server bind/run 监督、node 持 TaskSet 与 start/stop、peer 无 node 依赖）；`node/global_ctx` 段（:31）、启动编排版（:33）、Router 段（:37，补 stage/register 与 ready 视图）、`create_peer/add_peer` 分步段（:41）改写为新生命周期；「错误的统一暴露」的启动错误句（:130）改为 bind/run 与 BindError/RunError。
  - `request-flow.md`：启动装配顺序图与文字（:5-37）改为 bind→run→装配→listener→stage 全部→逐组 start/register→心跳→client 门禁，plan 分流写入；「复制入站注册表持有组句柄」句（:31）改为 Router 复制视图；每组 deadline 段（:35）改为每组独立绝对期限；失败路径段（:37）对齐统一收尾；心跳与监督段（:39-49）补 store 心跳 tick 的组故障检查与统一停止顺序；「失败与退出语义」段（:161-165）对齐 RunError 与重启恢复前提（清理与 invariants 冲突的旧目录恢复表述）。
  - `error-handling.md`：「进程级」段对齐 bind/run 分层与 BindError/RunError 不透明出口；anyhow 仅 bin 的表述保持。
  - `openraft.md`：「项目对照」段（:221-224）更新启动编排路径与行为入口表述，记录生产 raw getter 删除、`cfg(test)` 例外与窄接口事实。
  - 遵循 AGENTS.md 文档防腐规则：不引用 stages 路径/编号、无信息黑洞句、正本唯一、头部只留纯日期。
- Interface：见 Interfaces 的 C4 条目。

### C5：统一验证与 Spec 覆盖核对（主模型执行与回填证据）

- File：不适用（验证执行与证据汇总；如 `tasks/todo.md` 证据引用由主会话回填，本任务不修改共享 todo）
- Type / Structure：不适用
- Function / Method：不适用
- Current Behavior：V01～V04 未执行；Spec AC01～AC10 无统一证据核对。
- Target Behavior：执行 V01～V04（见 Verification）并产出真实输出记录；按 Spec AC01～AC10 逐条核对证据落点（源码符号、依赖检查、测试符号与命令输出），缺口回补后才视为完成。
- Interface：见 Interfaces 的 C5 条目。

### C6：全仓 nightly fmt 基线收口

- File：`scheduler/src/allocator.rs`、`scheduler/src/meta_store.rs`、`scheduler/src/metadata.rs`、`scheduler/src/topology.rs`、`scheduler/tests/unit/allocator.rs`、`scheduler/tests/unit/config.rs`、`scheduler/tests/unit/meta_store.rs`、`scheduler/tests/unit/metadata.rs`、`scheduler/tests/unit/service.rs`、`scheduler/tests/scheduler.rs`（仅格式修改）
- Type / Structure / Function：不适用（rustfmt 格式同步）
- Current Behavior：Stage 16 实施前基线执行 `cargo +nightly fmt --all -- --check` 已在上述 scheduler 文件报格式差异；TASK-001 仅同步了 server 包格式。
- Target Behavior：按项目 `rustfmt.toml` 执行全仓 nightly 格式化，上述文件只发生 rustfmt 格式差异（换行、导入排序、空行、尾逗号），不改标识符、控制流、字符串内容、断言或注释语义；V03 的全仓 fmt 检查通过。
- Interface：不适用（格式-only，无 API/行为变化）。

### C7：移除 server 未使用 anyhow 依赖

- File：`server/Cargo.toml`、`Cargo.lock`（修改）
- Type / Structure / Function：不适用（依赖清单）
- Current Behavior：生产与测试代码均已无 `anyhow` 引用，但 `server/Cargo.toml` 仍声明 `anyhow.workspace = true`，Cargo.lock 保留对应边。
- Target Behavior：删除 server 的未使用 anyhow 依赖并同步 lockfile；`server/**` 与 manifest 均无 anyhow，公共行为与错误类型不变。
- Interface：不适用（无 API/行为变化）。

### C8：统一实现审查补救（主模型批准）

- File：`server/src/peer/execution.rs`、`server/src/server.rs`、`server/tests/unit/peer.rs`、`server/tests/unit/server.rs`、`server/tests/unit/bootstrap.rs`（修改）
- Type / Structure：`AdmissionGate`、`RunFailure::Cleanup`、相关测试
- Function / Method：`AdmissionGate::{begin_admission, reenter_waiting}`、`finalize_stop`、`run_failure_with_cleanup`、`test_restart_with_persistent_state_joins_and_restores_the_watermark`
- Current Behavior：统一 review 发现 close 与接纳状态转换无共同临界区、PeerServer JoinHandle 可能被二次 await、首要/收尾错误来源未完整进入公开报告、持久重启缺首次读前水位断言。
- Target Behavior：close 与写接纳/重入在同一同步门禁临界区线性化；已消费 peer handle 不再等待；RunError 公开 Display 同时保留 primary 与 cleanup 来源链；真实持久目录重启在首次业务读前断言恢复 watermark。公共 API 与生命周期合同不变。
- Interface：`RunError` 类型与不透明出口不变；Display 对 Cleanup 追加 cleanup source 链。

## Preconditions

- TASK-001～TASK-005 全部 COMPLETED：context/TaskSet/窄接口、Router 单表、NodeStorage/Peer 生命周期、bind/run 唯一公共生命周期与六符号导出均已落地。
- `invariants.md` 现行版本（2026-10-21，含重启恢复前提）为文档冲突裁定依据。

## Postconditions

- P1：`server/tests/**` 全部经 bind/run、`NodeStorage::start/stop`、stage/register 或 `cfg(test)` 入口装配；无 `create_peer/add_peer/raft_group()/bootstrap::start/Server::serve` 残留引用（引用 C1/C2/C3）。
- P2：raw getter、旧入口、双重停止与实现形状断言（私有字段直读、PeerServer 结构字面量）清零；真实写读/取消/复制/快照/恢复断言保留且通过（引用 C1/C2/C3）。
- P3：五份活文档与 ADR-061/Spec/不变量一致，恢复语义等冲突旧叙述已清理（引用 C4）。
- P4：V01～V04 全部真实执行并留证；`cargo test --locked -p server`、fmt/clippy/workspace tests 通过；C6 的 scheduler 格式基线收口后全仓 nightly fmt 通过；C8 的统一审查补救经 reviewer 最终 AGREE（引用 C5/C6/C8）。
- P5：Spec AC01～AC10 每条 AC 有可定位的真实验证证据；C8 补齐 AC07/AC08 的并发与错误报告证据、AC03 的持久重启接线证据（引用 C5/C8）。

## Owns

- task sub agent：`server/tests/**` 的 C1～C3 系统性迁移与断言形态清理、C6 所列 scheduler 文件的 rustfmt 格式-only 收口、C7 未使用 anyhow 依赖删除，以及主模型批准后的 C8 审查补救实现。
- 主模型：C4 五份活文档同步、C5 统一验证/Spec 覆盖核对、C8 补救批准与复核、Contract/Stage/todo 证据回填与最终验收。

## Does Not Own

- 生产代码语义变更（本任务默认不改生产代码；C6 格式-only、C7 依赖清理与主模型批准的 C8 审查补救除外，其他语义改动仍触发 Ask First）。
- Spec/ADR/todo/STAGE 等共享产物的修改（证据引用由主会话回填）。
- 新测试能力、新依赖、故障注入、mock、冒烟测试。

## Invariants

- `AGENTS.md` 文档防腐与硬规则：唯一正本、不引用 stages、链接与索引检查当次执行、不新增注释。
- `invariants.md`：优先于其他架构文档与现有测试的冲突表述；发现冲突修正文档/测试，不反向修改不变量。
- ADR-061 D6/D9：crate 根最小导出；生产无 raw OpenRaft 能力，`cfg(test)` 测试入口不得被生产调用方使用。
- Spec §2：不新增依赖、DTO、兼容 alias、旧新双入口、生产测试钩子、注释、注入/mock/冒烟。

## Interfaces

- Consumes：TASK-005 的 `Server::{bind, run}`/`BindError`/`RunError`；TASK-004 的 `NodeStorage::{start, stop, finish_stop}`、stage/register 语义；TASK-003 的 `cfg(test)` raw 测试入口。
- Produces：迁移后的测试套件、同步后的五份活文档、V01～V04 与 Spec AC01～AC10 证据记录。
- C1 Changes：无生产接口变化；测试装配面从 `start/serve` 切换到 `bind/run`。
- C2 Changes：无生产接口变化；fixtures 公共形态（`serve_three_stores` 等返回值）按新生命周期重排，仅供测试消费。
- C3 Changes：无生产接口变化。
- C4 Changes：文档正文与图表更新；不改变文档间链接结构以外的正本归属。
- C5 Changes：不适用。C8 Changes：`RunError` 公开类型与不透明出口不变，Cleanup 场景 Display 追加 cleanup 来源链；其余为内部线性化/收尾实现与测试。
- C1 Callers：无生产调用方；`tests/server.rs` 内部。
- C2 Callers：`tests/unit/{server,bootstrap,service}/**` 内部消费 fixtures 的用例。
- C3 Callers：`tests/unit/server/raft.rs` 与 `snapshot_replication.rs` 内部。
- C4 Callers：全部经 `AGENTS.md` 知识库地图消费这些文档的后续工作。

## Allowed
- task sub agent 编辑 C1～C3 列出的测试文件；fixture 重排、helper 提取与断言改写由执行者决定，但不得降低真实行为覆盖。C4 活文档与共享证据文档仅由主模型编辑。
- 编辑 C6 所列 scheduler 文件（仅 rustfmt 差异）、C7 所列 `server/Cargo.toml`/`Cargo.lock`（仅删除未使用 anyhow 依赖），以及主模型批准后的 C8 所列审查补救文件。
- task sub agent 可运行 V01～V03 佐证实现迁移；C5 的最终 V01～V05、证据回填与 Stage 验收由主模型执行。

## Ask First

- 迁移中确需修改生产代码（含 `cfg(test)` 块）才能保住测试覆盖时。
- 某条既有测试在新生命周期下无法以真实行为表达等价断言、面临删除时。
- 活文档需要叙述 Spec/ADR 未覆盖的新行为时。
- 心跳固定常数导致测试不可行、需要调整常数或新增配置时。

## Forbidden

- 新增生产测试钩子、注入、mock、模拟集群、冒烟测试或新依赖。
- 删除真实写读/取消/复制/快照/恢复等行为断言而仅保留编译通过。
- 修改生产代码语义、Spec/ADR/todo/STAGE 或其他 Stage 文档。
- 以历史通过记录冒充本次链接/索引检查结果；在未执行验证的情况下声称通过。

## Verification

- V01：残留检查 → `grep`/LSP 核对：`server/**` 无 `create_peer|add_peer|\.raft_group\(|bootstrap::start|Server::serve`（公共引用）；生产代码无 `.raft()` 调用且不存在生产 `fn raft(` getter（仅允许 `#[cfg(test)]` 的 `raft_for_test`）；peer 无 node 依赖；server 代码与 manifest 无 anyhow 直接依赖；`lib.rs` 导出面恰为六符号 → 结果全部为零残留/符合预期。
- V02：行为回归 → `cargo test --locked -p server` 全部通过；真实写读/取消/复制/快照/恢复、服务级多节点并发 run、内部 Node fixture、bind 冲突、拓扑分流、统一停止路径均有通过输出。
- V03：工作区门禁 → `cargo +nightly fmt --all -- --check`、`cargo clippy --locked --workspace --all-targets -- -D warnings`、`cargo test --locked --workspace` 全部通过。
- V04：文档合规 → 五份活文档与 ADR-061/Spec/不变量逐节核对无冲突叙述（含恢复语义）；执行当次链接与索引检查（`.agents/docs` 内链接有效、`stages/INDEX.md` 与各正本索引一致）。
- V05：Spec 覆盖 → AC01（context 边界）、AC02（Router 单表）、AC03（Server/bootstrap）、AC04（NodeStorage start/stop）、AC05（Peer 生命周期）、AC06（身份门禁）、AC07（执行与任务语义）、AC08（停止/健康/错误）、AC09（能力出口）、AC10（范围保持与最终验证）逐条列出证据落点（符号/测试/命令输出），无缺口。

## Required Evidence

- 修改文件与符号列表（2026-10-22 实施）：
  - C1～C3：`server/tests/server.rs` 核对为 bind/run 最终形态；重写/迁移 `tests/unit/server/cluster.rs`、`tests/unit/server.rs`、`tests/unit/peer.rs`、`tests/unit/server/raft.rs`、`tests/unit/server/snapshot_replication.rs`；`tests/unit/service.rs` 适配 fixture 签名。新增服务级 `Serving::stop`、内部 `NodeCluster`/`formed_nodes`、真实 leader/route helper，删除私有字段与 PeerServer 结构字面量断言。
  - C6：10 个 scheduler 文件仅 rustfmt 格式差异；格式化前后非空白 token 多重集一致。
  - C7：删除 `server/Cargo.toml` 的 anyhow 直接依赖与 `Cargo.lock` 中 server→anyhow 边。
  - C8：`AdmissionGate` 改同步 Mutex 并新增 `begin_admission/reenter_waiting`；run 记录 peer handle 消费状态；`RunFailure::Cleanup` 与公开 Display cleanup source 链；新增持久重启 watermark 回归。
  - C4：主模型同步 overview/module-boundaries/request-flow/error-handling/openraft 五份活文档。
- 执行的命令与结果：
  - V01：主模型检索旧入口、旧注册 API、raw getter、peer→node、anyhow 与公共导出面，全部为零残留/符合预期。
  - V02/V03：最终执行 `cargo +nightly fmt --all -- --check`、`cargo clippy --locked --workspace --all-targets -- -D warnings`、`cargo test --locked -p server`、`cargo test --locked --workspace`，分别通过、0 warnings、204 passed/0 failed、375 passed/0 failed。
  - V04：五份活文档与不变量/ADR/Spec 核对无冲突；`.agents/docs` 链接与代码块检查通过；INDEX 状态一致。
  - V05：[最终验收记录](../verify/final-acceptance.md)逐条映射 AC01～AC10，无缺口。
- Contract deviation：
  1. TASK-005 已完成 C1 集成迁移的大部分工作；C1 在本任务核对后无额外代码修改。
  2. 心跳/leadership 断言按服务级可观察面改写：follower 拒绝次数使用固定 3 次真实 gRPC 断言；leadership 切换用新 leader 心跳 progress 与真实优雅停主表达。角色 guard 测试在真实选举抖动下使用 30 秒预算内重试选举，断言不变。
  3. 三处测试仍直接调用 `raft::{start_bootstrap,start_join}`：对象是 `registered_raft_group_for_test()` 取得的组，用于 learner-first/join 成员门禁语义；不恢复生产 raw getter。
  4. server 无 anyhow 直接依赖后，workspace 传递边仍经 kubemeta-proto/prost-derive 存在；属于第三方构建依赖，不属于 server 引用。
  5. C8 涉及生产代码语义修复，原始边界要求 Ask First；主模型依据统一 reviewer 的 Blocker/Required 证据批准，并由 task sub agent 实施、reviewer 最终 AGREE。
- 与真实代码冲突的上游假设：V01 原文“anyhow 仅 bin”已过时，实际 server/bin 代码与 manifest 均无直接 anyhow；已按真实结果修正 V01。其余 none。

## Stop Conditions

- V01～V04 任一命令失败且根因位于 TASK-001～005 交付物（上游前置不成立）。
- 某条既有真实行为断言在新生命周期下无法等价表达，面临覆盖缺口。
- 文档修正需要改变正本归属或与 `invariants.md` 产生新的实质冲突。
- 发现必须修改生产代码或共享 Spec/todo 才能完成的迁移。
