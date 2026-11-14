# Stage 024：协同设计启动（用户古法）

**类型**：refactor
**日期**：2026-11-02 — 2026-11-16
**状态**：done
**决策者**：项目用户

**立项批准**：2026-11-02 用户明确要求"创建一个新阶段，协同设计启动阶段（用户古法）。"类型 refactor 由用户当场选定。同日用户裁决首个设计对象为 scheduler 转换边界重构，批准 [ADR-072](docs/adr/ADR-072-scheduler-conversion-boundary.md) 与 [SPEC R1](spec/scheduler-conversion.md)，并授权直接执行。

**追加批准**：2026-11-05 用户裁决把已实现未提交的客户端改动落为 [ADR-074](docs/adr/ADR-074-scheduler-client-fail-fast.md)，并批准 [ADR-075](docs/adr/ADR-075-scheduler-workers-and-single-heartbeat-stream.md) 与 [SPEC R1](spec/scheduler-client-workers.md)：删除 readiness、Region 心跳单流、四 worker 由 NodeStorage 管理、retry 放入 Client。同日用户授权按 ADR/SPEC 完成实现。

**追加裁定**：2026-11-06 用户裁定 Scheduler 在 Server 启动前已启动且运行期间不崩溃；Server 启动期不消费关闭信号，服务就绪后才接受关闭；收尾错误由 owner 就地记录，不改变 `Server::run` 返回。合并记录于 [ADR-076](docs/adr/ADR-076-server-startup-and-shutdown-boundaries.md)，并授权实现。

**追加裁决**：2026-11-12 用户裁决当前只考虑单节点、Scheduler 数据为权威来源、`bootstrap` 为默认操作且不做 Server 侧拓扑检查；Region 的 Tombstone/Active/Unknown 状态暂缓。决策记录于 [ADR-077](docs/adr/ADR-077-single-node-bootstrap-authority.md)，并授权提交代码更改。

**追加裁决**：2026-11-14 用户要求修正 `server/src/bootstrap.rs`：先依据 Scheduler 是否已 Bootstrap 决定角色，再按本地持久身份查询、比较或创建 Store；已成形集群的新 Store 保持零 Region。补齐原 Store 未完成引导时，仅采纳包含本 Store peer 的权威记录；本地已有 Region 而 Scheduler 未成形时停止启动。该裁决替代 ADR-077 中无条件采纳已有 Region 的规则。

**追加裁决**：2026-11-14 用户进一步要求按工程最佳流程调整，不受此前流程偏好限制。采用当前协议下的最小正确方案：身份与 Scheduler 状态检查通过后，直接用幂等 PutStore 登记本次地址，删除启动前 GetStore 比较；首次 Region 构造与 Bootstrap RPC 提取为独立操作，既有 Region 恢复与空 Store 行为保持。Scheduler 已保存权威拓扑，沿用其记录补齐未完成引导；本轮不增加 prepare 持久标记、清理协议或 RPC 格式。

## MISSION（本轮目标）

- 目标：以用户古法（逐项议题、逐项裁决）裁决并执行转换边界重构：`scheduler.proto` 对应域类型与转换收敛到 `mod scheduler` 的 `scheduler/convert.rs`；`kv.proto` 转换收敛到 `service/kv/convert.rs`；转换以 `From`/`TryFrom` 表达（scheduler 侧 `From`＋信封校验），`command` 退化为纯数据面命令模型与中立端口，零协议依赖。
- 用户：项目用户（唯一裁决者）与 KubeMeta 开发者。
- 成功标准：SPEC R3 S6、Client/Worker SPEC R1 S8 与 ADR-076/077 当前有效裁决的实现及验收全部完成；验证证据见下文，活文档与 Stage 索引同步。
- 约束：系统不变量最高优先级；决策先于实现（ADR 已接受）；受信生产方违约 fail-fast；文档中文；代码不新增注释。
- 不做：不修改 proto、scheduler 服务端、Go 客户端与数据面 kv 编解码行为；不引入新依赖；不建 Task Contract。

## 应然文档（我们计划怎么做）

| 文档 | 来源技能 | 说明 |
|------|----------|------|
| [spec/scheduler-conversion.md](spec/scheduler-conversion.md) | spec-driven-development | 转换边界规格（R3）；客户端错误/重试与 worker 行为以新规格为准 |
| [spec/scheduler-client-workers.md](spec/scheduler-client-workers.md) | spec-driven-development | Client、四 worker、单流 Region 心跳与删除 readiness（R1，已实现） |
| [ADR-072](docs/adr/ADR-072-scheduler-conversion-boundary.md) | documentation-and-adrs | scheduler 模块边界、`From` 转换与受信解码裁决 |
| [ADR-073](docs/adr/ADR-073-kv-conversion-service-boundary.md) | documentation-and-adrs | kv 转换归属 gRPC 服务边界 |
| [ADR-074](docs/adr/ADR-074-scheduler-client-fail-fast.md) | documentation-and-adrs | Client 单一错误面、fail-fast 与 deadline 收敛 |
| [ADR-075](docs/adr/ADR-075-scheduler-workers-and-single-heartbeat-stream.md) | documentation-and-adrs | NodeStorage worker、单流心跳、retry 与 readiness 删除 |
| [ADR-076](docs/adr/ADR-076-server-startup-and-shutdown-boundaries.md) | documentation-and-adrs | Scheduler 生命周期前提、启动后接收关闭信号与收尾错误处理 |
| [ADR-077](docs/adr/ADR-077-single-node-bootstrap-authority.md) | documentation-and-adrs | 单节点首次成形、Scheduler 权威拓扑与配置收敛 |

## ADR（实现前决策，必填）

| ADR | 状态 | 决策内容 | 适用任务／修订 |
|-----|------|----------|---------------|
| [ADR-072](docs/adr/ADR-072-scheduler-conversion-boundary.md) | 已接受 2026-11-02 | scheduler 模块拥有 wire 与转换；`From` 代替 codec 函数；受信形状复验删除；`TryFrom` 不采用 | 批次 1-3 |
| [ADR-073](docs/adr/ADR-073-kv-conversion-service-boundary.md) | 已接受 2026-11-02 | kv 转换迁移至 `service/kv/convert.rs`；command 零协议依赖 | 批次 4 |
| [ADR-074](docs/adr/ADR-074-scheduler-client-fail-fast.md) | 已接受 2026-11-05 | Client 只返回远端拒绝；传输/超时/Store 状态 fail-fast；deadline 收敛 | 已实现客户端批次 |
| [ADR-075](docs/adr/ADR-075-scheduler-workers-and-single-heartbeat-stream.md) | 已接受 2026-11-05，已实现 | 删除 readiness；四 worker 由 NodeStorage 管理；Region 单流；retry 在 Client | 批次 5 |
| [ADR-076](docs/adr/ADR-076-server-startup-and-shutdown-boundaries.md) | 已接受 2026-11-06，已实现 | Scheduler 生命周期为部署前提；启动完成后才接收关闭；收尾错误就地记录、不进入 `RunError` | 生命周期批次 |
| [ADR-077](docs/adr/ADR-077-single-node-bootstrap-authority.md) | 已接受 2026-11-12，11-14 修订且已实现 | Scheduler bootstrap 记录为权威；单节点首次成形；幂等登记运行地址；只采纳包含本 Store peer 的权威 Region | 批次 7-8 |

## 实现计划

| 文档 | 来源技能 | 说明 |
|------|----------|------|
| [tasks/todo.md](tasks/todo.md) | planning-and-task-breakdown | 三个执行批次与验收 |

## Task Contracts（委派执行边界）

| Task | Contract | 状态 | Deviation / Evidence |
|------|----------|------|----------------------|

## 实然文档（我们实际做成了什么样）

- 转换层：`server/src/scheduler/convert.rs` 持有 pb 镜像域类型、`SchedulerError`、`validate`/`validate_discovery`、TSO 请求构造与全部 `From`；解码 `From` 消费 owned 响应并移动 `Bytes`/`String`/`Vec`，编码保留 `From<&T>`；异集群响应由 `validate` 直接 panic，删除 `Envelope` 与重发路径。
- 数据面转换：原 `command/codec/kv.rs` 原样迁入 `server/src/service/kv/convert.rs`（请求/响应转换、`command_meta` 根校验、错误信封与结果元数据、`execution_error` 编码）；`service/kv.rs` 经 `mod convert` 使用；`command` 删除 codec 模块与协议依赖。
- Client 接口：`Client` 唯一持有 `SchedulerClient<Channel>`、cluster 身份与 TSO 流槽；删除 `ClientPolicy`/`connect_with`、Client 方法 deadline 参数与 `Client::run`。unary/发现/Region 响应等待使用 `REQUEST_DEADLINE = 10s` 并超时 panic；TSO/地址请求保留调用方 deadline，拓扑等待本地 5s，外层期限返回 typed failure。
- Client 能力：`register_store`/`store_heartbeat` 内置 5 次、1s 退避；`StoreNotFound` 在同一 attempt 先 `put_store`；TSO 复用单流槽，取消时丢弃流；`open_region_heartbeat` 返回单条共享 session，按 FIFO 关联响应、每 Region 连续 5 次失败 fatal。
- Worker 归属：`TsoWorker`、`StoreHeartbeatWorker`、`RegionHeartbeatWorker`、`AddressWorker` 与 `RegionHeartbeatScheduler` producer 由 `NodeStorage` 的 `JoinSet` 管理；`NodeContext` 新增 `SchedulerHandle`，`Peer`/`PeerExecution`/`create_raft` 不再接收 sender 参数。
- 启动与停止：`HeartbeatState` 只保留 Pending/Active 与完整 Region 心跳；删除 `ControlPlaneReadiness`、观察代际、ACK 与 readiness gate，`node.start` 成功后直接 `client_socket.listen`。Server 启动期不 poll 关闭 Future，client listener 与 `ClientServer` 启动后才在服务循环消费；入口提前注册 SIGINT/SIGTERM。`Server` 在启动等待与服务循环消费 `next_scheduler_exit`；`stop_scheduler_workers` 独立 drain，panic payload 在全部资源收尾后重抛；收尾错误就地记录，不进入 `RunError`。
- 配置：删除 `SchedulerConfig` 两个心跳间隔字段、默认值、零值校验与 `Config::with_heartbeat_intervals`；周期固定为 Store 10s、Region 60s、retry 1s。
- 启动装配：删除 `CONTROL_PLANE_DEADLINE` 与 bootstrap/topology 的 Client deadline 透传；topology 使用本地 `TOPOLOGY_WAIT_TIMEOUT = 5s`；删除不可达的 `PeerAddressFailure::Unavailable`。
- 单节点启动：删除 `[cluster]` 配置段与 `cluster.replicas`/`cluster.bootstrap`；每次启动查询 `IsBootstrapped`，检查本地身份与状态后统一 PutStore 幂等登记真实地址，删除启动前 GetStore 比较。未成形时经独立 `bootstrap_region` 构造并提交单 peer Region；已有 Region、未完成引导与空 Store 的装配分支保持。新 Store 加入已成形集群时保持零 Region；恢复与竞争分支只采纳包含本 Store peer 的权威记录；通信 channel 保持非零容量。
- Raft 首次成形：`Peer::start` 只在 Region 仅描述一个 peer 且本地未初始化时调用 `start_bootstrap`，其余等待 leader；三 Store 真实 Server 启动用例删除，多节点 Raft 测试改为在装配阶段显式首次成形。
- 存储与编解码：`SharedStorage`、meta/日志键布局与本地元数据装载迁至 `storage`，bincode 迁至 `codec`；`RaftLogStore` 复用共享 DB 与键布局，`bootstrap` 直接返回 `NodeStorage`。
- 删除文件：`command/{control,heartbeat}.rs`、`command/codec/{control,heartbeat,revision,kv}.rs`、`command/codec.rs`；`command/error.rs` 只保留领域错误。
- 测试：新增 `tests/unit/scheduler/{conversions,discovery,heartbeat,tso}.rs`；kv 转换测试迁至 `tests/unit/service/kv/{convert,error}.rs`；删除 readiness/代际/ACK/每 Region 流用例，新增 FIFO 关联、连续失败、Store 重登、producer 重发、worker 退出/panic drain 用例。
- 保留检测：信封身份、错误传播、TSO 数量/下界断言、store 生命周期（统一在 `convert.rs` 的 `checked_tso_*`/`store_heartbeat_ack`，可独立测试）；其余受信形状复验删除，缺失 Option 实体 `expect`。

## 应然 vs 实然差异

| 差异 | 原因 | 影响 |
|------|------|------|
| 转换代码置于 `scheduler/convert.rs` 而非 `scheduler.rs` | 用户裁决（同模块新文件） | 无；SPEC R3 已按此写 |
| R1 → R2：kv 转换追加迁移至 `service/kv/convert.rs` | 用户裁决（同一原则延伸至数据面） | ADR-073；行为不变 |
| R2 → R3：解码 `From` 消费 owned proto 消息；编码保留借用 | 用户裁决（2026-11-05 消除转换边界冗余 clone） | 行为不变；Store 地址字符串与 Region peers 直接移动 |
| R3 → R4：Client 错误面收敛为 `RemoteRejection`，删除 `Error`/deadline 参数/重试分类；传输、超时、流结束与非 Up Store fail-fast | 用户裁决（2026-11-05） | ADR-074；启动与心跳行为改变，测试总数 408 → 403 |
| R4 → R5：删除 readiness、Region 心跳单流、四 worker 由 NodeStorage 管理、retry 放入 Client | 用户裁决（2026-11-05），随后授权实现 | ADR-075 / SPEC `scheduler-client-workers.md`；已实现，测试 406 passed |
| R5 实现：`NodeStorage::new` 将 revision/地址 receiver 收束为 `SchedulerPorts` | 避免构造函数超过 clippy 参数阈值 | 仅装配签名变化，无行为差异 |
| proto u64 提议未执行 | 不在本轮范围（本轮不改 proto） | 无 |
| 工作区含同日早前“心跳冗余字段清理”改动（`protos/kubemeta/scheduler.proto`、`scheduler/src/service.rs`、Go 绑定） | 用户当日单独指令直接驱动，发生在本轮实现之前 | 不属本轮 SPEC；本 Stage 未对其作出验收 |
| 测试总数 403 → 406（删除 readiness/代际/ACK/每 Region 流用例，新增 worker/重试/FIFO/drain 用例） | R5 实现 | 符合 SPEC S8 |
| clippy 存量告警 8 项（node.rs 枚举、snapshot/file.rs 两处、server.rs collapsible_if、raft.rs 两处 clone、两处测试 redundant field names） | `Client::run` 删除后其参数数告警消失 | 无新增告警，符合验收 |
| R5 → Server 生命周期裁定：Scheduler 先于 Server 启动且运行期间不崩溃；关闭信号在服务就绪后接受；收尾错误本地记录，不影响 `Server::run` 结果 | 用户裁定（2026-11-06） | ADR-076；主启动/运行错误仍返回，现有 Scheduler transport fail-fast 保留；实现与验证见本次记录 |
| R5 → 单节点启动：删除 `cluster.replicas`/`cluster.bootstrap`；Scheduler bootstrap 记录为权威；Server 不做拓扑检查；单 peer Region 默认首次成形 | 用户裁决（2026-11-12），ADR-077 | 多 Store 生产首建暂不可用；Region 三态暂缓；`devstart` 固定单 Store |
| 工作区存储/编解码整理：`SharedStorage`、键布局与 bincode 从 `raft/log_store.rs` 迁至 `storage`/`codec` | 既有未提交结构整理，随本轮代码提交 | 持久化格式与键布局不变；测试随模块迁移 |
| 启动角色先于 Store 登记确定；已有身份先查询登记；已成形集群的新 Store 保持零 Region | 用户裁决（2026-11-14） | 修正无条件采纳引起的本地 Peer 归属断言；保留未完成引导恢复，本地 Region 与未成形 Scheduler 冲突时停止启动；在线调度仍暂缓 |
| 删除启动前 GetStore 比较，改为统一幂等 PutStore；提取首次 Region 引导操作 | 用户要求按工程最佳流程调整（2026-11-14），替代同日前项中的登记预读要求 | 已有 Store 启动少一次查询；无新持久格式或 RPC，保留未完成引导与空 Store 行为；既有回归测试无需调整 |

## 验证结果

- `cargo test --workspace`：**406 passed / 0 failed**（scheduler 单测 146、server 单测 228、e2e 18 + 12、rocksdb 2）。
- `cargo check --workspace --all-targets`：零错误零警告。
- `cargo clippy -p server --all-targets`：8 项既有告警（node.rs 枚举尺寸、snapshot/file.rs 两处 collapsible_if、raft.rs 两处 Peer clone、server.rs collapsible_if、两处测试 redundant field names），无新增。
- 边界门禁：`grep kubemeta_proto server/src` 仅命中 `scheduler/*`、`raft*`、`service/kv*`、`server.rs`（kv 服务装配）；`command` 零协议依赖；Region 心跳实体映射与所有保留合同集中在 `scheduler/convert.rs`，kv wire 映射集中在 `service/kv/convert.rs`。
- 活文档：转换边界与 ADR-075 的 Client/worker 所属、readiness 删除、单流 FIFO 与心跳失败边界已同步到 `invariants.md`、`module-boundaries.md`、`request-flow.md`；本轮实现后已核对代码一致。
- 本轮未改 proto；工作区已有的 proto/Go 改动见差异表，Go 绑定无需因本轮重生成。
- reviewer sub agent 复核：scheduler 转换批次 **AGREE**（原 P2 阻断已关闭，两处文档残留已修复）；kv 迁移批次 **AGREE**（行为等价、测试无流失；两处活文档归属表述已修复）；ADR-074/ADR-075/新 SPEC 经三轮审查 **AGREE**（见 [审查记录](verify/scheduler-client-review.md)）。实现后，取消安全由 TSO 取消、Region FIFO/期限/失败计数与 worker stop/drain 测试覆盖；单流大规模吞吐基准仍未执行。
- 2026-11-05 R5 实现后复核：`cargo test --workspace` 406 passed / 0 failed；`cargo clippy -p server --all-targets` 8 项既有告警、无新增；`grep` 验收项满足（无 readiness/代际/ACK/ClientPolicy/\(HeartbeatConfig\)/旧配置字段，`SchedulerClient<Channel>` 仅在 `scheduler.rs`，`Client::run` 不存在）。
- 2026-11-06 Server 生命周期实现：`cargo fmt --check -p server` 通过（stable rustfmt 对 nightly-only 配置项告警）；`cargo test -p server` **238 passed / 0 failed**。
- 2026-11-12 单节点启动实现：`cargo test -p server` **211 lib + 12 集成 passed / 0 failed**；`cargo test --workspace` 通过（scheduler 146、其余 18 + 2）；`cargo clippy --workspace --all-targets -- -D warnings` 通过；`cargo fmt --all -- --check` 通过；`cd client/go && go build ./...` 通过。
- 2026-11-12 文档检查：ADR-077 与 Stage 新增链接可解析；工作区既有断链（含已删除的 `conventions/error-handling.md`）与本次改动无关。
- 文档链接与 Stage 索引检查：ADR-076、ADR-074、`architecture/invariants.md`、`domain/tokio-task-lifecycle.md` 的新增引用均解析；INDEX 中 Stage 024 保持 `in-progress`。
- 2026-11-14 bootstrap 修正：`cargo test -p server` **226 passed / 0 failed**（4 suites）；`cargo build -p server -p scheduler` 通过。新增空 Store 首次启动与重启、未完成 Store 身份续建、本地 Region 与 Scheduler 状态冲突三个回归用例。
- 2026-11-14 真实进程/RPC 验收：Scheduler + 原 Store 完成首次引导与 CAS 写入；新 Store 登记后开放端点，对原 Region 的 Range 返回 RegionNotFound，Scheduler 拓扑不变；三个进程正常关闭后重开，原身份、值与 revision 恢复，空 Store 仍无 Region；空 Store 在相同登记下再次启动也保持原身份。核验进程、临时配置与数据已清理。
- 2026-11-14 静态检查：`cargo clippy -p server --all-targets -- -D warnings` 通过；三个改动 Rust 文件已用 rustfmt 格式化，stable 对仓库 nightly-only 配置项给出告警。
- 2026-11-14 文档检查：检查 5 份变更文档的 46 个本地链接，当前 Stage 索引与 `in-progress` 状态一致；新增链接均可解析。4 处既有链接指向缺失的 `conventions/error-handling.md`，本次保持不动；本检查覆盖文件目标与索引，不覆盖锚点或语义一致性。
- 2026-11-14 幂等登记简化验收：既有测试无需修改，重新执行 `cargo test -p server` **226 passed / 0 failed**；`cargo build -p server -p scheduler` 与 `cargo clippy -p server --all-targets -- -D warnings` 通过。两个改动 Rust 文件已格式化，stable 对 nightly-only 格式配置给出告警。
- 2026-11-14 幂等登记真实进程验收：首次引导后完成 CAS 写入；新 Store 保持零 Region；空 Store 同址重启保持身份；原 Store 改址后身份、值与 revision 保持，Scheduler 运行登记更新到新 client/peer 地址；三个进程正常关闭并重开后，两 Store 从空运行登记恢复，数据与空 Store 行为保持。全部临时配置、数据与进程已清理。
- 2026-11-14 本次文档检查：3 份变更文档的 39 个本地链接及当前 Stage 索引检查完成；新增链接均可解析，2 处既有链接指向缺失的 `conventions/error-handling.md`，保持不动。本次未执行 workspace 全量测试与故障注入。
- 2026-11-16 封版门禁：Stage 024 文档的本地链接目标均存在，INDEX 状态与日期和本文一致，任务清单全部完成；无 Task Contract 文件。检查不覆盖锚点与语义一致性。

## 学习摘要

- 下次这样做：逐项裁决后立即同步 ADR、Spec、任务清单与系统文档，并把行为验证和实际约束保留在同一 Stage。
- 下次别这样做：不要让最初的执行清单和成功标准滞后于后续批准的范围，增量决策批准后立即补齐验收项。

## 关联

- 上一轮 Stage：[Stage 023](../023-startup-identity-refactor/STAGE.md)。
- 协同设计先例：[Stage 009](../009-native-interface-co-design/STAGE.md)。
- 下一轮计划：由本轮协同设计的裁决与产出决定。
