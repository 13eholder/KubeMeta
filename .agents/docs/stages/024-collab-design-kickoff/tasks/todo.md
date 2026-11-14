# Stage 024 执行清单

依据 [SPEC R3](../spec/scheduler-conversion.md)、[Client/Worker SPEC R1](../spec/scheduler-client-workers.md)、[ADR-076](../docs/adr/ADR-076-server-startup-and-shutdown-boundaries.md) 与 [ADR-077](../docs/adr/ADR-077-single-node-bootstrap-authority.md)；后续裁决见 [STAGE.md](../STAGE.md)。

## 批次 1：新建 scheduler/convert.rs 与类型/转换迁移

- [x] 新建 `server/src/scheduler/convert.rs`：域类型（StoreHeartbeat/RegionHeartbeat/IdRange/BootstrapInput）、RemoteRejection、validate/validate_discovery、全部 `From`、TSO 请求构造。
- [x] `scheduler.rs` 收敛：删除 `Error` 枚举，对外只保留 `RemoteRejection`；观察模型迁入；Client 方法改为信封校验＋From；传输/超时/Store 状态 fail-fast。
- [x] worker（heartbeat/tso/discovery）与 decode 闭包签名同步。
- [x] 更新 bootstrap/node/peer/server 的 `use` 路径。
- [x] 删除 `command/{control,heartbeat}.rs` 与 `command/codec/{control,heartbeat,revision}.rs`，`codec.rs` 收缩为 kv 封装。
- [x] R3：解码 `From` 消费 owned proto 消息；Region 心跳请求与 `checked_tso_*` 消费 owned；编码保持借用。

## 批次 2：测试迁移与断言删除

- [x] 新建 `tests/unit/scheduler/conversions.rs`，并入保留用例。
- [x] 删除针对已删检查的拒绝用例；更新其余测试 `use`。

## 批次 3：验收与审查（scheduler 边界）

- [x] `cargo test --workspace` 全绿；`cargo clippy --workspace --all-targets` 无新增告警。
- [x] `grep kubemeta_proto server/src` 仅命中 scheduler 模块、raft、kv codec。
- [x] reviewer sub agent 审查并达成一致（AGREE；原 P2 阻断已关闭，两处文档残留已修复）。

## 批次 4：kv 转换迁移（ADR-073 / SPEC R2）

- [x] 新建 `server/src/service/kv/convert.rs`（原 `command/codec/kv.rs` 原样迁移），`service/kv.rs` 经 `mod convert` 使用。
- [x] 删除 `command/codec.rs`、`command/codec/kv.rs`；`command` 零协议依赖。
- [x] 测试迁移：`tests/unit/service/kv/{convert,error}.rs`。
- [x] `cargo test --workspace` 全绿；clippy 无新增；边界 grep 通过。
- [x] reviewer sub agent 复核 kv 迁移批次并达成一致（AGREE；两处活文档归属表述已修复）。

## 批次 5：现有客户端改动与后续设计（2026-11-05）

- [x] 现有未提交客户端改动落为 ADR-074（单一错误面、fail-fast、deadline 收敛、owned 解码）。
- [x] 新设计落为 ADR-075 与 SPEC `scheduler-client-workers.md`（删除 readiness、四 worker 由 NodeStorage 管理、Region 单流、retry 在 Client）。
- [x] reviewer sub agent 复核 ADR-074/075 与新 SPEC 并达成一致（三轮，AGREE；记录见 `verify/scheduler-client-review.md`）。
- [x] 按 ADR-075/新 SPEC 实现：Client 能力化、四 worker、NodeContext sender、单流 FIFO、retry、readiness 删除。
- [x] 实现后核对 `architecture/request-flow.md`、`architecture/module-boundaries.md`、`architecture/invariants.md` 与代码一致，并更新 Stage 024 实然/差异/验证。
- [x] `cargo test --workspace` 406 passed / 0 failed；`cargo clippy -p server --all-targets` 8 项既有告警、无新增。

## 批次 6：Server 启动与关闭边界（ADR-076）

- [x] 启动阶段不消费关闭信号；入口提前注册信号，服务就绪后才开始处理关闭请求。
- [x] Scheduler worker 在启动等待期与服务循环均受监督；收尾错误由 owner 记录，panic 在资源收束后重抛。
- [x] `cargo fmt --check -p server` 与 `cargo test -p server`（238 passed / 0 failed）通过。

## 批次 7：Scheduler 权威的单节点启动（ADR-077，2026-11-12）

- [x] 删除 `[cluster]` 配置与多 Store 首建配置；Scheduler 作为 Region 拓扑权威，默认执行单 peer 首次成形，不做 Server 侧拓扑检查。
- [x] 保留既有 Region 恢复与未初始化单 peer Raft 成形路径；同步 `devstart` 与活文档。
- [x] `cargo test -p server`（211 lib + 12 集成）、`cargo test --workspace`、workspace clippy、fmt 与 `cd client/go && go build ./...` 通过。

## 批次 8：Bootstrap 与 Store 登记修订（2026-11-14）

- [x] 先根据 Scheduler bootstrap 状态确定角色，再处理本地 Store 身份；以幂等 `PutStore` 更新运行地址，删除启动前 `GetStore` 比较，并拆分首次 Region 构造与 Bootstrap RPC。
- [x] 仅采纳包含本 Store peer 的权威记录以补齐未完成引导；本地 Region 与未成形 Scheduler 冲突时停止启动；已成形集群的新 Store 保持零 Region。
- [x] `cargo test -p server`（226 passed / 0 failed）、`cargo build -p server -p scheduler`、`cargo clippy -p server --all-targets -- -D warnings` 与真实 Scheduler/Server/RPC 场景验收通过，证据见 STAGE.md。
