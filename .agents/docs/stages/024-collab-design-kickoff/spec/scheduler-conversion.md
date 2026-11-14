# Scheduler 转换边界规格

**版本**：R3
**状态**：2026-11-02 用户批准，已实现（R2 追加 kv 转换归属；R3 解码转换消费 owned 消息）
**日期**：2026-11-02

依据：[ADR-072](../docs/adr/ADR-072-scheduler-conversion-boundary.md)、[ADR-073](../docs/adr/ADR-073-kv-conversion-service-boundary.md)。

后续裁决：本规格 S4/S5 的 `Error`、deadline 与重试描述由 [ADR-074](../docs/adr/ADR-074-scheduler-client-fail-fast.md) 取代；异集群处理、worker 归属、readiness 与单流心跳由 [ADR-075](../docs/adr/ADR-075-scheduler-workers-and-single-heartbeat-stream.md) 与 [scheduler-client-workers.md](scheduler-client-workers.md) 取代。

## S1：目标与边界

把 `scheduler.proto` 对应的域类型与转换收敛到 `mod scheduler`，转换代码置于新文件 `scheduler/convert.rs`。同一原则应用于数据面：`kv.proto` 的转换移动到 `service/kv/convert.rs`，`command` 退化为纯数据面命令模型与中立端口，不再依赖 `kubemeta_proto`。

行为约束：除受信生产方违约从可恢复错误变为 fail-fast 外，所有 RPC 语义、重试、监督、worker、kv 编解码行为不变。不修改 proto、不修改 scheduler 服务端实现、不引入新依赖。

## S2：模块与文件布局

| 文件 | 内容 |
|---|---|
| `scheduler.rs` | `Error`、`HeartbeatConfig`、`ClientPolicy`、`ControlPlaneOperation`、`ControlPlaneReadiness`、`Client`、`HeartbeatState`、`RegionObservation`、`ObservationIdentity`、`mod convert/heartbeat/tso/discovery` |
| `scheduler/convert.rs` | `StoreHeartbeat`、`RegionHeartbeat`、`IdRange`、`BootstrapInput`、`RemoteRejection`（含 kind 与谓词）、`validate`、`validate_discovery`、全部 `From` 转换、TSO 请求构造函数 |
| `scheduler/{heartbeat,tso,discovery}.rs` | worker 逻辑不变；`use` 与 decode 闭包签名同步 |
| `service/kv/convert.rs` | `kv.proto` 请求/响应转换、`command_meta` 根校验、错误信封与结果元数据组装、`execution_error` 编码（原 `command/codec/kv.rs` 原样迁移） |
| `service/kv.rs` | `Kv` handler；`mod convert` 使用本地转换 |
| `command/` | 保留 `kv.rs`、`meta.rs`、`revision.rs`、`discovery.rs`、`error.rs`、`result.rs`；无 `codec` 模块、无 proto 依赖 |

删除：`command/control.rs`、`command/heartbeat.rs`、`command/codec/{control,heartbeat,revision}.rs`、`command/codec/kv.rs`、`command/codec.rs`。

## S3：转换合同

编码映射（`From<&T>`，不可失败；领域值在调用后仍需持有）：

| impl |
|---|
| `From<&Peer> for native::Peer` |
| `From<&Interval> for native::Interval` |
| `From<&RegionEpoch> for native::RegionEpoch` |
| `From<&Region> for native::Region` |
| `From<&Store> for native::Store` |

解码映射（`From<T>`，消费 owned 响应，直接移动 `Bytes`/`String`/`Vec`）：

| impl |
|---|
| `From<native::Peer> for Peer` |
| `From<native::Interval> for Interval` |
| `From<native::RegionEpoch> for RegionEpoch` |
| `From<native::Region> for Region` |
| `From<native::RegionRoute> for RegionRoute` |
| `From<native::Store> for Store` |
| `From<native::AllocIdResponse> for IdRange` |
| `From<native::TsoResponse> for TsoRange`（`count` 经 `NonZeroU32::new` + expect，`current_revision` 直取响应） |

请求信封由 Client 方法组装；上层 Option 实体（route/store）在方法内 `expect` 后套 payload `From`。解码闭包、`region_heartbeat_request(cluster_id, input: RegionHeartbeat)` 与 `checked_tso_*` 均消费 owned 消息，不在转换边界复制负载。

TSO 请求构造函数（`scheduler/convert.rs`）：`tso_allocate_request(cluster_id, count, min_revision)`、`tso_peek_request(cluster_id, min_revision)`，保留 `min_revision >= 0` 断言。

## S4：边界校验与 fail-fast

保留：

- `validate(cluster_id, header)`：header 缺失 expect；`cluster_id` 不一致 → `Error::ClusterMismatch`；`header.error` → `Error::Rejected(RemoteRejection)`。
- `validate_discovery(header)`：header expect；error → Rejected；`cluster_id == 0` → 断言；返回 cluster_id。
- TSO 分配：`assert_eq!(response.count, requested)`、`assert!(first_revision > min_revision.max(1))`。
- TSO peek：`assert!(current_revision >= min_revision.max(1))`。
- store 心跳：`StoreState::from_i32` expect；非 UP → `Error::StoreNotUp`。
- `alloc_id` 入口 `assert_ne!(count, 0)`。

删除（不变量 L12/L14 受信前提）：字段在场错误、`key` 覆盖、`region_id`/`store_id` 回显、重复 store/peer、空范围、空 peers、零 id、leader 成员关系、peer 地址格式、IdRange 溢出/可用性、peek 零值字段检查。

## S5：错误类型

`Error` 变体：`Endpoint`、`Transport`、`DeadlineExceeded`、`Rejected(RemoteRejection)`、`ClusterMismatch`、`StoreNotUp`。

`is_retryable`：仅 `Transport`（Unavailable/DeadlineExceeded/Cancelled/Internal/Unknown）与 `DeadlineExceeded` 可重试。`is_region_not_found`/`is_store_not_found`/`already_bootstrapped_region_id` 语义不变，内部匹配 `Rejected`。

`ControlDecodeError` 删除；`retry_unary!` 的 decode 闭包类型改为 `FnOnce(Response) -> Result<T, Error>`。

## S6：测试与验收

- 新测试 `tests/unit/scheduler/conversions.rs`：映射形状、信封校验、TSO 断言、discovery 断言；由 `scheduler/convert.rs` 以 `#[path]` 挂载。
- kv 转换测试迁移：`tests/unit/command/codec/kv.rs` → `tests/unit/service/kv/convert.rs`；`tests/unit/command/error.rs` → `tests/unit/service/kv/error.rs`；由 `service/kv/convert.rs` 挂载。
- 原 `tests/unit/command/codec/{control,heartbeat,revision}.rs` 删除；保留的用例并入 scheduler 测试；针对已删检查的拒绝用例删除。
- 其余测试仅更新 `use` 路径。

验收：

1. `cargo test --workspace` 全绿（数量随删除用例调整）。
2. `cargo clippy --workspace --all-targets` 无新增告警。
3. `grep -rn 'kubemeta_proto' server/src` 仅命中 scheduler 模块、raft 协议与 `service/kv`（含 `convert.rs` 与 handler 装配）。
4. `command/` 不再出现 scheduler 域类型，且零 `kubemeta_proto` 依赖；`scheduler/convert.rs` 是唯一 scheduler wire 映射点；`service/kv/convert.rs` 是唯一 kv wire 映射点。
