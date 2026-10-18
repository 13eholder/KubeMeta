# Task Contract：NotLeader 错误与 Go client 路由修正

## Status

COMPLETED

已通过 READY 门禁。

## Task

- ID：TASK-013
- Source：[任务列表 TASK-013](../tasks/todo.md#task-013)，修订 1。
- Result：follower 的写/读屏障返回类型化 NotLeader，Go client 可安全换 leader 重试。

## Authority Sources

- Repository policy：`/home/zmy/work/k8s/KubeMeta/AGENTS.md`。
- ADR：[ADR-054](../docs/adr/ADR-054-multi-node-raft-network-snapshot.md) D06。
- Spec：[Spec](../spec/multi-node-raft-snapshot.md) R09、AC17。
- Interfaces：[interfaces](../spec/interfaces.md) S7.2。
- Depends on：TASK-008（成员收敛/真实 leader）；TASK-012（`peer.rs::heartbeat_snapshot` 的写集顺序，TASK-013 必须在其后修改 `peer.rs`）。
- Input Revisions：ADR-054 2026-10-18 D06；Spec修订1；interfaces修订2 S7.2（按现有Error tags2～14，补冻结新not_leader=15，旧tag不变）；Plan/Task修订1。分派前已核对现有schema并重新核验READY。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-013/AC-01 | C1 / P1 | V1 |
| TASK-013/AC-02 | C2 / P2 | V2 |
| TASK-013/AC-03 | C3 / P3 | V3 |
| TASK-013/AC-04 | C1～C3 / P4 | V4 |
| TASK-013/AC-05 | C1～C3 / P5 | V5 |

## Change Targets

### C1：PeerError::NotLeader

- File：`server/src/peer.rs`（修改）、`server/src/peer/execution.rs`（修改）。
- Type / Structure：`PeerError::NotLeader { leader_peer_id: Option<u64>, leader_store_id: Option<u64> }`。
- Function / Method：写路径 `PeerExecution::txn`、读屏障 `PeerExecution::range` 的 `ClientWriteError::ForwardToLeader` 映射。
- Current Behavior：ForwardToLeader 归为 `Unavailable`；无 leader store。
- Target Behavior：写/读屏障在 `ForwardToLeader` 时返回 NotLeader；从 membership 解析 leader_store_id；未知 leader 时字段为 None；不把 NotLeader 与 OutcomeUnknown/Unavailable 混淆。
- Interface：I1。

### C2：gRPC 错误信封

- File：`protos/kubemeta/error.proto`（修改）、`server/src/service.rs`（修改）、Go 生成物（修改）。
- Type / Structure：新增 `NotLeader { optional uint64 leader_store_id = 1; optional uint64 leader_peer_id = 2; }`；`Error.kind` 新增 `NotLeader not_leader = 15`，保留所有既有编号。
- Function / Method：PeerError → native::Error 映射；Go 解码。
- Current Behavior：无 NotLeader。
- Target Behavior：服务端编码 NotLeader；其他错误变体/优先级保持；生成脚本只更新目标文件。
- Interface：I2。

### C3：Go 分类与路由

- File：`client/go/internal/compat/errors.go`、`client/go/client/v3/runtime.go`、`client/go/client/v3/kv.go`、`client/go/client/v3/txn.go`（修改）。
- Type / Structure：错误分类；route cache 更新/失效。
- Function / Method：`ClassifyError`、route 获取/更新、KV/Txn 重试路径。
- Current Behavior：无 NotLeader；route 只在 Scheduler 查询时更新。
- Target Behavior：NotLeader 分类为 RefreshMetadata + NotApplied；优先用 leader_store_id 更新 route，缺失时 invalidate 后重取；沿用现有 route sequence/当前路由比对，迟到 hint 不覆盖更新路由；不重放未知写。
- Interface：I3。

### C4：现有语义保持

- File：`server/src/peer.rs`、`server/src/service.rs`、`client/go/internal/compat/errors.go`（修改）。
- Type / Structure：现有 `Unavailable`/`OutcomeUnknown`/`FutureRevision`/参数校验。
- Function / Method：现有匹配与分类。
- Current Behavior：Stage 013 语义。
- Target Behavior：不变；NotLeader 只新增分支，不改变其他错误的分类/优先级。
- Interface：I4。

## Preconditions

- TASK-008 已完成成员收敛；非 leader 可返回 ForwardToLeader；membership 含 PeerNode store_id。
- 现有 `PeerError`/native oneof/Go compat 分类与重试逻辑可定位。
- `client/go/generate.sh` 可重新生成 error 绑定；不修改 Raft proto 的 Go 列表。

## Postconditions

- P1：NotLeader 类型化；leader store 可从 membership 解析。
- P2：gRPC 信封/服务端编码正确；其他错误不变。
- P3：Go 分类/路由/重试安全；不重复写。
- P4：现有 NotAdmitted/OutcomeUnknown/FutureRevision/参数校验语义保持。
- P5：真实 follower 拒绝后 leader 成功；Go test/-race 通过。

## Owns

- C1～C4；`server/src/peer.rs`、`server/src/peer/execution.rs`、`server/src/service.rs`、`protos/kubemeta/error.proto`、`client/go/internal/compat/errors.go`、`client/go/client/v3/{runtime,kv,txn}.go`、生成物。
- 分片权限：`GoNotLeaderRouting`仅拥有client/go内C3/C4源码、目标生成绑定与相关Go行为测试；不得修改Rust/proto/devstart。`RustProtocolValidation`仅拥有C1/C2/C4的Rust源码与server/tests/unit/peer.rs、service.rs及必要真实RPC测试接入；不得修改Go/proto/raft底层。proto tag15与message已落盘，双方只读消费。主agent聚合全部AC证据后统一验收本Contract。

## Does Not Own

- Raft 成形/leader 选举（TASK-008）；心跳（TASK-012）；快照（TASK-010/011）；其他错误语义/参数校验职责；Scheduler。

## Invariants

- NotLeader 是 RefreshMetadata + NotApplied；不重放 OutcomeUnknown。
- ForwardToLeader 在追加前或冲突截断后均未提交，可安全重试。
- 现有错误分类/优先级/参数校验不变。
- 迟到 NotLeader hint 不覆盖更新路由；route sequence 保持。
- Go 生成物只含目标变更；不新增 Raft proto Go 生成。

## Interfaces

- Consumes：`ClientWriteError::ForwardToLeader`、membership PeerNode、现有 native Error/Go compat。
- Produces：`PeerError::NotLeader`、native NotLeader、Go 分类/route 更新。
- I1 Changes：新增 PeerError 变体；写/读屏障映射。
- I2 Changes：error.proto oneof；服务端编码；Go 生成。
- I3 Changes：compat 分类；route 更新/失效；KV/Txn 调用方。
- I4 Changes：其他错误不变。
- Callers：`service` 错误映射；Go client 调用方；现有测试。

## Allowed

- 修改 C1～C4；错误消息、route 更新实现、测试组织由执行者决定。
- Go真实行为验证可新增`client/go/client/v3/not_leader_live_test.go`，由主agent显式连接真实运行的Scheduler/Stores执行；正常Go-only套件不依赖Rust构建，不能使用fake KV/RPC回声或生产测试hook。迟到hint/无hint/未知写分类可按真实cache状态与既有行为回归，不引入新重试预算。
- 运行 `client/go/generate.sh` 生成目标绑定。

## Ask First

- 需要改变 proto 字段/编号、其他错误变体、route 数据结构或重试预算。
- 需要修改 Raft 成形/心跳/Scheduler。

## Forbidden

- 把 NotLeader 归为 OutcomeUnknown 或可重放未知写。
- 改变 NotAdmitted/FutureRevision/参数校验语义。
- 在 node/raft 中依赖 Go/客户端；修改 Scheduler/快照。
- 手工编辑生成物；引入第二套生成流程。普通实现源码在Allowed内正常编辑，生成绑定只由既有脚本产出。

## Verification

- V1：C1 → `server/tests/unit/peer.rs`/execution 的 follower 写/读屏障 NotLeader、leader store 解析。
- V2：C2 → `server/tests/unit/service.rs` 的 native 编码；错误优先级不变；生成物检查。
- V3：C3 → `client/go/client/v3/*_test.go` 的分类/route 更新/重取/不重放；`go test ./...` 与 `-race`。
- V4：C4 → 现有 NotAdmitted/OutcomeUnknown/FutureRevision/参数校验回归。
- V5：C1～C3 → 真实 follower 拒绝后 leader 成功；Go 真实行为证据。
- 架构检查：Node/Raft 无 Go 依赖；生成物只含目标变更。

## Required Evidence

- 修改：peer.rs/peer/execution.rs的NotLeader与client_write_error/屏障拒绝；service.rs编码；error.proto仅新增kind15及NotLeader消息；Go compat.ClassifyError/MapError/LeaderStoreHint、routeCache.applyLeaderHint/invalidateIfCurrent、Client.refreshRouteMetadata与KV/Txn消费；相应真实Peer/TCP/cache/live测试。原regionRoute.seq草稿已移除，不新增路由字段。
- 生成：`client/go/generate.sh`实际exit0，固定protoc31.1；内容仅api/kubemeta/error.pb.go变化，无Raft Go生成、无手改产物。普通Go与race命令在main本次bg_100和CLI更新后bg_102均exit0，live未设环境的Skip不计V5。
- V1/V2/V4：artifact://383的365项Rust回归通过，真实follower写/Advance读拒绝、实际leader Store/peer、无hint、FutureRevision/参数优先级及旧Unknown回归均ok；Go分类写NotApplied、读ReadOnly，均RefreshMetadata，原预算/未知写门禁不变。
- V3/V5：真实默认N=3程序CID1033141286924890097，Region4/leaderPeer6/leaderStore2；`KUBEMETA_LIVE_SCHEDULER=http://127.0.0.1:24880 go test -race ./client/v3 -run '^TestLiveNotLeaderRetry$' -count=1 -v`实际PASS（0.14s）。真实拒写造成TSO空洞后SDK读屏障重路由，再SDK写与Version1验证，无模拟服务/生产hook。
- R3Reviewer普通源码范围correct（0.97），live证据已确认V5可关闭，无未关闭项。Contract deviation：Rust/Go互斥分片接管部分交付，既有接口/tag冻结；无hint迟到失效补当前实例fence，新增模拟/字段拷贝测试已删。错误上游假设none。

## Stop Conditions

- `ForwardToLeader` 无法在写/读路径稳定捕获或语义与 ADR 冲突。
- 现有 Go route/重试结构无法安全更新而不引入重复写。
- 需要修改其他错误语义、proto 编号或 Raft 成形才能完成。
