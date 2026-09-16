# Task Contract：peer-error-semantics

## Status

COMPLETED

## Task

- ID：peer-error-semantics
- Result：请求面只返回 PeerError，并正确区分未入队、结果未知和内部不变量失败。

## Authority Sources

- Repository policy：仓库 AGENTS 分工规范，Main 亲自执行，不委派。
- ADR：`../docs/adr/ADR-027-error-mvcc-boundary-convergence.md` §2/§4。
- Spec：`../spec/error-mvcc-boundary-convergence.md`「请求错误语义」。
- Depends on：shared-storage-boundary COMPLETED。

## Preconditions

- NodeStorage 已持 SharedStorage，存储装配接口稳定。
- client_write_ff 成功表示请求已进入 OpenRaft admission；Range 永不入日志。
- MvccView/AppliedView 接口已稳定。

## Postconditions

- NodeStorage::txn/range 返回 PeerError；Service 直接穷举 PeerError。
- PeerError 新增 InvariantViolation。
- mailbox send 失败为 Unavailable；Txn 回执关闭为 OutcomeUnknown；Range 回执关闭为 Unavailable。
- 错误 outcome、读屏障后视图落后等路径返回 InvariantViolation/Internal。

## Owns

- `server/src/peer.rs`
- `server/src/router.rs`
- `server/src/node.rs` 中 txn/range 返回签名与包装
- `server/src/service.rs` 的请求错误映射及相关测试

## Does Not Own

- Server 生命周期错误、anyhow/Cargo、存储实现、MVCC、配置路径、proto、snapshot/network。

## Invariants

- ADR-013/027：提交前拒绝与提交后结果未知可观察地区分。
- FutureRevision 文本和 OutOfRange 映射不变；RegionMismatch 为 Internal。
- Router map 锁内只查表/clone sender，锁外 send/await。

## Interfaces

- Consumes：PeerCommand/PeerOutcome、Served、MvccView 读取、SharedStorage 完成后的 NodeStorage。
- Produces：冻结 PeerError 五变体；`peer_status(PeerError) -> Status`；Node 请求签名。

## Allowed

- 在 Owns 内重组 submit/txn/range 错误分类，增加高价值行为测试。
- 为测试构造回执关闭或不变量路径，但不得 mock 共识成功。

## Ask First

- 需要增加 PeerError 变体、改变 gRPC code/text、改变 Proposal/Served 外形或修改 timeout 数值。

## Forbidden

- 用 Unavailable 表示 InvariantViolation；把 Txn 回执关闭解释成确定未执行。
- 修改 ServerError、Cargo、存储/MVCC、协议或文档。
- 新增重试、幂等键、自动恢复或监控范围。

## Verification

- 行为测试：Txn reply closed→DeadlineExceeded；Range reply closed→Unavailable；不变量→Internal。
- 既有真实 Txn/Range、CAS、FutureRevision、RegionMismatch 测试保持。
- 静态检查 Node 请求路径不再引用 ServerError，service 请求映射不匹配生命周期错误。

- 修改文件列表：`server/src/peer.rs`（PeerError 五变体、Txn 配对与屏障落后转 InvariantViolation）、`server/src/router.rs`（回执关闭按命令区分、配对不变量、cfg(test) `new_with_actor`）、`server/src/node.rs`（txn/range 直接返回 PeerError）、`server/src/service.rs`（`peer_status` 取代 `server_status`）、`server/src/service/kv.rs`（消费 peer_status）。
- 错误矩阵测试：`test_txn_receipt_closed_reports_outcome_unknown`（DeadlineExceeded 语义源）、`test_range_receipt_closed_reports_unavailable`、`test_txn_wrong_outcome_invariant_violation`、`test_range_wrong_outcome_invariant_violation`、peer `test_barrier_view_lag_invariant_violation`（真实 Raft + 陈旧 ViewReader 构造）、`test_peer_errors_map_to_grpc_status`（五变体 gRPC 码与文本）。
- 依赖检查：请求路径（peer/router/node/service/kv）签名与 match 均无 ServerError；ServerError::Peer 变体随后续 lifecycle Task 删除。
- Contract deviation：Router `peers` RwLock 中毒保持 `Unavailable`（不在 spec 冻结的 InvariantViolation 清单内；且中毒时请求确实未进入 Peer，语义自洽）；`new_with_actor` 为 cfg(test) 故障注入构造器，不伪造共识成功。
- 上游假设冲突：none。

## Stop Conditions

- 无法判断 command 是否为状态变更；OpenRaft admission 语义与前置事实冲突；需要修改 Server 生命周期或 proto 才能完成。
