# Task Contract：Service 错误边界统一为 ServerError

## Status

COMPLETED

## Task

- ID：service-error-boundary
- Result：NodeStorage 的 txn/range/shutdown 返回 `Result<_, ServerError>`；kv.rs 只处理 ServerError；server.rs 去掉重复的 PeerError 包装。

## Authority Sources

- 用户指令（2026-09-14）：ServerError 已统一错误类型，service 里应只处理 ServerError 而不是 PeerError。
- Spec：`.agents/docs/stages/004-openraft-integration/spec/peer-actor-pipeline.md`（修订段与冻结接口）。

## Preconditions

- `ServerError`（server.rs）现有变体：`Bind(std::io::Error)`、`LocalAddress(std::io::Error)`、`Transport(tonic::transport::Error)`、`PeerUnavailable(#[source] PeerError)`；公开形状不变。
- kv.rs 当前：`use crate::peer::PeerError;`，`peer_status(PeerError) -> Status` 三变体映射（Unavailable→unavailable、FutureRevision→out_of_range、RegionMismatch→internal），`node.range/txn(...).map_err(peer_status)`。
- server.rs 第 86 行：`node.shutdown().await.map_err(ServerError::PeerUnavailable)`；其测试 `test_server_cancellation` 断言 `assert_eq!(error, PeerError::Unavailable)`。
- router.rs/peer.rs 内部继续使用 PeerError，不在本轮改动范围。

## Postconditions

- node.rs：`txn`/`range`/`shutdown` 返回 `Result<_, ServerError>`，内部以 `ServerError::PeerUnavailable` 包裹 Router 的 PeerError；`begin_shutdown` 不变。
- kv.rs：`peer_status` 更名为 `server_status(error: ServerError) -> Status`——`PeerUnavailable(peer)` 内层按既有三变体规则映射；其余变体（执行路径不可达）兜底 `Status::internal`；kv.rs 不再 `use crate::peer::PeerError` 作为输入类型（内层解包变体匹配除外）。
- server.rs：serve 末尾直接使用 `node.shutdown().await`；测试断言改为匹配 `ServerError::PeerUnavailable(PeerError::Unavailable)`（ServerError 含 io::Error，不可 derive PartialEq）。

## Owns

- `server/src/node.rs`、`server/src/service/kv.rs`、`server/src/server.rs`

## Does Not Own

- `peer.rs`、`router.rs`、`command.rs`、`convert.rs`；proto；tests/；文档。

## Invariants

- ServerError 公开变体与 `#[source]` 结构不变；PeerError 类型与变体不变。
- Status 映射规则逐点不变；KV/Txn 行为、测试断言的行为语义不变。

## Allowed

- 编辑 Owns 三个文件；kv.rs 测试如引用被改符号则同步适配（仅签名/类型层面）。

## Ask First

- 认为需要拍平 ServerError（把 PeerError 变体提升为同级）或改动公开 API。

## Forbidden

- 运行构建、测试、lint、格式化命令。
- 改动 PeerError/Router；改动 Status 映射的目标 code 或消息文本；新增依赖。

## Verification

- Main 统一执行 fmt --check、build --all-targets、test --workspace、clippy -D warnings。
- Main 核对 kv.rs 的错误输入类型为 ServerError、server.rs 无重复包装、测试断言更新。

## Required Evidence

- 修改文件列表：`server/src/node.rs`、`server/src/service/kv.rs`、`server/src/server.rs`。
- Contract deviation：none。
- 与真实代码冲突的上游假设：none。
- Main 统一验收：fmt --check、build --all-targets、test --workspace（52 项通过）、clippy -D warnings 全部通过；kv.rs 错误输入类型、server.rs 去包装、测试断言更新均复核一致。

## Stop Conditions

- 现状与 Preconditions 不符；满足要求需要改动 Owns 之外文件。
