# Task Contract：关闭协议移除与启动 panic

## Status

COMPLETED

## Task

- ID：shutdown-removal
- Result：移除全部 shutdown 相关功能代码（begin_shutdown/shutdown/drain/join）；bin 启动阶段错误改为直接 panic。

## Authority Sources

- 用户指令（2026-09-14）：shutdown 相关功能代码全去掉；server 启动阶段有 Err 不向上抛，直接 panic。
- Spec：`.agents/docs/stages/004-openraft-integration/spec/peer-actor-pipeline.md` 修订二。

## Preconditions

- 触点（Main 已核实）：node.rs 54～63 两个方法；router.rs `shutdown_tasks` 字段与 init、`begin_shutdown_inner`、`begin_shutdown`、`shutdown`、测试 205/224-225/247-250/277 行的 shutdown 调用及两个 shutdown 用例；server.rs `ServeShutdownGuard`（40～48）、serve 内 guard 与 `node.shutdown()`（73～90）、`mod tests`（仅 test_server_cancellation，测试的正是被移除的取消保护）；kv.rs 测试六处 `node.shutdown().await.unwrap()`（约 361/428/455/486/521/556 行）；bin/server.rs `main() -> Result<...>` 与各 `?`。
- `Server::serve` 公开签名（含 shutdown future 参数）与 `ServerError` 形状不在本轮改动范围。

## Postconditions

- NodeStorage 只剩 `new`/`txn`/`range`；Router 无 shutdown 任何痕迹；`PeerState = { cmd_sender }`；actor 随发送端释放退出。
- bin `main` 不返回 Result：参数、配置、bind、serve 错误 panic，诊断文本（`read config`/`parse config`/`unexpected argument` 等）逐字保留。
- server.rs 无测试模块；router.rs 仅剩 proposal 往返与并发两个测试。

## Owns

- `server/src/node.rs`、`server/src/router.rs`、`server/src/server.rs`、`server/src/service/kv.rs`、`server/src/bin/server.rs`

## Does Not Own

- `peer.rs`（run 循环不变）、`command.rs`、`convert.rs`、proto、`server/tests/**`、`Cargo.*`、`server/config/**`、文档。

## Invariants

- `Server::serve` 签名、`ServerError`、`PeerError` 形状不变；txn/range 行为与错误映射不变。
- 诊断文本逐字不变；panic 退出码非零，config 测试的非零退出与诊断断言不受影响。
- `tests/server.rs`（serve 的 shutdown future 参数保留）与 `tests/config.rs` 零改动且通过。
- Router 保留 `outbound_rx` 字段（去 Mutex 包装），字段级 `#[allow(dead_code)]` 注明「dispatch 循环随 raft 轮次接入」；不持有 JoinHandle。

## Allowed

- 编辑 Owns 五个文件：按 Postconditions 删除/改造；清理因此产生的未使用 import。

## Ask First

- 发现 grep 未列出的 shutdown 触点；认为需要保留某个被移除的行为。

## Forbidden

- 运行构建、测试、lint、格式化命令。
- 改动 PeerError/ServerError 形状、诊断文本、KV/Txn 业务语义；编辑 Owns 之外文件；新增依赖。

## Verification

- Main 统一执行 fmt --check、build --all-targets、test --workspace、clippy -D warnings；真实二进制 smoke（正常监听、TCP、SIGINT 退出 0；配置错误 panic 且诊断在 stderr）。
- Main 核对无 shutdown 残留（全仓 grep）、两个 tests 文件零改动。

## Required Evidence

- 修改文件列表：`server/src/node.rs`、`server/src/router.rs`、`server/src/server.rs`、`server/src/service/kv.rs`、`server/src/bin/server.rs`；删除符号见契约执行回执（begin_shutdown/shutdown 全链、ServeShutdownGuard、shutdown_tasks、PeerState.task 等）。
- Contract deviation：none。
- 与真实代码冲突的上游假设：none。
- Main 统一验收：无 shutdown 残留（全仓 grep）；fmt/build/test（49 项）/clippy 全过；smoke 正常路径 SIGINT 退出 0、缺配置 panic 退出 101 且诊断完整。

## Stop Conditions

- 发现未列出的 shutdown 触点或需要改动 Owns 之外文件。
