# Task Contract：Service 共享辅助函数上移

## Status

COMPLETED

## Task

- ID：service-shared-helpers
- Result：`server_status`、`response_header`、`command_meta`、`EXPLICIT_ROUTING_METADATA` 从 kv 模块上移为 `service.rs` 的 `pub(crate)` 共享项；kv 改为引用。纯移动，零行为变化。

## Authority Sources

- 用户指令（2026-09-14）：server_status、responseHeader 等会被其他 service 使用，全面审查 service.rs 实现并共享。
- Spec：`.agents/docs/stages/004-openraft-integration/spec/peer-actor-pipeline.md` 修订三。

## Preconditions

- `server_status`（kv.rs:80-89）、`response_header`（kv.rs:91-99）为 kv.rs 私有自由函数。
- `command_meta` 与 `EXPLICIT_ROUTING_METADATA`（kv/convert.rs:16-30）为 pub(crate)；`txn_command_meta`（kv/convert.rs:32-60）调用 `command_meta`。
- watch/lease/maintenance 为 stub，各自 TryFrom 与测试保留在原文件，本轮不动。

## Postconditions

- `service.rs` 新增 `pub(crate) const EXPLICIT_ROUTING_METADATA`、`pub(crate) fn command_meta(Option<&RequestHeader>) -> Result<CommandMeta, Status>`、`pub(crate) fn server_status(ServerError) -> Status`、`pub(crate) fn response_header(revision: i64) -> ResponseHeader`；函数体与现实现逐字一致。
- kv.rs 删除 `server_status`、`response_header` 定义，改 `use crate::service::{…}`；kv/convert.rs 删除 `command_meta` 与常量，`txn_command_meta` 改用 `crate::service::command_meta`。
- 全部 49 项既有测试零改动通过；无 dead_code（三个共享项均被 kv 消费）。

## Owns

- `server/src/service.rs`、`server/src/service/kv.rs`、`server/src/service/kv/convert.rs`

## Does Not Own

- watch.rs、lease.rs、maintenance.rs 及其他任何文件；proto；tests/；文档。

## Invariants

- 函数体、映射规则、诊断文本逐字不变；纯移动。
- `txn_command_meta`、`proto_key_value`、`range_response`、`txn_response` 留在 kv。

## Allowed

- 编辑 Owns 三个文件；import 调整。

## Ask First

- 认为需要同时上移其他函数或改动 stub service。

## Forbidden

- 运行构建、测试、lint、格式化命令。
- 改动函数体语义；上移 proto_key_value（无第二消费者）；触碰 Owns 之外文件。

## Verification

- Main 统一执行 fmt --check、build --all-targets、test --workspace、clippy -D warnings。
- Main 核对移动前后函数体逐字一致、无 dead_code。

## Required Evidence

- 修改文件列表：`server/src/service.rs`、`server/src/service/kv.rs`、`server/src/service/kv/convert.rs`；移动符号：`EXPLICIT_ROUTING_METADATA`、`command_meta`、`server_status`、`response_header`。
- Contract deviation：执行者最终交付态丢失了 `EXPLICIT_ROUTING_METADATA` 常量定义与 `command_meta` 的非零拒绝检查（违反「函数体逐字一致」）；且 Main 依据执行者进度消息提前验收，验收快照先于最终写入。tests/server.rs 的定向拒绝回归捕获该缺陷，Main 修复并复验通过。
- 与真实代码冲突的上游假设：none。
- Main 统一验收：函数体逐字一致（Main 复核 service.rs）；fmt/build/test（49 项）/clippy 全过；无 dead_code。

## Stop Conditions

- 现状与 Preconditions 不符；移动导致需要改动 Owns 之外文件。
