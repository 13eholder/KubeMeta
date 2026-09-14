# Task Contract：node_storage 模块改名 node

## Status

COMPLETED

## Task

- ID：node-module-rename
- Result：`server/src/node_storage.rs` 重命名为 `server/src/node.rs`，模块声明与导入同步更新；类型名 NodeStorage 与全部行为不变。

## Authority Sources

- 用户指令（2026-09-14）：node_storage.rs 重命名为 node.rs。
- Spec：`.agents/docs/stages/004-openraft-integration/spec/adr-interface-integration.md` 三次修订与 NodeStorage 契约。
- ADR-014：节点级存储层类型名为 NodeStorage，本任务不改变该命名决策。

## Preconditions

- `node_storage` 的引用点共四处：`server/src/lib.rs` 第 3 行 `mod node_storage;`、`server/src/server.rs` 第 13 行、`server/src/service/kv.rs` 第 18 行与第 229 行（测试模块）。
- kv.rs 的两处导入行由并行任务 routing-nonzero 独占更新；本任务不触碰 kv.rs。
- node_storage.rs 未被 git 跟踪，直接移动即可，无需 git mv。

## Postconditions

- `server/src/node.rs` 存在且内容与改名前逐字节一致；`server/src/node_storage.rs` 不存在。
- lib.rs 为 `mod node;`；server.rs 导入 `crate::node::NodeStorage`。
- 类型名、方法、行为零变化。

## Owns

- `server/src/node_storage.rs` → `server/src/node.rs` 的移动；`server/src/lib.rs` 的模块声明行；`server/src/server.rs` 的导入行。

## Does Not Own

- kv.rs（含测试模块导入行，归 routing-nonzero）；service/**、tests、proto、bin；类型重命名。

## Invariants

- ADR-014：类型名 NodeStorage 不变；Server→NodeStorage→Router→Peer 装配关系不变。
- 文件内容除模块路径相关行外逐字节不变。

## Allowed

- 移动 `server/src/node_storage.rs` 为 `server/src/node.rs`。
- 编辑 `server/src/lib.rs` 的 `mod node_storage;` → `mod node;`（保持模块声明按字母序的位置调整）。
- 编辑 `server/src/server.rs` 的导入行为 `crate::node::NodeStorage`。

## Ask First

- 发现 grep 未列出的其他 `node_storage` 引用点。

## Forbidden

- 运行构建、测试、lint、格式化命令。
- 重命名类型 NodeStorage 或改动任何方法、注释、行为。
- 触碰 kv.rs、tests、proto、bin 或任何未列出的文件。

## Verification

- Main 统一执行：fmt --check、build --all-targets、test --workspace、clippy -D warnings 全部通过。
- Main 核对 node.rs 与原 node_storage.rs 内容一致，引用点无遗漏。

## Required Evidence

- 修改文件列表：`server/src/node_storage.rs` → `server/src/node.rs`（md5 e08f2983e9354ca4c64a21329ee81f85 前后一致）、`server/src/lib.rs`、`server/src/server.rs`。
- `node_storage` 全仓引用核对：代码引用仅 kv.rs 两处（routing-nonzero 独占更新）；其余命中均为 Stage 文档历史文本。
- Contract deviation：none。
- 与真实代码冲突的上游假设：none。
- Main 统一验收：fmt --check、build --all-targets、test --workspace（50 项通过）、clippy -D warnings 全部通过。

## Stop Conditions

- 发现未列出的 `node_storage` 引用点；继续需要修改其他任务独占的文件。
