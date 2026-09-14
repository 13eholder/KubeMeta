# Task Contract：CommandMeta 与转换层元数据

## Status

COMPLETED

## Task

- ID：command-meta
- Result：`command.rs` 增加 `CommandMeta`/`PeerCommand`/`PeerOutcome`；`convert.rs` 增加 `command_meta`/`txn_command_meta`（整树身份校验从 kv.rs 迁入，语义不变）。

## Authority Sources

- Spec：`.agents/docs/stages/004-openraft-integration/spec/peer-actor-pipeline.md`（冻结接口与语义不变量）。
- ADR-016：CommandMeta 命名、Proposal 信封、转换边界。
- ADR-013：非零身份在协议边界拒绝；Txn 整树规则。

## Preconditions

- 并行任务 actor-pipeline 拥有 `peer.rs`/`router.rs`/`node.rs`/`server.rs`/`service/kv.rs`，将消费本任务的冻结类型与函数签名；本任务不得触碰这些文件。
- kv.rs 现有 `reject_routing_metadata`/`reject_txn_routing_metadata`/`EXPLICIT_ROUTING_METADATA` 由 actor-pipeline 删除，本任务在 convert.rs 提供等价物。
- `RequestHeader` 三字段为非可选 `u64`，0 即未指定。

## Postconditions

- command.rs 根部新增三个 pub(crate) 类型，形状与 spec 冻结接口逐字一致。
- convert.rs 新增一个常量与两个函数，签名与 spec 逐字一致。
- 既有转换实现（TryFrom 等）与其测试零改动。

## Owns

- `server/src/command.rs`
- `server/src/service/kv/convert.rs`

## Does Not Own

- kv.rs 及 server 下其他任何文件；proto；tests/；Cargo.*。

## Invariants

- 拒绝语义：header 任一身份字段非零 → `Status::unimplemented(EXPLICIT_ROUTING_METADATA)`；缺失或全零 → Ok。
- `txn_command_meta` 校验整棵请求树（根 + success/failure 分支中嵌套的 Range/Put/Delete/Txn），迭代遍历不新增递归栈风险；通过时返回根 header 的转换结果。
- 命令类型保持纯业务语义，不携带 header/meta。

## Interfaces

- Consumes：proto 生成类型 `RequestHeader`、`TxnRequest`、`RequestOp`；command 现有 `TxnCommand`/`RangeCommand`/`TxnOutcome`/`RangeOutcome`。
- Produces（actor-pipeline 消费，逐字冻结）：

```rust
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct CommandMeta { pub cluster_id: u64, pub member_id: u64, pub region_id: u64 }
pub(crate) enum PeerCommand { Txn(TxnCommand), Range(RangeCommand) }
pub(crate) enum PeerOutcome { Txn(TxnOutcome), Range(RangeOutcome) }
pub(crate) const EXPLICIT_ROUTING_METADATA: &str = "explicit routing metadata is not supported";
pub(crate) fn command_meta(header: Option<&RequestHeader>) -> Result<CommandMeta, Status>;
pub(crate) fn txn_command_meta(request: &TxnRequest) -> Result<CommandMeta, Status>;
```

## Allowed

- 编辑 `server/src/command.rs`：根部新增上述三个类型（模块已有 `#![allow(dead_code)]` 惯例）。
- 编辑 `server/src/service/kv/convert.rs`：新增常量与两个函数及所需 import；整树校验逻辑可参考 kv.rs 现有 `reject_txn_routing_metadata` 的迭代写法。

## Ask First

- 认为需要改动既有转换实现或其测试；认为冻结签名需要调整。

## Forbidden

- 运行构建、测试、lint、格式化、代码生成命令。
- 编辑 Allowed 之外的任何文件。
- 改动既有 TryFrom 实现、convert 测试或错误消息文本。

## Verification

- Main 统一执行 fmt --check、build --all-targets、test --workspace、clippy -D warnings。
- Main 核对 diff 仅限两个 Owns 文件，冻结签名逐字一致。

## Required Evidence

- 修改文件列表：`server/src/command.rs`、`server/src/service/kv/convert.rs`；新增符号 `CommandMeta`、`PeerCommand`、`PeerOutcome`、`EXPLICIT_ROUTING_METADATA`、`command_meta`、`txn_command_meta`，与冻结签名逐字一致（Main 复核）。
- Contract deviation：none。
- 与真实代码冲突的上游假设：none。
- Main 统一验收：fmt --check、build --all-targets、test --workspace（52 项通过）、clippy -D warnings 全部通过；Main 调试补充 PeerCommand/PeerOutcome 的 Debug derive。

## Stop Conditions

- kv.rs 现状与 Preconditions 不符；冻结签名无法覆盖真实调用需求。
