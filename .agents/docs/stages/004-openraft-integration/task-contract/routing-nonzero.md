# Task Contract：身份元数据非可选化适配

## Status

COMPLETED

## Task

- ID：routing-nonzero
- Result：适配用户人工定稿的 proto（RequestHeader/ResponseHeader 身份字段为非可选标量；ResponseHeader 编号 region_id=3、revision=4、raft_term=5），服务端拒绝语义从「显式指定（含 Some(0)）」改为「任一身份字段非零」。

## Authority Sources

- 用户指令（2026-09-14）：人工修正 proto，修正代码适配；proto 字段定义已由用户定稿，不得再改。
- Spec：`.agents/docs/stages/004-openraft-integration/spec/adr-interface-integration.md` 三次修订、协议契约、当前运行语义。

## Preconditions

- prost 生成类型形状：`RequestHeader { cluster_id: u64, member_id: u64, region_id: u64 }`，`ResponseHeader { cluster_id: u64, member_id: u64, region_id: u64, revision: i64, raft_term: u64 }`（字段顺序以生成物为准）。
- 拒绝消息常量 `explicit routing metadata is not supported` 与 Unimplemented 错误码不变。
- 模块改名由并行任务执行（node_storage.rs→node.rs、lib.rs、server.rs）；kv.rs 的 `crate::node_storage::NodeStorage` 导入行（含测试模块内的第二处）由本任务独占更新为 `crate::node::NodeStorage`。

## Postconditions

- `reject_routing_metadata` 以「任一身份字段非零」为拒绝条件；缺失 header 或三字段全零保持现有请求行为。
- `response_header` 的 region_id 为 0；KV/Txn 业务行为、revision 语义、错误映射不变。
- tests/server.rs 覆盖：固定 field-1 wire 输入（非零身份值）被拒；逐字段非零被拒；全零与缺失 header 可读写；响应 region_id 为 0。
- rpc.proto 的 RequestHeader 注释不再声称 per-field presence。

## Owns

- `server/src/service/kv.rs`（含全部 `crate::node` 导入行更新）。
- `server/tests/server.rs`。
- `rpc.proto` 第 438～440 行 RequestHeader 注释末段的逐字替换（见 Allowed）。

## Does Not Own

- proto 字段定义、编号、类型（用户定稿）。
- node.rs 改名本身及 lib.rs、server.rs；bin/server.rs、config.toml、tests/config.rs；其他任何文件。

## Invariants

- Spec：拒绝消息文本与 Unimplemented 错误码不变；Txn 整树迭代校验结构不变；校验优先于业务转换；MVCC/Peer/Router 不重复校验。
- wire：固定字段号 wire 测试继续使用 header=1、key=2 编码，身份值改为非零（如 region_id=1 → `0x18 0x01`）。
- 禁止以 Option 包装、prost reflection 或 presence 探测恢复旧的 Some(0) 语义。

## Interfaces

- Consumes：用户定稿 proto 的生成类型。
- Produces：除拒绝条件与响应 region_id=0 外，不变的外部 KV/Txn 行为。

## Allowed

- 编辑 `server/src/service/kv.rs`：`reject_routing_metadata` 的非零判断与注释、`response_header` 的 region_id=0、两处 `crate::node::NodeStorage` 导入行。
- 编辑 `server/tests/server.rs`：`request_header` helper 改为 u64 参数及全部调用点（Some(x)/None → x/0）；wire 测试身份值改非零；`region_id` 断言从 None 改为 0；相关注释同步。
- 将 rpc.proto 第 438～440 行：

  ```proto
  // An absent header, or a header with none of its fields set, means that the
  // request carries no routing constraint; presence is tracked per field so that
  // an explicitly specified 0 stays distinguishable from an absent field.
  ```

  逐字替换为：

  ```proto
  // An absent header, or a header whose fields are all zero, means that the
  // request carries no routing constraint; the fields are plain scalars, so
  // a zero value means unspecified and is indistinguishable from an unset field.
  ```

## Ask First

- 生成代码形状与 Preconditions 不符；认为需要改动 proto 字段定义或编号。

## Forbidden

- 运行构建、测试、lint、格式化或代码生成命令。
- 改动 proto 字段、编号、类型或上述注释以外的任何行。
- 改动拒绝消息文本、错误码、KV 业务语义；新增依赖或测试文件。

## Verification

- Main 统一执行：`cargo fmt --all -- --check`、`cargo build --workspace --all-targets`、`cargo test --workspace`、`cargo clippy --workspace --all-targets -- -D warnings` 全部通过。
- Main 核对 diff 仅限 Allowed 文件，41 个首字段与 ResponseHeader 编号未漂移。

## Required Evidence

- 修改文件列表：`server/src/service/kv.rs`、`server/tests/server.rs`、`proto/protos/etcd/api/etcdserverpb/rpc.proto`（仅 438～440 行注释）。
- 语义映射：旧 Some(0) 拒绝用例分别改为 cluster_id=1、member_id=1、region_id=1；其余 Some(x)→x、None→0；wire 固定字段号用例身份值 0x00→0x01。
- Contract deviation：none。
- 与真实代码冲突的上游假设：none。
- Main 统一验收：fmt --check、build --all-targets、test --workspace（50 项通过）、clippy -D warnings 全部通过。

## Stop Conditions

- proto 或生成代码现状与本契约描述不符。
- 满足语义需要改动 proto 字段定义、错误消息或其他任务独占的文件。
