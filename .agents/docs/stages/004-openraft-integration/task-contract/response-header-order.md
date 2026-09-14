# Task Contract：ResponseHeader 身份字段顺序修正

## Status

COMPLETED

## Task

- ID：response-header-order
- Result：将 ResponseHeader 中 region_id 的注释与字段声明移到 member_id 声明的下一行，使身份三元组 cluster_id、member_id、region_id 连续声明，与 RequestHeader 的字段顺序一致。

## Authority Sources

- 用户指令：2026-09-14 验收反馈——region_id、cluster_id、member_id 必须在 header 中连续存在，ResponseHeader 的 region_id 位于 member_id 下一行，系统设计保持统一。
- Spec：`.agents/docs/stages/004-openraft-integration/spec/adr-interface-integration.md` 协议契约「字段」小节（含二次修订）。
- ADR：`.agents/docs/stages/004-openraft-integration/docs/adr/ADR-013-proto-routing-metadata.md`——保留已有响应字段的编号、类型及原有业务含义。

## Preconditions

- 全部 41 个 RPC 输入 message 均以 `RequestHeader header = 1;` 为首字段，辅助 message 无 header；Main 已逐项核对，不在本任务范围。
- ResponseHeader 当前声明顺序为 cluster_id=1、member_id=2、revision=3、raft_term=4、region_id=5。
- 代码生成沿用 proto/build.rs；生成物不入库、不手工修改。

## Postconditions

- ResponseHeader 源码声明顺序为 cluster_id=1、member_id=2、region_id=5、revision=3、raft_term=4，region_id 的两行注释随字段一起移动且内容不变。
- 全部字段编号、类型、optional presence 与 wire 格式保持不变。

## Owns

- `proto/protos/etcd/api/etcdserverpb/rpc.proto` 中 ResponseHeader 块内 region_id 声明的位置。

## Does Not Own

- RequestHeader、业务字段及其他任何 message；server 代码与测试；构建产物；构建、测试、lint 与格式化。

## Invariants

- ADR-013/Spec：revision=3、raft_term=4 等既有字段的编号、类型、含义不变；region_id 保持编号 5 且保持 optional。
- 本次仅为源码声明顺序调整，wire 编码结果逐字节不变。

## Interfaces

- Consumes：用户验收反馈与 Spec 二次修订。
- Produces：仅声明顺序变化的 rpc.proto。

## Allowed

- 在 `proto/protos/etcd/api/etcdserverpb/rpc.proto` 中移动 ResponseHeader 的 region_id 注释行与字段行到 member_id 声明之后。

## Ask First

- 任何超出上述位置的编辑；任何字段编号、类型或 presence 的变更。

## Forbidden

- 运行 cargo build/test/clippy/fmt、protoc 或任何代码生成命令。
- 修改除上述移动外的任何文件或任何行，包括「顺手」整理 ResponseHeader 其他行。
- 新增、删除或修改注释文本内容。

## Verification

- Main 核对 diff 仅限 ResponseHeader 块内的移动。
- Main 统一执行：`cargo fmt --all -- --check`、`cargo test --workspace`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo build --workspace --all-targets` 全部通过。

## Required Evidence

- 修改文件列表：`proto/protos/etcd/api/etcdserverpb/rpc.proto`（唯一）。
- 移动前后 ResponseHeader 块：移动前 cluster_id=1、member_id=2、revision=3、raft_term=4、region_id=5；移动后 cluster_id=1、member_id=2、region_id=5、revision=3、raft_term=4。Main 直接读取文件复核一致。
- Contract deviation：none。
- 与真实代码冲突的上游假设：none。
- Main 统一验收：fmt --check、build --all-targets、test --workspace（49 项通过）、clippy -D warnings 全部通过。

## Stop Conditions

- ResponseHeader 现状与 Preconditions 描述不符。
- 满足顺序要求需要改动字段编号、类型或 presence。
- 用户指令、Spec 与 ADR-013 之间出现冲突。
