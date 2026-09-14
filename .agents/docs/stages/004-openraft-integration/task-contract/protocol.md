# Task Contract：协议元数据扩展

## Status

COMPLETED

## Task

- ID：protocol
- Result：完成全部 RPC 输入 header、响应 region_id 及 wire 行为测试。

## Authority Sources

- 仓库规则：AGENTS.md（中文文档、业务行为测试）。
- ADR：../docs/adr/ADR-013-proto-routing-metadata.md、ADR-014-node-storage-boundary.md、ADR-015-static-toml-config.md 中相关决定。
- Spec：../spec/adr-interface-integration.md（主代理冻结；用户已选择当前接口与装配范围）。
- Plan：../tasks/plan.md。

## Preconditions

- 主代理已经完成接口决策，执行者不重新设计规格。
- 其他执行者按冻结接口并行写不重叠文件；中途不能用编译失败推翻已声明的接口。
- 原代码没有RegionMeta、真实身份或远端转发，本任务不创建它们。

## Postconditions

只有 proto 文件与新增测试发生变化；公开 schema 与规格完全一致。

## Owns

完成全部 RPC 输入 header、响应 region_id 及 wire 行为测试。

## Does Not Own

spec、contract、ADR、计划及阶段状态、其他执行者文件、最终集成判断，均不属于执行者。

## Invariants

遵守Spec规定的当前行为及权限；不改变旧KV/Range/MVCC语义、不把预留协议能力说成已经支持分布式行为。

## Interfaces

消费规格的 RequestHeader 三个 optional uint64=1/2/3、ResponseHeader optional region_id=5、全部 RPC 输入 header=100。非 RPC 输入辅助 message 不加字段。

## Allowed

`proto/protos/etcd/api/etcdserverpb/rpc.proto`、新建 `proto/tests/routing_metadata.rs`。
可读取所需代码；使用LSP references检查现有Rust导出符号调用点，符号改造按LSP要求执行。局部helper与测试组织可自主决定。

## Ask First

所需变更超出Allowed、需改变冻结接口/依赖版本或发现上游事实不成立，立即向Main报告最小变更，不先编辑。

## Forbidden

不得修改 server、Cargo、build.rs、生成代码或任何文档；不改变已有字段编号/类型；不实现服务或节点身份。
禁止编辑spec/contract或git提交、reset、stash；禁止运行formatter、lint、build、test（并行阶段）。不得另行委派任务。

## Verification

确认所有 RPC 输入均扩展且辅助消息不变。编写 prost round-trip/presence/固定 wire tag 测试；覆盖显式0和u64::MAX。
本批次先完成实现和静态自查，跳过全部运行验证，等待Main统一构建。后续若Main明确授权特定校验才可执行；不得启动全项目格式化或测试。

## Required Evidence

返回实际修改文件、完成的行为、LSP引用检查、静态所有权证据、未运行的验证清单。明确 Contract deviation 与上游假设冲突（无则none）。不要修改本契约状态，由Main验收后更新。

## Stop Conditions

出现权限外文件需求、冻结接口矛盾、需要业务/架构新决定时停止受影响部分并向Main报告。没有完成验证不冒充通过。

## Main 验收记录

- 2026-09-14：主代理接受修正后的实现；仅 rpc.proto 与 routing_metadata.rs 位于执行者修改范围。
- 主代理实际验证：6 个 wire 测试通过；全部 55 个工作区测试通过；严格 Clippy、格式检查和二进制构建通过。
- Contract deviation：执行者未获授权运行单文件 rustfmt/protoc 校验。已制止；本状态表示代码经主代理独立验收，不表示该越权行为合规。
- 上游假设冲突：none。修正宏构造、重复覆盖及 Clippy needless_update 后通过。
- 完整文件和证据：[主代理验收](../verify/adr-interface-integration.md)。
