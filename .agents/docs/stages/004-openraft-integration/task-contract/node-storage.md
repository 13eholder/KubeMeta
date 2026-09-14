# Task Contract：NodeStorage 与服务调用点集成

## Status

COMPLETED

## Task

- ID：node-storage
- Result：保留内部 Router，实现节点级装配、Peer 生命周期归属、协议调用点迁移与定向元数据 fail-closed。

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

Server/KvStore只持Arc<NodeStorage>；NodeStorage持Peer和Router，Router保留请求分发；只有授权server库文件变化。未实现服务不加虚假共享字段。

## Owns

保留内部 Router，实现节点级装配、Peer 生命周期归属、协议调用点迁移与定向元数据 fail-closed。

## Does Not Own

spec、contract、ADR、计划及阶段状态、其他执行者文件、最终集成判断，均不属于执行者。

## Invariants

遵守Spec规定的当前行为及权限；不改变旧KV/Range/MVCC语义、不把预留协议能力说成已经支持分布式行为。

## Interfaces

消费 protocol 的冻结生成字段（header: Option<RequestHeader>，内部三字段 Option<u64>；ResponseHeader.region_id:Option<u64>）。ServerConfig及所有公开Server API不变。NodeStorage::new/txn/range/begin_shutdown/shutdown与规格一致；Router::new接收Arc<Peer>，移除Router关闭职责。

## Allowed

`server/src/node_storage.rs`、`server/src/router.rs`、`server/src/server.rs`、`server/src/lib.rs`、`server/src/service.rs`、`server/src/service/**`、`server/tests/server.rs`。不得修改 peer.rs 或 mvcc。
可读取所需代码；使用LSP references检查现有Rust导出符号调用点，符号改造按LSP要求执行。局部helper与测试组织可自主决定。

## Ask First

所需变更超出Allowed、需改变冻结接口/依赖版本或发现上游事实不成立，立即向Main报告最小变更，不先编辑。

## Forbidden

不得删除或重命名 Router；不得改 Peer/MVCC、bin、Cargo、proto、文档；不得伪造身份、添加RegionMeta/网络/资源占位；不得让执行者重新决定接口、header缺省值或错误语义。
禁止编辑spec/contract或git提交、reset、stash；禁止运行formatter、lint、build、test（并行阶段）。不得另行委派任务。

## Verification

迁移所有服务请求字面量。仅Range/Txn的显式目标按规格拒绝（遍历全部Txn分支、迭代非递归），无副作用；旧KV与取消回归保持。测试通过真正gRPC验证明确目标不被静默忽略。
本批次先完成实现和静态自查，跳过全部运行验证，等待Main统一构建。后续若Main明确授权特定校验才可执行；不得启动全项目格式化或测试。

## Required Evidence

返回实际修改文件、完成的行为、LSP引用检查、静态所有权证据、未运行的验证清单。明确 Contract deviation 与上游假设冲突（无则none）。不要修改本契约状态，由Main验收后更新。

## Stop Conditions

出现权限外文件需求、冻结接口矛盾、需要业务/架构新决定时停止受影响部分并向Main报告。没有完成验证不冒充通过。

## Main 验收记录

- 2026-09-14：主代理逐文件审阅，确认 Server/KvStore 经 NodeStorage 调用内部 Router；Peer/MVCC 未改，调用点均在 Allowed 范围。
- 主代理实际验证：38 个 server 单元回归及 2 个真实 gRPC 集成测试通过；目标拒绝无副作用、原 KV/取消语义保持；完整工作区测试、严格 Clippy、格式检查、构建及实际启动通过。
- Contract deviation：none（未发现架构或文件所有权偏离）。主代理 LSP 曾返回旧文档位置，最终引用边界以当前源码审阅及编译验证为准。
- 上游假设冲突：none。
- 完整文件和证据：[主代理验收](../verify/adr-interface-integration.md)。
