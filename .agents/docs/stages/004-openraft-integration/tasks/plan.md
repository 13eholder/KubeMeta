# 实施计划：ADR-013～015 当前接口与装配

## 授权与范围

用户授权主代理制定 spec/contract 并统一审阅，明确选择当前接口与装配改造。以 [规格](../spec/adr-interface-integration.md) 为准，不实施真实 Raft、Go 客户端、远端路由或未实现业务。

## 依赖与执行

主代理先冻结协议形状、NodeStorage API 与 ServerConfig 不变约束，创建 READY Contract 后并行执行：

| Task | 结果 | 所有权 | 依赖 |
|---|---|---|---|
| protocol | 所有 RPC 输入的 header、响应 region、wire 测试 | proto 源文件与新增 proto 测试 | 已冻结规格 |
| node-storage | NodeStorage 组装、Router 保留、协议调用点迁移 | server 库与现有服务/集成测试 | 规格定义的生成类型，允许依其编写但等待协议落盘后验证 |
| static-config | 固定 TOML 启动与真实二进制配置测试 | Cargo 清单、bin、config.toml、新配置测试 | 既有 ServerConfig 保持不变 |

并行时不运行构建/测试/formatter/lint。共享 Cargo.lock 由 Main 在统一构建时更新；禁止执行者编辑 spec/contract/ADR/Stage。每个 agent 完成后返回文件列表、契约合规证据和未决项，不得自行宣布架构或 Stage 完成。

## 集成验收

1. Main 对照每份契约审阅文件及职责；缺陷回交原 owner，扩大权限须先更新 spec/contract。
2. Main 统一格式化、构建、workspace 测试和 clippy，检查新旧可观察契约。
3. Main 启动真实二进制验证配置监听、TCP 可连接、SIGINT；测试涵盖定向 metadata 拒绝及无副作用。
4. 记录 verify、更新任务和 contract 状态及 Stage 前向索引。ADR-015 标记实现，ADR-013/014 只标本轮已验收范围，不把未来能力标为已完成。

## 风险与控制

- proto 字面量跨文件：唯一 server owner 迁移所有 Rust 服务调用点，协议 owner 不改 server。
- 虚构 Region 身份：无实际身份时 response.region_id=None，明确目标返回 Unimplemented。
- 删除 Router：NodeStorage 持有并调用 Router，生命周期由 NodeStorage 管理。
- 重复资源/假业务：不为未实现共享设施建空类型；保留既有 unsupported 行为。
- 配置污染测试：每个子进程使用独立 cwd，不修改父进程 cwd/环境，不并行占用固定端口。
- 历史文档：不修改已封版 Stage；新行为以本规格和本轮验收为准。

## 后续修订：请求头首字段与测试归属

用户要求 RequestHeader 成为每个请求的第一个字段，且 proto 目录不进行测试。本修订取代上表 protocol 的 header=100/独立 wire 测试结果要求：

- Main 亲自读取协议、生成入口、服务消费者与测试，定位修改；不委派探索或代码审阅。
- request-header-first 执行者仅把 41 个 RPC 输入改为首字段 header=1、顺延业务编号，并删除 proto/tests/routing_metadata.rs。
- request-header-consumer 执行者仅在既有 server 实际 RPC 测试中加入固定 field-1 输入场景。
- 两者文件互斥，可并行编辑；禁止自行验证（包括工作区外），Main 最后统一审阅、编译与测试。
- 原请求 wire 编号不再兼容，必须使用本版生成客户端。响应、RequestHeader 内部字段和辅助消息编号不变。

## Peer actor 化与 Router 邮箱管道（2026-09-14）

用户指示按分工规范执行 actor 迁移；以 [peer-actor-pipeline 规格](../spec/peer-actor-pipeline.md) 为准。两份契约文件互斥，并行执行，禁止构建/测试/格式化，Main 统一验收：

| Task | 结果 | 独占文件 | 依赖 |
|---|---|---|---|
| command-meta | CommandMeta/PeerCommand/PeerOutcome 与转换函数 | command.rs、service/kv/convert.rs | spec 冻结接口 |
| actor-pipeline | Peer actor 化、Router 邮箱与生命周期、NodeStorage 收敛、Service async 接入 | peer.rs、router.rs、node.rs、server.rs、service/kv.rs | command-meta 冻结签名（允许依签名编写，禁止编译验证） |

验收后本轮不提交，等用户人工验收。

## OpenRaft 编译骨架（2026-09-15）

以 [ADR-017](../docs/adr/ADR-017-openraft-skeleton.md) 和 [详细规格](../spec/openraft-skeleton.md) 为准。

1. Main 核对 OpenRaft 0.9.25 本地源码，冻结类型配置、必需方法与不接入运行路径的边界。
2. skeleton-types-network 独占依赖配置、lib 模块声明、raft 入口、rocksdb/net 骨架；skeleton-storage 独占 wal/snapshot/state_machine，按冻结 TypeConfig 并行实现，均跳过验证。
3. Main 在两个执行者最终交付后审阅并统一运行 fmt/check/test/clippy；不得根据进度消息提前验收。
4. Main 记录 verify、同步契约与 Stage；不新增占位测试、不提交，留待用户审阅。
