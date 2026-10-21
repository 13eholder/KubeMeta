# Raft 节点生命周期任务

**版本**：3  
**状态**：TASK-001～TASK-006 已完成；统一 review 与 V01～V05 通过；等待用户确认 Stage 封版。
AC 正文以 [Spec](../spec/raft-node-lifecycle-and-registry.md) 为准。最终对外切换点是 TASK-005；TASK-006 负责全量回归、活文档与残留收口。

## TASK-001：context 静态类型与心跳 DTO 归属

- [x] AC-01：建立 `context` 模块与单 Arc `NodeContext`，迁移 StoreMeta/RegionMeta/PeerNode，消除 peer→node 依赖。
- [x] AC-02：心跳 DTO 由 peer 定义，node 只汇集；描述校验与静态身份门禁不变。
- 验证：[TASK-001 Contract](../task-contract/TASK-001.md)
- 依赖：ADR-061 已接受；Spec 已批准。
- 文件：`server/src/context.rs`、`node/global_ctx.rs`、`node.rs`、`peer.rs`、`raft.rs`、相关测试。

## TASK-002：节点级 TaskSet 与数据任务纳管

- [x] AC-01：新增 TaskSet 并纳管写队列、写完成、读队列、读批次四类任务。
- [x] AC-02：空集唤醒、单消费者、父子登记、稳定归零和 panic/取消语义可验证。
- 验证：[TASK-002 Contract](../task-contract/TASK-002.md)
- 依赖：TASK-001。
- 文件：`server/src/tasks.rs`、`node.rs`、`peer.rs`、`peer/execution.rs`、相关测试。

## TASK-003：启动状态查询与 RaftGroup 窄能力

- [x] AC-01：`SharedStorage::region_has_state` 只返回持久化事实并保留错误来源。
- [x] AC-02：RaftGroup 提供 metrics/client_write_ff/复制 RPC/shutdown 窄接口，生产调用不再依赖 raw `raft()`。
- 验证：[TASK-003 Contract](../task-contract/TASK-003.md)
- 依赖：TASK-002。
- 文件：`raft.rs`、`raft/log_store.rs`、`peer.rs`、`peer/execution.rs`、`server/raft.rs`、相关测试。

## TASK-004：Router 单表与 Node/Peer 生命周期

- [x] AC-01：Router 唯一 `PeerState { peer, ready }`，stage/register 与复制/业务视图正确。
- [x] AC-02：NodeStorage 拥有 new/start(plan)/stop；Peer 拥有 start(mode, deadline)/close/stop。
- [x] AC-03：身份门禁按静态描述与实际 membership 分阶段保留。
- 验证：[TASK-004 Contract](../task-contract/TASK-004.md)
- 依赖：TASK-003。
- 文件：`node/router.rs`、`node.rs`、`peer.rs`、相关测试。

## TASK-005：bootstrap/Server 一次性切换

- [x] AC-01：bootstrap 只构造资源、NodeStorage 与启动计划；Server bind/run 成为唯一公共生命周期。
- [x] AC-02：启动、监督、健康检查、正常停止和运行失败复用同一个聚合收尾。
- [x] AC-03：公共出口与错误边界收口，库内无 anyhow。
- 验证：[TASK-005 Contract](../task-contract/TASK-005.md)
- 依赖：TASK-004。
- 文件：`bootstrap*.rs`、`server.rs`、`server/raft.rs`、`lib.rs`、`bin/server.rs`、相关测试。

## TASK-006：调用方回归与统一收口

- [x] AC-01：全部 fixture/测试迁移到目标生命周期，删除旧入口、raw getter 和实现形状断言。
- [x] AC-02：活文档同步，模块依赖、请求流、错误边界和 OpenRaft 项目策略一致。
- [x] AC-03：完成 V01–V04 统一验证；Spec AC01–AC10 全部有真实验证证据。
- 验证：[TASK-006 Contract](../task-contract/TASK-006.md)
- 依赖：TASK-005。
- 文件：`server/tests/**`、`.agents/docs/architecture/**`、`.agents/docs/conventions/error-handling.md`、`.agents/docs/domain/openraft.md`。
