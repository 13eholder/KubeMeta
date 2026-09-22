# 实现计划：Stage 005 单节点 Raft 调用流程（ADR-030 落地）

## 概述

按已冻结的 [ADR-030](../docs/adr/ADR-030-async-flow-shape-and-router-registry.md)、[行为规格](../spec/single-node-raft.md) 与[接口契约](../design/raft-interface-contract.md) 重构调用流程：Peer 从串行 actor 退化为可 Clone 句柄，raft 侧工作（写回执/读屏障）由不可取消的完成任务持有 admission permit 至终结；Router 收敛为注册表 + 精确匹配；D/R 类型更名收敛为 `RaftCommand`/`RaftOutcome`；删除 `Served`/`ResponseContext`（outcome 携带 `raft_term`，身份经 `StoreIdentity`）；`region_id` 移出配置、计数器先行装配；超时与容量进 Config。主模型独占实现，reviewer 终审。

封版说明（2026-09-22）：任务编号及验收沿用本轮既有流程；本计划按 2026-09-16/18 已批准的修订收敛终态描述，历史差异保留在 STAGE 与 VERIFY。新开发规范从后续新 Stage 起适用，不为本轮追补 Task Contract。

## 架构决策（引自 ADR-030，不再重复论证）

- permit 统一由完成任务持有至 raft 侧终结；Txn 的 ff→spawn 之间不得插入 await，Range 的完成任务先于屏障首次 poll spawn。
- admission 后错误三分支：超时/转交丢失→`OutcomeUnknown`；原生确定拒绝→`Unavailable`；成功→裸 outcome。
- 装配顺序计数器先行（局部取首号→同一号建 log_store/Raft/Router/identity→计数器移入 NodeStorage）。
- Region 经注册表精确匹配；缺失/0/未注册统一 miss → `Unavailable`，closed 过滤在锁内；不再有默认 Region 解析。

## 任务列表

### 阶段 1：类型与配置基础
- [x] 任务 1（S）：D/R 类型收敛——`command.rs`/`command/result.rs`/`raft.rs`/`raft/state_machine.rs`；mvcc 返回不含 term 的 MvccApplied/MvccRead，由 raft 组装 outcome 并补 term
- [x] 任务 2（S）：Config——`NodeConfig` 删 region_id、增 `command_timeout_ms`/`admission_permits`（serde 默认）；`Config::new` 五参；`config.toml` 同步

### 检查点 1：cargo check 通过（类型面自洽）
- [x] workspace check 全绿

### 阶段 2：执行路径重构
- [x] 任务 3（M）：`peer.rs` 重写——可 Clone 句柄、串参构造、permit、Txn/Range 完成任务、三分支错误、cfg(test) 受控完成 gate 钩子
- [x] 任务 4（M）：`router.rs` 重写（注册表 + 精确匹配 resolve + deadline）+ `node.rs`（计数器先行装配、`StoreIdentity`、GlobalCtx 收敛）

### 检查点 2：单元测试通过（含 gate 形状证明）
- [x] `cargo test -p server --lib` 全绿

### 阶段 3：服务层与集成
- [x] 任务 5（S）：`service.rs` 三参 `response_header` + KvStore 缓存 identity + `service/kv.rs` 组装点迁移
- [x] 任务 6（M）：测试——gate 模块单测（形状门禁）、config 单测、`tests/server.rs` 适配 + 两个并发业务回归；路由修订后以请求头集成场景验证精确匹配

### 检查点 3：全门禁 + smoke
- [x] fmt / check --all-targets / test --workspace / clippy -D warnings 全绿
- [x] 真实二进制 smoke：空目录启动 → TCP 探活 → SIGINT 退出 0

### 阶段 4：审查与封存
- [x] 任务 7（S）：验证记录写 `verify/VERIFY.md`、STAGE.md 实然/验证表更新
- [x] 任务 8：AdversarialReviewer 对实现 diff 终审，发现项修复后关闭

## 风险与缓解

| 风险 | 影响 | 缓解 |
|---|---|---|
| 完成任务生命周期写错（ff→spawn 间 await / 屏障先 poll） | 有界性承诺失效 | 契约注释 + gate 单测 + reviewer 终审 |
| outcome 增字段漏改构造点 | 编译错/term=0 流出 | raft 的 apply/AppliedView 构造点列入文件清单；mvcc 不持有 term；编译器穷尽检查 |
| gate 钩子泄漏进生产路径 | 污染 | 全部 `#[cfg(test)]`；clippy/check 门禁 |
| 集成测试时序不稳 | 误报 | 业务断言不依赖时序；时延比例仅观测 |

## 待解决问题

无（规格已冻结；用户指示执行即批准）。
