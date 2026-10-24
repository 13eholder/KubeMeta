# 实现计划：Server 一致性审查与重构

## 概述

按审查报告的依赖顺序实施 19 项修改。主模型直接编辑生产代码、受影响现有测试和文档；不委派实现。先修写结果、快照和持久化，再调整执行与发布模型，最后做机械精简。每批保持可编译，禁止用 shim、空实现或删除业务断言绕过错误。

## 适用架构决策

- [ADR-066](../docs/adr/ADR-066-server-consistency.md)：冻结写结果分类、current 快照、阻塞 I/O、停止顺序、AppliedView、领域边界和配置类型。
- 现有 architecture/invariants 与 OpenRaft 0.9.25 领域事实继续作为行为约束；若实现发现冲突，先修订当前 Stage 的正本再继续。

## 任务与检查点

### 阶段 1：正确性基础

- TASK-001：Stage、审查、ADR 与任务正本。
- TASK-002：写结果确定性与领域错误。
- TASK-003：current 快照原子发布。
- TASK-004：完整持久状态、严格解码与 RocksDB 阻塞边界。
- TASK-005：TaskSet 排空后再关闭 Raft。

检查点：相关现有单元测试、`cargo check -p server --tests`；重点审阅回执、文件发布、回调和停止顺序。

### 阶段 2：执行与发布模型

- TASK-006：MVCC 单后端、死码与无分配键拆分。
- TASK-007：阻塞任务中的流式快照构建。
- TASK-008：AppliedView 补齐 membership。
- TASK-009：Region 心跳隔离及 Scheduler 重复逻辑收敛。

检查点：受影响测试与编译；快照恢复、历史读、心跳 ACK 语义不变。

### 阶段 3：生命周期与边界精简

- TASK-010：读写 CallerLifetime 与固定 worker 收尾复用。
- TASK-011：类型化配置、fs_err 与启动阻塞资源准备。
- TASK-012：中立连接 IO 与统一 socket bind。

检查点：`cargo fmt --check`、`cargo clippy -p server --all-targets -- -D warnings`、`cargo test -p server --lib`。

### 阶段 4：验收

- TASK-013：同步架构活文档，执行包级验证和链接索引检查，交 reviewer 对抗审查并解决全部阻断。

## 风险与缓解

| 风险 | 影响 | 缓解 |
|------|------|------|
| OpenRaft 错误来源不区分 | 写重试安全性 | 写回执保守未知，不用错误名推断未生效 |
| 快照格式与发布同时变化 | 恢复回归 | 先修 current 发布，再改流式编码；复用真实文件单元测试 |
| RocksDB offload 改变调用顺序 | 日志/vote 持久性 | 每次调用等待阻塞结果，写顺序由调用链保持 |
| 停止顺序调整暴露任务未结束 | 关闭悬挂 | TaskSet 必须稳定归零，固定 worker 先 stop/join |
| 大量内部接口迁移 | 调用方遗漏 | 每批编译全部 test target，干净删除旧出口 |

## 验证边界

使用仓库现有单元与集成测试，不新增注入、模拟或冒烟测试。审查发现的行为分支若已有测试则迁移并保留；验证输出只记录本次真实执行结果。最终 reviewer 只读，主模型负责修复和复审闭环。
