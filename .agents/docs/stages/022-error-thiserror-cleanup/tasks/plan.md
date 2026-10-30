# 实现计划：手写 Error 收敛

## 概述

先把 cleanup 链格式从 wrapper 下沉到 `RunFailure`，再给三个 wrapper 加 thiserror derive，最后用 rg 与全量测试确认行为不变。

## 适用架构决策

- [ADR-069](../docs/adr/ADR-069-manual-error-thiserror.md)：透明 wrapper、cleanup 格式下沉、RemoteRejection 直接派生、Display-only 类型不改。

## 任务与检查点

### 阶段 1：wrapper 与格式

- TASK-001：Stage、ADR、Spec、Plan/Todo。
- TASK-002：`BindError`、`RunError` 改透明 derive；cleanup 链格式移入 `RunFailure::Cleanup`。
- TASK-003：`RemoteRejection` 直接派生；全仓手写 Error 清零检查。

检查点：`cargo check -p server --tests`；`test_cleanup_failure_preserves_primary_and_cleanup_sources` 通过。

### 阶段 2：验证与封版

- TASK-004：全量格式、Clippy、Server/Scheduler/Go 测试、链接与 INDEX 检查、Stage 封版。

## 风险与缓解

| 风险 | 影响 | 缓解 |
|---|---|---|
| `#[error(transparent)]` 对具名单字段不生效 | 编译失败 | 改用元组结构体并同步构造点；先编译小步验证 |
| cleanup 链重复/顺序变化 | 错误文本回归 | 辅助函数逐条复刻旧循环；保留现有断言 |
| source 下转型偏移 | 调用方行为变化 | transparent 只转发，不改 `RunFailure::source`；跑 source 测试 |
| 误把 Display-only 类型改成 Error | 无意义 API 扩张 | Spec 明确非目标，审查 rg 结果 |
