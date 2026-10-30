# 实现计划：启动模块清理

## 概述

先收敛 meta 类型，再迁移启动路径引用，最后把拓扑函数移出 `bootstrap.rs`。每批保持可编译，测试只随类型与模块路径迁移，不放宽断言。

## 适用架构决策

- [ADR-067](../docs/adr/ADR-067-startup-meta-model-and-bootstrap-split.md)：单一 meta 正本、嵌套 `RegionRoute`、bootstrap 分层、启动行为冻结、`KeyRange` 暂缓。

## 任务与检查点

### 阶段 1：类型正本

- TASK-001：Stage、ADR、Spec、Plan/Todo。
- TASK-002：迁移 `Peer`/`Store`/`RegionContext` 与对应 codec、测试。
- TASK-003：迁移嵌套 `RegionRoute`/`Region`/`Interval` 与 `StoreState`。

检查点：`cargo check -p server --tests`；重复类型引用清零；启动/控制面单元测试通过。

### 阶段 2：装配分层

- TASK-004：把拓扑发现、等待、采纳与校验移入 `bootstrap/topology.rs`；更新测试导入。
- TASK-006：迁移 `KeyRange`/`KeyInterval` 到 `meta`，删除旧类型与 `allow(dead_code)`，以回归测试固定 bincode 字节。
- TASK-005：技术债登记、全量验证、链接/INDEX 检查与 Stage 封版。

检查点：`cargo fmt --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo test -p server`、`cargo test -p scheduler`、Go 测试。

## 风险与缓解

| 风险 | 影响 | 缓解 |
|---|---|---|
| `Peer` 与 `peer::Peer` 冲突 | 编译错误或误用 | 只在冲突文件使用 `CommandPeer` 局部别名 |
| 嵌套 `RegionRoute` 漏改字段 | 拓扑校验错位 | 迁移后全量搜索扁平字段访问；启动/加入测试回归 |
| `StoreState` 映射放宽 | 拒绝变为接受 | 保持仅 `Up` 通过，`Unspecified`/未知值失败 |
| 拆分移动函数改变顺序 | 启动行为变化 | 只移动代码与可见性，不改函数体与调用顺序 |
| `KeyRange` 误改 | Raft 日志编码变化 | 本轮明文排除，台账登记 |
