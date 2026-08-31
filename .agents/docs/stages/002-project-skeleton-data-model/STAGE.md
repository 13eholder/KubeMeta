# Stage: 项目骨架与数据模型定义

**类型**: feat
**日期**: 2026-08-30 —
**状态**: in-progress
**决策者**: @13eholder

---

## MISSION（本轮目标）

- **目标**: 定义 server 项目骨架和内存 MVCC 数据模型，建立 Command、Service、MVCC 的模块边界，为后续接入 Raft 和实现各项 RPC 提供稳定基础
- **用户**: KubeMeta 开发者——获得职责清晰、可独立演进和验证的存储服务基础结构
- **成功标准**:
  - 建立 `command`、`service`、`mvcc` 的项目骨架，模块依赖方向和可见性符合设计文档
  - `State` 与 `KeyIndex` 隐藏在 `mvcc/` 内部，对外只暴露受约束的状态机写能力和不可变快照读能力
  - KeyIndex 的 put/lookup/tombstone 数据模型与 etcd v3.6.5 `server/storage/mvcc/key_index.go` 的目标语义对齐
  - 项目骨架可以编译，现有数据模型测试通过
- **约束**:
  - 本系统唯一服务的上层应用是 Kubernetes v1.35.5，协议与行为对标 etcd v3.6.5
  - 只实现 Kubernetes v1.35.5 实际使用的 etcd API 子集
  - 每个受支持的 MVCC 写事务最多修改一个 key，内部 revision 统一使用 `i64`
  - 当前 Lease 支持限定为 LeaseGrant；LeaseGrant 不修改 MVCC keyspace，不推进 MVCC revision
  - 主体代码由决策者本人编写（古法编程），Agent 仅做辅助与审阅，不擅自修改代码
  - Command 不依赖 proto/tonic，MVCC 不依赖 proto/tonic 或具体 Raft 实现
- **不做**:
  - KV、Lease、Watch、Maintenance Service 的完整业务实现
  - 具体 Raft handle、proposal、ReadIndex 和 apply waiter 接入
  - 持久化、Lease 到期与撤销、Watch 事件流

---

## 当前进展（2026-08-31 核实）

**已完成：**
- `KeyIndex`：put / lookup / tombstone 三个操作已实现，语义已对照 etcd v3.6.5 `key_index.go`
- `split_key`：通用前缀 / CRD 前缀 / 特殊 key 三路拆分，已有单测覆盖
- 已形成 ArcSwap 状态发布、RPC 分层和模块布局设计文档
- 已创建 KV Service trait 骨架，并开始验证内部命令转换与状态机边界

**未完成：**
- 尚未按目标布局拆分 `command/`、`service/` 和 `mvcc/`
- `State`、`KeyIndex` 仍位于单一 `state.rs`，尚未完成实现隐藏和能力式接口
- `MvccStateMachine`、`MvccReader`、`MvccSnapshot` 与 ArcSwap 发布边界尚未落地
- 当前 KV Service 存在未完成逻辑，不属于本 Stage 的完整业务验收范围
- `Generation` 默认空代与 tombstone 的重复删除语义仍待后续数据模型实现确认

---

## 应然文档（我们计划怎么做）

| 文档 | 来源技能 | 说明 |
|------|---------|------|
| [proto/protos/etcd/api/etcdserverpb/rpc.proto](../../../../proto/protos/etcd/api/etcdserverpb/rpc.proto) | — | KV service 契约直接采用 etcd 上游 proto（Range/Put/DeleteRange/Txn/Compact） |
| etcd v3.6.5 `server/storage/mvcc/key_index.go` | — | 数据模型语义基准（外部引用，非本仓文档） |
| [KV-STATE-MACHINE-DESIGN.md](./KV-STATE-MACHINE-DESIGN.md) | api-and-interface-design / consistency-and-durability-verification / documentation-and-adrs | ArcSwap 快照发布、Raft apply 单写模型、RPC 分层与线性一致读设计 |
| [MODULE-LAYOUT-DESIGN.md](./MODULE-LAYOUT-DESIGN.md) | api-and-interface-design / documentation-and-adrs | Command、service、MVCC 的基础数据结构、模块边界和项目布局 |

> KV RPC 契约与 MVCC 语义基准沿用 etcd 上游；Raft 接入后的状态发布和职责边界记录于独立设计讨论文档。

---

## 实现计划

| 文档 | 来源技能 | 说明 |
|------|---------|------|
| 无（手工推进） | — | 决策者古法编程，无 plan/todo 文档 |

---

## 实然文档（我们实际做成了什么样）

> 实现完成后填充本节。

| 文档 | 来源技能 | 说明 |
|------|---------|------|
| TODO | documentation-and-adrs | ADR（必填，每个 Stage 至少一篇） |

### ADR（必填）

| ADR | 决策内容 | 替代方案 |
|-----|---------|---------|
| TODO | — | — |

候选议题（封版时确认）：
- Revision 使用 `i64`：当前支持的 Kubernetes MVCC 写事务最多产生一个 keyspace change，LeaseGrant 不修改 MVCC keyspace
- tombstone 语义对齐 etcd：删除 rev 记入消亡代，再压入空 Generation（已与 v3.6.5 源码核对）
- KeyIndex 两层 OrdMap（prefix/suffix 拆分）而非 etcd 的单层 B-tree——配合 K8S 按资源类型前缀 range 的访问模式

---

## 应然 vs 实然差异

> 实现完成后填写。当前已记录一处过程性偏差：

| 差异 | 应然（计划） | 实然（结果） | 原因 | 是否回溯更新应然文档 |
|------|------------|------------|------|-------------------|
| put 判空时机 | 对齐 etcd：先判空设 created，再变异 | 初版先变异后 `is_empty()`，created 恒为 0；评审发现后已由决策者修复 | 初版实现顺序笔误 | 是（以 etcd 源码为准修复） |
| Stage 范围调整 | 完成 MVCC 数据模型并实现可用的 KV Service | 本 Stage 收敛为定义项目骨架和数据模型，完整 RPC 行为后移 | 先稳定模块边界和状态模型，避免在结构未收敛前堆叠 Raft 与 Service 逻辑 | 是 |

---

## 验证结果

| 检查项 | 状态 | 证据 |
|--------|------|------|
| KeyIndex 数据模型测试 | ✅ | `test_key_index` 历史验证通过（2026-08-30） |
| split_key 数据模型测试 | ✅ | `test_split_key` 历史验证通过（2026-08-30） |
| Command、Service、MVCC 项目骨架 | ⏳ | 待按 `MODULE-LAYOUT-DESIGN.md` 完成重构并通过编译 |
| MVCC 能力式接口与 ArcSwap 快照边界 | ⏳ | 待实现 `MvccStateMachine`、`MvccReader`、`MvccSnapshot` |
| 无回归 | ⏳ | 封版时运行 server crate 测试与静态检查 |

---

## 学习摘要

> 封版时填写。

TODO

---

## 关联

- **上一轮 Stage**: [001-project-deps](../001-project-deps/STAGE.md)
- **下一轮计划**: 无
