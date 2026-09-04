# Stage: 进程内 Fake Raft Facade 与 etcd 错误契约

**类型**: feat
**日期**: 2026-09-04 —
**状态**: draft
**决策者**: @13eholder

---

## MISSION（本轮目标）

- **目标**: 实现进程内 fake Raft facade——内部直连完整内存 MVCC 状态机，Service 经 facade 的 propose/apply/读快照路径正常对外提供 KV 服务，返回与 etcd v3.6.5 一致的错误
- **用户**: KubeMeta 开发者——无需部署真实 Raft 集群即可端到端验证 Service 适配层与 MVCC 状态机，并为真实 Raft 接入固定接口形状
- **成功标准**:
  - KV Range/Txn RPC 不再是 `unimplemented!()`，写请求经 facade propose → `MvccStateMachine::apply_txn` → 快照发布，读请求经 `MvccReader`/`MvccSnapshot` 完成
  - facade 接口形状与真实 Raft 接入点一致（proposal、apply 结果、快照读），未来替换为真实 Raft 时 Service 层不变
  - Range/Compact 历史读返回与 etcd 一致的 `ErrCompacted`/`ErrFutureRev`：gRPC `OutOfRange` + 相同消息文本（`etcdserver: mvcc: required revision has been compacted` / `is a future revision`）
  - Compact 推进 compacted revision 水位；水位与状态同 Arc 原子发布
  - `cargo test -p server` 通过，覆盖正常读写与两类错误的转换与传播
- **约束**:
  - facade 是单进程内存直通实现，不引入共识、网络、多副本与持久化
  - 命令以 `TxnCommand` 进入 apply；读路径的 FutureRev/Compacted 判定收敛在掌握 revision 水位的快照边界
  - 错误契约对标 etcd v3.6.5；协议行为以 Kubernetes v1.35.5 实际使用子集为准
- **不做**:
  - 真实 Raft 共识、日志复制、成员管理与网络
  - Watch 事件流、Lease 到期与撤销
  - 物理压缩（删除历史 revision）与持久化、快照恢复

---

## 应然文档（我们计划怎么做）

| 文档 | 来源技能 | 说明 |
|------|---------|------|
| [Stage 002 KV-STATE-MACHINE-DESIGN](../002-project-skeleton-data-model/KV-STATE-MACHINE-DESIGN.md) | api-and-interface-design | RPC 分层、KvStore 边界、apply 顺序与发布/通知约束（§7~§13 为接口形状来源） |
| facade 接口与错误契约设计 | api-and-interface-design | TODO——实现开始前产出 |

---

## 实现计划

| 文档 | 来源技能 | 说明 |
|------|---------|------|
| tasks/plan.md | planning-and-task-breakdown | TODO |
| tasks/todo.md | planning-and-task-breakdown | TODO |

---

## 实然文档（我们实际做成了什么样）

> 实现完成后填充本节。

TODO

### ADR（必填）

TODO

---

## 应然 vs 实然差异

> 实现完成后填写。

TODO

---

## 验证结果

TODO

---

## 学习摘要

> 封版时填写。

TODO

---

## 关联

- **上一轮 Stage**: [002-project-skeleton-data-model](../002-project-skeleton-data-model/STAGE.md)
- **下一轮计划**: 无
