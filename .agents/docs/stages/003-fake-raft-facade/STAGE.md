# Stage: Fake Raft Facade、真实存储语义与 etcd 错误契约

**类型**: feat
**日期**: 2026-09-04 —
**状态**: draft
**决策者**: @13eholder

---
## MISSION（本轮目标）

- **目标**: 实现进程内 fake Raft facade——内部直连完整内存 MVCC 状态机，Service 经 facade 的 propose/apply/读快照路径正常对外提供 KV/Watch/Lease 服务；落地真实 Watch 事件流、Lease 到期与物理压缩，返回与 etcd v3.6.5 一致的错误
- **用户**: KubeMeta 开发者——无需部署真实 Raft 集群即可端到端验证 Service 适配层与 MVCC 状态机，并为真实 Raft 接入固定接口形状
- **成功标准**:
  - KV Range/Txn RPC 不再是 `unimplemented!()`，写请求经 facade propose → `MvccStateMachine::apply_txn` → 快照发布，读请求经 `MvccReader`/`MvccSnapshot` 完成
  - facade 接口形状与真实 Raft 接入点一致（proposal、apply 结果、快照读），未来替换为真实 Raft 时 Service 层不变
  - Range/Compact 历史读返回与 etcd 一致的 `ErrCompacted`/`ErrFutureRev`：gRPC `OutOfRange` + 相同消息文本（`etcdserver: mvcc: required revision has been compacted` / `is a future revision`）
  - Watch：Create/Cancel/Progress 经共享流工作；apply 产生的事件按键范围分发给 watcher；`start_revision` 支持历史回放；过旧的 start_revision 按 etcd 语义返回带 compact_revision 的 canceled WatchResponse；支持 `prev_kv` 与 `progress_notify`
  - Lease：LeaseGrant 创建带 TTL 的 lease；Put 携带 lease 关联；lease 到期自动撤销并按键序逐个删除关联 key（每 key 一个 revision，不破坏单事务单 keyspace change 不变量）
  - Compact：推进 compacted revision 水位并对三个候选后端执行物理裁剪；裁剪后的历史读返回 ErrCompacted
  - `cargo test -p server` 通过，覆盖正常读写、watch 事件流、lease 到期、压缩与两类错误的转换传播
- **约束**:
  - facade 是单进程内存直通实现，不引入共识、网络、多副本与持久化
  - 命令以 `TxnCommand` 进入 apply；读路径的 FutureRev/Compacted 判定收敛在掌握 revision 水位的快照边界
  - 错误契约对标 etcd v3.6.5；协议行为以 Kubernetes v1.35.5 实际使用子集为准
  - Watch/压缩行为在三候选后端上保持同一可观察契约，差分测试继续作为门禁
- **不做**:
  - 真实 Raft 共识、日志复制、成员管理与网络
  - LeaseRevoke/LeaseKeepAlive/LeaseTimeToLive/LeaseLeases 等其他 Lease RPC 的对外服务（Kubernetes 只使用 LeaseGrant；到期撤销是内部行为）
  - 持久化与快照恢复

---

## 应然文档（我们计划怎么做）

| 文档 | 来源技能 | 说明 |
|------|---------|------|
| [Stage 002 KV-STATE-MACHINE-DESIGN](../002-project-skeleton-data-model/KV-STATE-MACHINE-DESIGN.md) | api-and-interface-design | RPC 分层、KvStore 边界、apply 顺序与发布/通知约束（§7~§13 为接口形状来源） |
| [Fake Raft Facade、Watch、Lease 与物理压缩设计](./FACADE-STORAGE-SEMANTICS-DESIGN.md) | api-and-interface-design | facade/Command/Result 边界、etcd 错误、三后端压缩、Watch 有界流与回放、Lease 确定性状态与到期驱动 |

---

## 实现计划

| 文档 | 来源技能 | 说明 |
|------|---------|------|
| [tasks/plan.md](./tasks/plan.md) | planning-and-task-breakdown | 四个可独立验证的薄切片与最终 smoke test |
| [tasks/todo.md](./tasks/todo.md) | planning-and-task-breakdown | Phase 1~4 原子任务与验证清单 |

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
