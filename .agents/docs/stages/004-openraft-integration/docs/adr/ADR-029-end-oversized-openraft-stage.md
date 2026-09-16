# ADR-029：结束范围过大的 OpenRaft 集成 Stage

## 状态

已接受（2026-09-16）。

## 日期

2026-09-16

## 上下文

Stage 004 以“完全接入 OpenRaft”为目标，但创建时没有冻结可验证的成功标准和明确的不做范围。随后同一 Stage 连续吸收了协议字段、静态配置、NodeStorage、Peer actor、OpenRaft trait 骨架、RocksDB log store、真实单 voter Raft、状态机批次发布、MVCC 视图封装、错误边界和 fail-fast 等多个独立主题。

这些子轮次大多已经实现并验证，但 Stage 总目标仍包含 snapshot/recovery、多节点网络、membership、多 Region 路由以及 Kubernetes 实际需要的 Watch/Lease/Compact 等能力。继续在同一 Stage 追加任务会进一步扩大上下文、增加历史设计互相取代和文档状态漂移，已经不利于正确实现和人工审阅。

## 决定

结束 Stage 004，将状态标记为 `abandoned`，原因是 Stage 范围失控且原始“完全接入”目标没有达成，而不是已实现代码失败。

已完成并通过验证的实现全部保留，不回滚：

- etcd 路由元数据与真实响应身份；
- NodeStorage、Router、Peer actor 与 Proposal mailbox；
- OpenRaft 0.9.25 storage-v2 类型和 trait 接入；
- 一节点一 RocksDB、Region 前缀隔离、同步 WAL/log store；
- 真实单 voter `Raft::new`、initialize、Txn 共识写与 Range 线性读屏障；
- batch-end AppliedView/MvccView 唯一发布点；
- OutcomeUnknown 语义、可信配置解析、anyhow 启动链和 release panic=abort；
- 为近期多 Region、网络、dispatch、snapshot 保留的共享资源所有权。

未完成部分不得继续作为 Stage 004 的增量；后续如实施，必须按单一能力建立更小的新 Stage，并重新给出明确成功标准。

## 与原目标的差距

- 仅支持单 voter，未实现节点间 Raft RPC 和真实 NetworkFactory。
- 未实现 membership 变更、节点加入/移除和多节点选举/复制验证。
- snapshot builder、接收、安装、发布和恢复均未实现；SnapshotPolicy 仍为 Never。
- 不支持旧 data_dir 重启恢复；当前依赖每次启动前 data_dir 不存在或为空的外部保证。
- MVCC 业务状态仍以进程内状态为主，没有完成 snapshot/replay 后的持久恢复闭环。
- SharedStorage、router_sender、outbound_rx 等多 Region/网络资源已保留，但 RegionMeta、dispatch 和多 Region 路由未实现。
- Watch、Lease、Compact 尚未接入真实存储语义；未完成 Kubernetes v1.35.5 所需 etcd API 子集的端到端覆盖。
- 未完成多节点故障注入、恢复一致性、滚动升级和生产上线验证。

## 后果

- Stage 004 不得再接收新任务或增量。
- 当前代码和已接受 ADR 继续作为后续工作的事实基础。
- 历史 Spec、Contract 和 Verify 保留原样，用于解释已完成切片当时的目标和证据；后续 ADR 对旧决定的取代关系继续有效。
- 尚未完成的能力成为独立候选 Stage，不在本文预先创建或排序。
- Stage 004 的终态是 `abandoned`，不能表述为“完全接入 OpenRaft 已完成”。

## 考虑的替代方案

- **继续扩展 Stage 004 直到完整实现**：不采用。范围和文档已经过大，继续追加会放大上下文漂移与审阅成本。
- **将状态标记为 done**：不采用。真实单 voter 路径已完成，但原始“完全接入”目标明显未达成。
- **标记为 split 并立即创建子 Stage**：暂不采用。用户只决定结束当前 Stage，尚未指定下一批 Stage 的边界与优先级。
- **回滚已实现部分**：不采用。现有单 voter 共识路径、存储和边界收敛均已通过测试与真实进程验证，可作为后续基础。

## 关联

- [ADR-017：OpenRaft 骨架](./ADR-017-openraft-skeleton.md)
- [ADR-021：RocksDB 日志存储](./ADR-021-wal-rocksdb-storage.md)
- [ADR-026：StateMachine 装配](./ADR-026-state-machine-assembly.md)
- [ADR-027：错误与 MVCC 边界收敛](./ADR-027-error-mvcc-boundary-convergence.md)
- [ADR-028：可信配置解析与 fail-fast](./ADR-028-configuration-and-fail-fast-simplification.md)
