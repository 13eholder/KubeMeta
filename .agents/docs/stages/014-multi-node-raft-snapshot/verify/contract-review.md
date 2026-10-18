# Task Contract 审查记录

**审查者**：ContractReviewer（只读 sub agent）
**审查对象**：TASK-001～014、STAGE、ADR、Spec、interfaces、Plan、Todo
**第一轮结论**：需修正（2026-10-18），提出 B1～B5。

## 第一轮阻断与修正

| ID | 问题 | 修正 |
|---|---|---|
| B1 | TASK-007 缺 `server/src/bootstrap.rs` 写集，peer socket 无法从 `start` 流入 `bootstrap_node`/`Server` | TASK-007 C3/Owns 加入 `bootstrap.rs::start` 接线；Plan 共享文件补 TASK-004 → TASK-005 → TASK-007 接力 |
| B2 | `StateMachine::new -> Self` 无法承载非空 snap 目录具名失败 | 改为 `SnapshotStore::new -> Result<Self, SnapshotStoreError>` + `StateMachine::new(store)`；`create_raft` 映射 `RaftStartError`；Spec/ADR/interfaces/TASK-010 同步 |
| B3 | TASK-008 deadline 来源改动落在未授权的 `bootstrap/node.rs` | TASK-008 C4/Owns 加入 `bootstrap/node.rs` 期限来源；Plan 补 TASK-007 → TASK-008 接力 |
| B4 | Plan F 波次写集互斥断言不成立；TASK-013 依赖与 Contract 不一致 | Plan F 改为 TASK-010 → TASK-012 → TASK-013 顺序；TASK-012 依赖 TASK-010、TASK-013 依赖 TASK-012；todo 同步 |
| B5 | TASK-011 C4 写集包含 TASK-010 的 `state_machine.rs`，与 Owns/Does Not Own 矛盾 | C4 删除 `state_machine.rs`，改为对 TASK-010 行为的集成断言；若暴露缺陷停止并回到 TASK-010 |

## 第一轮非阻断建议

1. STAGE 过期句“Task Contract 尚未创建”：已改为“已创建并索引，待 ContractReviewer 复审”。
2. `NotLeader` 字段统一为 `leader_peer_id`：interfaces/TASK-013 已改。
3. TASK-012 C1 File 补 `server/src/peer.rs`：已补。
4. TASK-010 C5 的 `Config::load` 改为“消费产物”：已改。
5. TASK-004 过渡态 peer socket 处置：已写明由 `bootstrap::start` 持有，TASK-007 前不 listen/不交付。
6. STAGE ADR 审查轮次措辞：已改为“多轮一致，第三轮确认”；TASK-003 增加移除 “exactly one peer” 文案/`expect`。

## 第二轮结论

ContractReviewer 源码级复核 B1～B5 与非阻断项，确认修改落地且未引入新冲突：

> 通过：全部 14 份 Contract 可以 READY。

仅残留两处非阻断文字瑕疵（STAGE 验证表“两轮一致”措辞、plan F 行依赖列），已在复审后顺手统一。结论：14 份 Contract 均为 READY，可交付用户审阅；代码实现仍待用户授权。

