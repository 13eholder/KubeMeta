# Task Contract 批次 A 审查记录（TASK-001～TASK-003）

**日期**：2026-10-21  
**范围**：`task-contract/TASK-001.md`、`TASK-002.md`、`TASK-003.md` 的 READY 门禁。  
**审查方式**：独立 reviewer 只读审查；主 agent 修订后由同一 reviewer 复审。  
**最终结论**：AGREE（confidence 0.98）；三份 Contract 均已置 READY。

## 首轮发现与处置

| Contract | 发现 | 处置 |
|---|---|---|
| TASK-001 | `peer/execution.rs::client_write_error` 仍消费 `crate::raft::PeerNode`，未列入迁移 | C3、I3、V1 补精确文件/符号/调用方，并要求生产旧路径零残留 |
| TASK-002 | 未验证结果消费者互斥；P1 把 permit 获取误称为接纳 | C2/V1 增加两个消费者重叠 fail-fast 与退出后接管；P1 改为接纳门禁并注明由 TASK-004 接线 |
| TASK-003 | raw getter 删除权限在 C2 与 Forbidden/Postcondition 间冲突；`core_stop_reason` 仅限 shutdown 后，无法支撑运行期健康检查 | 本任务删除生产 `raft()`，成形函数改 raft 模块私有访问，测试改 `raft_for_test`；`core_stop_reason` 支持运行期与关闭后，先读 metrics.running_state，core 结束后只读探测最终原因 |

## 复审确认

- TASK-001：单 Arc NodeContext、peer→node 消除、心跳 DTO 归属和过渡期 crate 根 PeerNode 出口由 TASK-005 收口均明确。
- TASK-002：TaskSet 四类任务、空集唤醒、单消费者交接、父子登记、稳定归零、panic/取消语义完整；不要求注入式取消测试。
- TASK-003：`region_has_state`、RaftGroup 窄接口与 OpenRaft 0.9.25 签名一致；健康运行 None、正常停止 Stopped 有真实场景验证。

## 边界

READY 只表示契约可下发实施，不表示代码实现、测试或验收完成。本轮未修改生产代码，未运行构建/测试/注入/冒烟。
