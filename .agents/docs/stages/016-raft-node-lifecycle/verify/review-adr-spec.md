# ADR-061 与 Spec 审查记录

**日期**：2026-10-21  
**范围**：Stage 16 ADR-061 与 Spec 的目标态设计，不含代码实施。  
**审查方式**：独立 reviewer 只读对抗审查，主 agent 修订后由同一 reviewer 复审。  
**最终结论**：修订版 AGREE（confidence 0.96）。

## 首轮发现与处置

| 严重度 | 发现 | 处置 |
|---|---|---|
| 阻断 | Spec 未定义 `Peer.close` 与首次 enqueue、Waiting→Admitting、RevisionReject 重入的线性化合同 | R5 增加统一接纳门禁；AC07 增加 close 后 pending 拒绝、已 admission 按真实结果、停止后不产生替换提案、不取消已发送提案/不提前释放 permit |
| 阻断 | AC04 同时要求逐组 ready 和“全部成功才发布 ready”，与 ADR/Spec 的逐组 register 冲突 | AC04 改为每组 start 并核对后发布该组 ready；全部组 ready 后才开放 client 门禁 |
| 阻断 | ADR-033 的接口取代范围不清 | ADR 明确保留空构造、创建与启动分离、不覆盖旧实例原则；取代调用方经 node 根 create/add 分步管理及未登记资源责任，stage 后由 Router 接管并纳入统一停止 |
| 非阻断 | 公共出口清单遗漏 `CONFIG_FILE`、`ConfigLoadError` | ADR D6 与 Spec R8 对齐完整导出清单 |

## 复审结论

reviewer 确认：

- R5/AC07 已明确 close 与 enqueue/admission/requeue 的线性化及停止后的结果分类；
- AC04 与 ADR D4、Spec R4 一致；
- ADR-033 的保留原则、旧接口取代范围和资源接管责任明确；
- ADR D6 与 Spec R8 的公共出口清单一致；
- 未发现剩余阻断问题。

## 复审触发（2026-10-21）

首轮 AGREE 后，代码映射发现三项上游缺口：当前没有 TaskSet、没有 `SharedStorage::region_has_state`、删除 raw `RaftGroup::raft()` 还影响 Peer metrics、PeerExecution 提案与成形路径。ADR/Spec 已补充 D7–D9、R7 和 AC03/AC07/AC09；首轮结论仅适用于修订前版本，当前重新等待 reviewer 对新版本给出结论。

## 缺口补充复审

reviewer 对修订版确认：

- D7/R5/AC07 已明确 TaskSet 的四类任务范围、单消费者交接、空集唤醒、父子登记、锁序与稳定归零；Contract 只需固定实现算法和接口细节。
- D8/R3/R9/AC03 已明确 PeerStartMode 所属、Initialize/Join 分流公式及持久状态查询边界；bootstrap 只生成 plan，NodeStorage 只消费。
- D9/R8/AC09 的窄能力覆盖当前生产消费者：Peer metrics/view、PeerExecution `client_write_ff`、NodeStorage→Peer 复制入口、raft 内部成形、Peer.stop shutdown；无需保留生产 raw getter。
- ADR 保持“提议、等待复审”直到复审通过，未把首轮同意冒充新增决策已批准。
- 非阻断建议“TaskSet 规则不变”已改为“按 D7 建立统一纳管与停止合同”。

最终结论 AGREE，confidence 0.96。ADR-061 随后标为已接受；Spec 标为已批准。

## 契约审查期间的澄清

两批 Contract reviewer 复审时确认两处实现边界的澄清不改变已批准决策：停止顺序明确为 peer listener 退出后再清空 Router 登记；`core_stop_reason` 先读 `metrics.running_state`，core 已结束时用只读探测取得最终原因，可同时服务运行期健康检查与关闭后核对。ADR D5/D9 与 Spec R7/R8 已同步。

本次审查只批准设计与契约派生，不代表实现完成，也不代表 Stage 可以封版。审查未修改文件、未运行构建/测试、未进行注入或冒烟验收。详细设计输入未进入本 workspace 的受控文件集，ADR/Spec 以自身正文为批准依据。
