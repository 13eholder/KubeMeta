# 实施计划：Raft 节点生命周期与单注册表

**版本**：3
**状态**：TASK-001～TASK-006 已实施并验收；统一 reviewer 最终 AGREE；等待用户确认 Stage 封版。

本计划只安排 Stage 16 的设计交付和后续实施门禁。权威行为见 [Spec](../spec/raft-node-lifecycle-and-registry.md)，架构决策见 [ADR-061](../docs/adr/ADR-061-node-storage-lifecycle-router-and-context.md)。

## 阶段

| 阶段 | 工作 | 交付 | 门禁 |
|---|---|---|---|
| A | 设计审查 | ADR-061 + Spec 经独立 reviewer 讨论一致 | 所有阻断问题关闭；ADR 已接受、Spec 已批准 |
| B | 契约派生 | TASK-001～TASK-006 全部落盘为 DRAFT | 六份 Contract 均完整映射 Task AC、权限和验证 |
| C | 分批契约审查 | 批次 A（TASK-001～003）与批次 B（TASK-004～006）分别交给两个独立 reviewer | 两批均达成一致；六份 Contract 统一 READY |
| D | 实施 | TASK-001～TASK-006 顺序执行；代码、测试、活文档与统一验证收口 | 已完成：六份 Contract COMPLETED，统一 review 最终 AGREE，V01～V05 通过 |

## 设计交付顺序

1. 建立 Stage 16 骨架、ADR-061、Spec 和索引。
2. 提交 ADR+SPEC 给第一轮 reviewer；按发现修订，直至 reviewer 明确同意。
3. 将实施边界拆成 TASK-001～TASK-006 并全部落盘为 DRAFT。
4. 待全部 Contract 完成后，按两批并行提交独立 reviewer：
   - 批次 A：TASK-001～TASK-003（静态上下文、TaskSet、启动状态与 Raft 窄能力）；
   - 批次 B：TASK-004～TASK-006（Router/Node/Peer 生命周期、bootstrap/Server 切换、回归收口）。
5. 根据两批 reviewer 意见修订并复审，直至两批均无阻断问题；统一将六份 Contract 置为 READY。
6. 更新 Stage 索引、审查证据和状态；不封版。

## 实施顺序

1. TASK-001：context 静态类型、NodeContext 与心跳 DTO 归属。
2. TASK-002：节点级 TaskSet 与四类数据任务纳管。
3. TASK-003：本地启动状态查询与 RaftGroup 窄能力。
4. TASK-004：Router 单表与 NodeStorage/Peer 生命周期。
5. TASK-005：bootstrap/Server/public API 一次性切换。
6. TASK-006：调用方、回归、活文档与统一验证收口。

## 风险与检查点

| 风险 | 处理 |
|---|---|
| stage 阶段强制完整 membership，阻塞 fresh-start | 构造/stage 只做静态描述核对；start 返回/register 才核对实际 membership |
| Router 单表与不变量三阶段门禁冲突 | 同一 PeerState 的 stage（复制可见）与 register（业务 ready）分阶段，不增第二表 |
| PeerStartMode 成为长期状态 | 只放在启动计划和 `Peer::start` 参数 |
| bootstrap 重新取得启动权 | bootstrap 仅构造 NodeStorage+plan；NodeStorage.start 是唯一 Peer 启动入口 |
| READY Contract 被误当实现完成 | Stage 保持 in-progress；封版需代码与 Contract COMPLETED |

## 验证边界

设计交付通过文档链接、索引、ADR/SPEC/Contract 一致性与 reviewer 结论检查；实施阶段六份 Contract 均完成真实验证。最终门禁通过：server 204 passed、workspace 375 passed、clippy 0 warnings、全仓 nightly fmt 通过；V01～V05 与 AC01～AC10 证据见 Stage 最终验收记录。
