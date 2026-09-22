# Stage: 单节点 Raft 接口与调用流程

**类型**: feat
**日期**: 2026-09-16 — 2026-09-22
**状态**: done
**决策者**: @13eholder

**封版裁定**：2026-09-22 用户明确要求结束 Stage 005；开发规范与流程从后续新 Stage 起适用，本轮按既有任务、已接受 ADR 与历史验证记录封版，不追补新式 Task Contract，不引入新增实现。

---

## MISSION（本轮目标）

- **目标**: 完成单节点运行所需的 Raft 接口与端到端调用流程。
- **用户**: KubeMeta 开发者，以及使用 KubeMeta 作为元数据存储的 Kubernetes 控制面。
- **成功标准**: 单节点运行路径所需的 Raft 接口均可用，启动、提案、读取与状态应用形成可验证的端到端闭环；具体接口清单与验收场景在实现前由应然文档冻结。
- **约束**: 仅覆盖单节点；协议与行为对标 Kubernetes v1.35.5 实际使用的 etcd v3.6.5 API 子集；沿用既有模块封装与公开接口边界。
- **不做**: 多节点 Raft RPC、日志复制与选举故障处理，成员变更，多 Region 调度，以及性能优化；骨架阶段不决定实现方式、数据结构或具体流程编排。

→ 详见 [MISSION.md](./MISSION.md)

---

## 应然文档（我们计划怎么做）

| 文档 | 来源技能 | 说明 |
|------|---------|------|
| [spec/single-node-raft.md](./spec/single-node-raft.md) | spec-driven-development | 单节点 Raft 行为范围与验收规范：启动/提案/读取/取消/重启行为、并发形状与有界性、错误面、测试策略与成功标准（已冻结） |
| [design/raft-interface-contract.md](./design/raft-interface-contract.md) | api-and-interface-design | Raft 接口契约与调用边界：冻结符号、调用关系、apply 行为表、资源生命周期、文件清单（已冻结） |

> 两份文档于 2026-09-16 冻结，并按 2026-09-16/18 用户裁定修订；实现与增量验证记录见 VERIFY，2026-09-22 封版时清除遗留的旧路由描述。

## 实现计划

| 文档 | 来源技能 | 说明 |
|------|---------|------|
| [实施计划](./tasks/plan.md) | planning-and-task-breakdown | 既有任务 1–8 完成；按已批准修订收敛终态描述 |
| [任务清单](./tasks/todo.md) | planning-and-task-breakdown | 任务与历史终审记录核对完成；保留原任务编号 |

---

## Task Contracts（委派执行边界）

> 本轮实现由主模型独占完成，未创建独立 Task Contract；下表保留为空。按 2026-09-22 用户裁定，不用新开发流程追补历史契约。

| Task | Contract | 状态 | Deviation / Evidence |
|------|----------|------|----------------------|

> 封版核对：本 Stage 无 `task-contract/` 产物，无待完成或取消的 Contract，因而无取消契约残留处置项；后续新增工作进入新 Stage。

---

## 实然文档（我们实际做成了什么样）

本轮交付单节点、单 Region、单 voter 的 Txn/Range 闭环：

- `NodeStorage` 装配 Raft、Peer 与 Router；首个 Region 为 1，请求头显式指定 Region，Router 精确匹配并过滤 closed。
- Peer 为可 Clone 句柄；Txn admission 后立即把 permit/receiver 移入完成任务，Range 的屏障在完成任务内执行，扫描在请求任务执行。
- MVCC 返回不含 term 的结果，raft 组装 outcome，并在 apply 批次末发布完整视图；身份经 `StoreIdentity` 在 service 构造时缓存。
- 最新请求头行为为零校验纯转换：业务形状合法时，region 缺失/0/未注册 → `Unavailable`，未读身份字段和嵌套头忽略；取代早期默认 Region 与头部拒绝方案。
- 边界不变：空数据目录是操作者前置条件，无快照/恢复/旧目录重启支持；不交付多节点、多 Region 调度或 Compact/Watch/LeaseGrant/Status 业务。

封版时与上述实然一致的长期入口为[架构总览](../../architecture/overview.md)、[模块边界](../../architecture/module-boundaries.md)、[API 子集](../../architecture/api-subset.md)与[请求生命周期](../../architecture/request-flow.md)；这些是持续维护的活文档，本轮历史验收依据仍保存在本 Stage 的 Spec、ADR 与 VERIFY 中。

### ADR（必填）

> ADR-030 已接受并实现（2026-09-16 用户指令执行即批准；证据见 [VERIFY](./verify/VERIFY.md)）。

| ADR | 决策内容 | 替代方案 |
|-----|---------|---------|
| [ADR-030：异步调用流程形状与 Router 注册表化重构](./docs/adr/ADR-030-async-flow-shape-and-router-registry.md) | 提案流水线化 + admission 后错误三分支（超时/丢失→OutcomeUnknown、原生确定拒绝→Unavailable）；Peer 退化为可 Clone 句柄（串参构造、删邮箱），Txn/Range 的 raft 侧工作统一由不可取消的完成任务持有 permit 至终结（ff→spawn 间无 await、屏障首次 poll 前 spawn——openraft 未完成消息 ≤ 容量）；Router 持 `HashMap<u64, PeerState{peer, closed}>`（region 显式必填纯精确匹配、删伪出站管道）；读两段分离；D/R 更名 `RaftCommand`/`RaftOutcome`；删 `Served`/`ResponseContext`，outcome 携带 `raft_term`、身份经 `StoreIdentity`；超时进 Config；`region_id` 移出配置、计数器先行装配；fresh-start/零身份为操作者前置条件；验收用 crate 内受控完成 gate 模块单测证明形状，时延比例为非门禁观测 | 保留 actor；PeerState 持 Arc<Peer>；permit 随请求任务（取消窗口残留）；屏障在请求任务内 await；时延比例作门禁；region_id 走配置 |

## 应然 vs 实然差异

以下差异均已有用户裁定；保留原“是否回溯更新应然文档”字段，不在本次封版改造文档防腐流程。

| 差异 | 应然（计划） | 实然（结果） | 原因 | 是否回溯更新应然文档 |
|------|------------|------------|------|-------------------|
| raft_term 类型边界 | outcome 由 mvcc 构造、raft 补填字段 | mvcc 返回 MvccApplied/MvccRead（不含 term），raft 层组装 outcome | 用户裁定：mvcc 不得感知 raft_term | 是：契约冻结符号与文件清单 |
| Peer 构造位置 | Router::new 内部构造并登记 | NodeStorage 装配构造 Peer（含 permit），Router 仅 register 登记 | 用户裁定：Router 生命周期只含登记/移除 | 是：契约 Router 块与装配序 |
| 代码注释 | 允许引用 ADR 出处 | 全部去除 ADR/spec 引用（62 处，含 Stage 004 遗留），保留技术内容 | AGENTS.md 注释风格原则 | 否：属编码规范非设计 |
| Region 路由契约 | `0` 解析为唯一 open Region | 请求头零校验：command_meta 纯转换，region 缺失/0/未注册统一经精确匹配 miss → Unavailable；未读字段不执法；请求校验收敛 TryFrom 单点 | 用户裁定：接入客户端为自行实现的原生客户端，region 由客户端保证非零 | 是：ADR-030 §3、spec 路由规则与测试清单、契约 Router/service 块 |

---

## 验证结果

| 检查项 | 状态 | 证据 |
|--------|------|------|
| 单节点所需 Raft 接口完整可用 | 通过（历史验证） | 2026-09-18 最新修订：41 单元 + 5 集成全过，fmt/clippy 通过；真实二进制空目录启动→TCP→SIGINT 退出 0，见 VERIFY |
| 启动、提案、读取与状态应用端到端闭环 | 通过（历史验证） | gate 单测证明提案流水线形状；并发条件写 revision 唯一、混合读写写后读回一致；详情及各轮差异见 VERIFY |
| 请求头最新裁定回归 | 通过（历史验证） | 缺失/0/未注册 Region → Unavailable，未读字段不执法；旧头部拒绝语义已被 2026-09-18 同日第二轮取代 |
| 文档收尾与封版一致性 | 通过（2026-09-22） | 19 份文档、45 个相对链接目标及 5 个 Stage 目录/索引一致；8 项任务完成，状态/日期一致；两项独立只读审查通过，详见 VERIFY 文档收尾记录 |

→ 详见 [验证记录](./verify/VERIFY.md)

---

## 学习摘要

- **下次这样做**: 以受控 gate 证明并发形状，并在规范变更时明确生效 Stage 和历史验收依据。
- **下次别这样做**: 不用耗时比例替代流水线证明，也不把旧路由摘要或待填模板当作当前契约。

---

## 关联

- **上一轮 Stage**: [004-openraft-integration](../004-openraft-integration/STAGE.md)
- **下一轮计划**: 由用户另行创建新 Stage，应用新的开发规范与流程；本次不创建下一轮，长期兼容性承诺待另行讨论。
