# Stage: 单节点 Raft 接口与调用流程

**类型**: feat
**日期**: 2026-09-16 — TODO
**状态**: draft
**决策者**: @13eholder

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

> 两份文档已按 ADR-030 细化并冻结（2026-09-16）；实现已完成并通过终审。

## 实现计划

| 文档 | 来源技能 | 说明 |
|------|---------|------|
| [实施计划](./tasks/plan.md) | planning-and-task-breakdown | 计划骨架；待应然文档冻结后填写 |
| [任务清单](./tasks/todo.md) | planning-and-task-breakdown | 清单骨架；待实施计划形成后拆分原子任务 |

---

## Task Contracts（委派执行边界）

> 仅索引需要 `delegated-task-contract` 门禁的可写委派。Contract 正文、状态和 Required Evidence 以对应文件为准；本表只保存前向链接与摘要，不把 Stage 回链写入 Contract。

| Task | Contract | 状态 | Deviation / Evidence |
|------|----------|------|----------------------|

> 当前没有 Task Contract。Contract 首次落盘及每次状态、偏离或证据变化后同步本表。

---

## 实然文档（我们实际做成了什么样）

> TODO：实现完成后填写实际接口、调用流程与行为文档。

| 文档 | 来源技能 | 说明 |
|------|---------|------|

### ADR（必填）

> ADR-030 已接受并实现（2026-09-16 用户指令执行即批准；证据见 [VERIFY](./verify/VERIFY.md)）。

| ADR | 决策内容 | 替代方案 |
|-----|---------|---------|
| [ADR-030：异步调用流程形状与 Router 注册表化重构](./docs/adr/ADR-030-async-flow-shape-and-router-registry.md) | 提案流水线化 + admission 后错误三分支（超时/丢失→OutcomeUnknown、原生确定拒绝→Unavailable）；Peer 退化为可 Clone 句柄（串参构造、删邮箱），Txn/Range 的 raft 侧工作统一由不可取消的完成任务持有 permit 至终结（ff→spawn 间无 await、屏障首次 poll 前 spawn——openraft 未完成消息 ≤ 容量）；Router 持 `HashMap<u64, PeerState{peer, closed}>`（region 显式必填纯精确匹配、删伪出站管道）；读两段分离；D/R 更名 `RaftCommand`/`RaftOutcome`；删 `Served`/`ResponseContext`，outcome 携带 `raft_term`、身份经 `StoreIdentity`；超时进 Config；`region_id` 移出配置、计数器先行装配；fresh-start/零身份为操作者前置条件；验收用 crate 内受控完成 gate 模块单测证明形状，时延比例为非门禁观测 | 保留 actor；PeerState 持 Arc<Peer>；permit 随请求任务（取消窗口残留）；屏障在请求任务内 await；时延比例作门禁；region_id 走配置 |

## 应然 vs 实然差异

> TODO：实现过程中记录每个有意义的偏离；无差异时在封版前显式说明。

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
| 单节点所需 Raft 接口完整可用 | 通过 | 启动/提案/读取/状态应用路径无 `unimplemented!`；44 单元 + 5 集成全绿；release smoke 空目录启动→TCP→SIGINT 退出 0 |
| 启动、提案、读取与状态应用端到端闭环 | 通过 | gate 单测 `test_gate_txn_admission_overlap` 确定性证明流水线形状；16 并发写 revision 唯一；混合读写写后读回一致 |
| 无回归 | 通过 | 既有 3 集成用例仅 `Config::new` 一行适配（region_id 参数移除），语义断言零变化；ResponseHeader/错误码映射与 Stage 004 终态一致 |

→ 详见 [验证记录](./verify/VERIFY.md)

---

## 学习摘要

> TODO：封版时填写，不超过两句话。

- **下次这样做**: TODO
- **下次别这样做**: TODO

---

## 关联

- **上一轮 Stage**: [004-openraft-integration](../004-openraft-integration/STAGE.md)
- **下一轮计划**: TODO
