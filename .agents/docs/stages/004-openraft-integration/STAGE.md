# Stage: 完全接入 OpenRaft

**类型**: feat
**日期**: 2026-09-08 — 2026-09-16
**状态**: abandoned
**决策者**: @13eholder

---

## MISSION（本轮目标）

- **目标**: 完全接入 OpenRaft，以真实 Raft 共识路径取代当前进程内 fake facade。
- **用户**: KubeMeta 开发者与使用 KubeMeta 作为元数据存储的 Kubernetes 控制面。
- **成功标准**: 创建时未冻结；“完全接入”隐含 snapshot/recovery、多节点复制、membership、多 Region 与 Kubernetes 所需 etcd API 子集均可运行。
- **约束**: 对标 Kubernetes v1.35.5 实际使用的 etcd v3.6.5 API 子集。
- **不做**: 创建时未明确；这是 Stage 持续吸收独立主题并最终范围失控的主要原因之一。

## 结束原因、已实现部分与目标差距

2026-09-16，用户决定结束本 Stage。终态为 `abandoned`：原因是 Stage 范围过大且原始“完全接入
OpenRaft”目标没有完成，不是已实现代码失败。当前成果全部保留，不回滚；未完成能力不得继续作为
Stage 004 增量，未来如实施必须建立边界更小、成功标准明确的新 Stage。

### 结束原因

- Stage 创建时以“完全接入”为目标，但成功标准和不做范围一直未冻结。
- 同一 Stage 先后吸收协议、配置、actor、存储、共识、状态机、MVCC、错误边界与 fail-fast，历史
  Spec/ADR 多次互相取代，人工审阅和概念一致性成本持续上升。
- 真实单 voter 路径已经形成可用基础；继续把 snapshot、recovery、网络、membership 和多 Region
  放在同一 Stage 中，不再是可控的交付单元。

### 已实现并保留

| 能力 | 实然 |
|------|------|
| 协议与身份 | etcd 路由元数据、真实 ResponseHeader 身份/revision/raft term |
| 节点结构 | NodeStorage、Router、Peer actor、Proposal mailbox、GlobalCtx |
| 日志存储 | 一节点一 RocksDB、Region 前缀隔离、同步 WriteBatch/WAL、serde+bincode |
| 共识读写 | OpenRaft 0.9.25 单 voter `Raft::new`/initialize、Txn 共识写、Range ReadIndex |
| 状态机 | batch-end AppliedView/MvccView 唯一 ArcSwap 发布，revision/applied/membership 同源 |
| 结果语义 | admission 前 Unavailable、admission 后 OutcomeUnknown/DeadlineExceeded |
| 启动边界 | 分层可信配置、anyhow cause chain、release `panic = "abort"` |
| 后续资源 | SharedStorage、NodeStorage ctx/storage、router_sender、outbound_rx、snap_dir 均保留 |

### 与“完全接入 OpenRaft”的差距

| 原目标所需能力 | 当前实然 | 差距 |
|----------------|----------|------|
| 多节点共识 | 仅单 voter；NetworkFactory 对远端返回诚实错误 | 缺节点间 Raft RPC、复制、选举与故障验证 |
| 成员管理 | 只在 fresh-start initialize 单成员 | 缺 join/remove、membership change 和滚动变更 |
| 快照与恢复 | SnapshotPolicy::Never，snapshot trait 方法仍未实现 | 缺构建、发布、传输、安装和恢复 |
| 重启恢复 | 依赖每次启动前 data_dir 不存在或为空 | 缺旧日志/MVCC/membership 的一致恢复闭环 |
| 多 Region | 共享资源和前缀布局已保留，只注册一个 Region | 缺 RegionMeta、dispatch、路由与多组生命周期 |
| Kubernetes etcd API 子集 | Txn/Range 核心路径可用 | Watch、Lease、Compact 尚无真实存储语义 |
| 生产容错 | 单机 smoke、回归和静态门禁通过 | 缺多节点故障注入、恢复一致性、滚动升级与上线证据 |

结束决定和保留/未完成边界详见
[ADR-029](./docs/adr/ADR-029-end-oversized-openraft-stage.md)。


---

## 应然文档（我们计划怎么做）

> 表中包含本 Stage 历次应然设计；后续 ADR 对早期决定的取代关系以正文为准。Stage 已结束，不再追加实施规格。

| 文档 | 来源技能 | 说明 |
|------|---------|------|
| [astra-design](./astra-design.md) | documentation-and-adrs、api-and-interface-design、source-driven-development | OpenRaft v0.9.25 单节点完整流程、rust-rocksdb 日志存储、状态机与快照恢复、面向 multi-raft 的元数据及验收设计 |
| [kimi-design](./kimi-design.md) | api-and-interface-design、documentation-and-adrs | OpenRaft v0.9.25 接入设计：类型配置与全量命令信封、RocksDB 单实例多 CF 布局、状态机与快照、单节点全流程、multi-raft 元数据规划、风险与验证矩阵 |
| [ADR 接口与装配规格](./spec/adr-interface-integration.md) | spec-driven-development、api-and-interface-design | 用户选定的本轮实施范围；主代理冻结协议、NodeStorage 与静态配置接口，不扩展分布式能力 |
| [OpenRaft 骨架规格](./spec/openraft-skeleton.md) | spec-driven-development | 用户授权的空结构体与真实 trait 签名；仅编译接入，不改变运行路径 |
| [log 存储轮规格](./spec/log-store-fresh-start.md) | spec-driven-development | RaftLogStore/RocksDb 真实实现、serde+bincode 编码、fresh-start 配置五字段与装配；不接 Raft::new，不写新测试 |
| [StateMachine 轮规格](./spec/state-machine-assembly.md) | spec-driven-development | Raft 装配、AppliedView 批次发布、Peer 演进 client_write/ReadIndex、响应头真实化 |
| [ADR-027 边界收敛规格](./spec/error-mvcc-boundary-convergence.md) | spec-driven-development、api-and-interface-design | opaque MvccView、共享存储错误边界、请求/生命周期错误分面、路径与 bootstrap 语义 |
| [ADR-028 可信配置与 fail-fast 规格](./spec/configuration-and-fail-fast-simplification.md) | spec-driven-development | 分层可信配置、anyhow 生命周期、内部不变量 fail-fast、预留资源保留 |

---

## 实现计划

> 以下计划与清单为历史执行记录；Stage 结束后不再作为新增任务入口。

| 文档 | 来源技能 | 说明 |
|------|---------|------|
| [实施计划](./tasks/plan.md) | planning-and-task-breakdown | 历史任务及 ADR-027 六个顺序 Task、检查点和风险控制 |
| [任务清单](./tasks/todo.md) | planning-and-task-breakdown | 实现、验收与用户确认进度 |

---

## Task Contracts（委派执行边界）

> Contract 正文、状态和 Required Evidence 以对应文件为准；本表只保存前向链接与摘要，不把 Stage 回链写入 Contract。ADR-027 六份 Contract 按用户要求作为 Main 亲自执行的范围门禁，不授权委派，符合本项目分工规范。

| Task | Contract | 状态 | Deviation / Evidence |
|------|----------|------|----------------------|
| protocol | [协议元数据](./task-contract/protocol.md) | COMPLETED | 越权运行格式化/协议校验已记录；Main 修订审阅后独立验收，6 个 wire 测试通过 |
| node-storage | [节点存储集成](./task-contract/node-storage.md) | COMPLETED | Main 审阅确认 Router 保留；38 个单元回归及 2 个真实 gRPC 测试通过 |
| static-config | [静态配置](./task-contract/static-config.md) | COMPLETED | 越权临时探针已记录且不采信；Main 9 个真实配置测试及进程 smoke 通过 |
| request-header-first | [请求头首字段修正](./task-contract/request-header-first.md) | COMPLETED | Main核对41个请求首字段/编号及proto测试删除；额外路径检查偏离见验收 |
| request-header-consumer | [服务端首字段消费回归](./task-contract/request-header-consumer.md) | COMPLETED | 固定field-1输入真实RPC回归通过，Main统一编译测试 |
| response-header-order | [响应头身份字段顺序](./task-contract/response-header-order.md) | COMPLETED | region_id=5 移至 member_id 下一行；Main 核对 diff 并统一验收通过，无 deviation |
| routing-nonzero | [身份元数据非可选化适配](./task-contract/routing-nonzero.md) | COMPLETED | 非零身份拒绝语义与测试适配完成；Main 统一验收通过，无 deviation |
| node-module-rename | [node_storage 模块改名](./task-contract/node-module-rename.md) | COMPLETED | node.rs 与原文件逐字节一致（md5 相同）；Main 统一验收通过，无 deviation |
| config-path-behavior | [配置路径迁移与行为化测试](./task-contract/config-path-behavior.md) | COMPLETED | 9 拒绝场景+真实监听正向用例；Main 统一验收与 smoke 通过，无 deviation |
| command-meta | [CommandMeta 与转换层元数据](./task-contract/command-meta.md) | COMPLETED | 六个冻结符号逐字落地；Main 统一验收通过，无 deviation |
| actor-pipeline | [Peer actor 化与 Router 邮箱管道](./task-contract/actor-pipeline.md) | COMPLETED | PeerError 保持 pub 的偏离已记录并采纳；52 项测试与 smoke 通过 |
| service-error-boundary | [Service 错误边界统一为 ServerError](./task-contract/service-error-boundary.md) | COMPLETED | kv.rs 只处理 ServerError；Main 统一验收通过，无 deviation |
| shutdown-removal | [关闭协议移除与启动 panic](./task-contract/shutdown-removal.md) | COMPLETED | 关闭协议全链移除、启动 panic；Main 统一验收与双路径 smoke 通过，无 deviation |
| service-shared-helpers | [Service 共享辅助函数上移](./task-contract/service-shared-helpers.md) | COMPLETED | 四个共享项上移 service.rs，纯移动；Main 统一验收通过，无 deviation |
| skeleton-types-network | [类型与网络骨架](./task-contract/skeleton-types-network.md) | COMPLETED | Main 审阅修订后 check、39 项测试、严格 Clippy 与 fmt check 通过；无 deviation |
| skeleton-storage | [存储骨架](./task-contract/skeleton-storage.md) | COMPLETED | 六 trait 中四个存储 trait 完整；Main 统一验收通过；无 deviation |
| mvcc-view-boundary | [MVCC 可读视图边界](./task-contract/mvcc-view-boundary.md) | COMPLETED | opaque MvccView 落地；MvccStateMachine/MvccView 保留默认泛型参数（deviation 已记录）；41 项聚焦测试通过 |
| shared-storage-boundary | [共享存储与局部错误](./task-contract/shared-storage-boundary.md) | COMPLETED | SharedStorage/DbError/LogStoreError 落地；write_entries 抽出为测试可达性 deviation；新增共享 DB 双 Region 隔离回归 |
| peer-error-semantics | [请求结果确定性与不变量](./task-contract/peer-error-semantics.md) | COMPLETED | 五变体 PeerError、回 Receipt 关闭按命令区分、配对/屏障不变量转 Internal；RwLock 中毒保持 Unavailable（deviation 已记录） |
| server-lifecycle-errors | [生命周期错误与 anyhow](./task-contract/server-lifecycle-errors.md) | COMPLETED | ServerError 四类 + anyhow 链、bin 配置链保留；无 deviation |
| storage-path-bootstrap | [路径与 bootstrap 语义](./task-contract/storage-path-bootstrap.md) | COMPLETED | ConfigError/路径重叠矩阵/consumed 诊断；ConfigError pub 化 deviation 已记录 |
| adr027-integration | [ADR-027 集成验收](./task-contract/adr027-integration.md) | COMPLETED | 全门禁 + 真实二进制 smoke + 架构检查 + 文档同步；[验收记录](./verify/error-boundary-convergence.md) |

---

## 实然文档（我们实际做成了什么样）

> 本轮完成了真实单 voter OpenRaft 基础和多次边界收敛，但没有完成“完全接入”目标；Stage 已因范围过大结束。

| 文档 | 来源技能 | 说明 |
|------|---------|------|
| [接口与装配历史验收](./verify/adr-interface-integration.md) | documentation-and-adrs | 首次header=100实现与55项测试的历史记录、真实进程smoke及执行偏离 |
| [首字段修正验收](./verify/request-header-first.md) | documentation-and-adrs | 最新header=1、proto测试删除、全targets构建、49项测试与严格Clippy |
| [响应头顺序验收](./verify/response-header-order.md) | documentation-and-adrs | 用户验收修订：ResponseHeader 身份三元组连续声明，49项测试与严格Clippy |
| [三次修订验收](./verify/third-revision-acceptance.md) | documentation-and-adrs | 用户 proto 定稿适配、配置路径迁移、模块改名；50项测试、严格Clippy与真实进程smoke |
| [actor 迁移验收](./verify/peer-actor-pipeline.md) | documentation-and-adrs | Peer actor 化、Router 邮箱与生命周期、GlobalCtx 注入；52项测试、严格Clippy与真实进程smoke；本轮不提交待人工验收 |
| [错误边界验收](./verify/service-error-boundary.md) | documentation-and-adrs | Node 返回 ServerError、kv.rs server_status 映射；52项测试与严格Clippy |
| [关闭移除验收](./verify/shutdown-removal.md) | documentation-and-adrs | 关闭协议移除、启动 panic；49项测试、严格Clippy与双路径 smoke |
| [共享辅助函数验收](./verify/service-shared-helpers.md) | documentation-and-adrs | server_status/response_header/command_meta 上移 service.rs；49项测试与严格Clippy |
| [log 存储轮验收](./verify/log-store-fresh-start.md) | documentation-and-adrs | RaftLogStore/RocksDb 实现、配置五字段与装配；39 项测试、严格 Clippy 与三路径真实二进制 smoke（空启动建库/TCP/SIGINT、非空拒绝、零身份拒绝） |
| [StateMachine 轮验收](./verify/state-machine-assembly.md) | documentation-and-adrs | Raft 装配、AppliedView 批次发布、Peer 演进与 header 真实化；40 项测试、严格 Clippy 与真实二进制 smoke（选举/写读共识路径/关闭） |
| [OpenRaft 骨架验收](./verify/openraft-skeleton.md) | documentation-and-adrs | 六 trait、21 个显式占位方法；check、39 项测试、严格 Clippy 与 fmt check 通过；未提交，待用户审阅 |
| [ADR-027 边界收敛验收](./verify/error-boundary-convergence.md) | documentation-and-adrs | opaque MvccView、SharedStorage/DbError、PeerError 五变体、ServerError 四类 + anyhow、ConfigError/路径重叠/consumed 诊断；58 项测试、全门禁与四场景真实二进制 smoke；不提交待用户验收 |
| [ADR-028 可信配置与 fail-fast 验收](./verify/adr028-trusted-config-fail-fast.md) | documentation-and-adrs | 分层可信配置、错误简化、release abort、46 项测试、真实 release smoke 与两轮独立审阅 |

### ADR（必填）

> 以下 ADR 记录已确定的决策；是否已实现以各 ADR 状态为准，不代表本 Stage 已完成。

| ADR | 决策内容 | 替代方案 |
|-----|---------|---------|
| [ADR-013](./docs/adr/ADR-013-proto-routing-metadata.md) | 协议元数据、真实响应身份与写入结果确定性区分已实现；RegionMeta 转发和 Go 客户端未实现 | 原生 etcd 客户端直接兼容；转发时固定原始 member_id；以 member_id 表示 Region |
| [ADR-014](./docs/adr/ADR-014-node-storage-boundary.md) | NodeStorage 持 GlobalCtx 权威节点身份与内部 Router；Peer 生命周期归 Router；节点级 SharedStorage（一节点一 DB）已随 ADR-027 实现；快照/网络及 Region 管道未完整实现 | 以 Router 充当完整存储边界；删除或重命名 Router；每个 Peer 重复建设共享设施 |
| [ADR-015](./docs/adr/ADR-015-static-toml-config.md) | 固定 TOML 配置入口已实现；当前为监听地址、data/snap 路径和身份七字段 | 继续扩充命令行参数；文件与命令行覆盖并存；通用配置框架及预建配置树 |
| [ADR-016](./docs/adr/ADR-016-peer-mailbox-model.md) | Proposal 邮箱、sender 生命周期锚点、GlobalCtx 与 3s 有界等待已实现；提交前 Unavailable/提交后 OutcomeUnknown 已区分；raft 消息/dispatch/多 Region 未实现 | PeerState 同时持 Arc<Peer>；Peer 持 Weak<Router>；raft 消息直达不进 loop；流水线派发；dashmap |
| [ADR-017](./docs/adr/ADR-017-openraft-skeleton.md) | 历史骨架已被后续 log/StateMachine 实现取代；snapshot builder/接收/安装仍保留明确未实现边界 | 立即完整接入；空载荷；假成功；旧 RaftStorage |
| [ADR-019](./docs/adr/ADR-019-openraft-identity-command-reuse.md) | NodeId/D/R/Range 读屏障已实现；NetworkFactory Region 上下文与成员管理未实现 | 组合 NodeId；两套命令枚举；Range 追加日志；自定义配置日志 |
| [ADR-022](./docs/adr/ADR-022-file-snapshot-implementation-order.md) | 一致 AppliedView 与网络诚实错误已实现；文件快照构建、发布、传输和恢复未实现 | 内存视图直接发送；全量内存编码；先实现 snapshot；发送成功即清理日志 |
| [ADR-023](./docs/adr/ADR-023-state-machine-batch-publication.md) | 批次顺序执行、四元组统一发布、revision/applied 分离已实现；持久快照和恢复元数据未实现 | 按 append 发布；失败增加 revision；重复维护共识状态；RegionMeta 代替 membership |
| [ADR-024](./docs/adr/ADR-024-serde-bincode-log-encoding.md) | 已实现 openraft serde + bincode 2 standard（LittleEndian + Varint），无版本前缀与应用 checksum | 显式 protobuf DTO；手写二进制；serde_json；版本前缀预留 |
| [ADR-025](./docs/adr/ADR-025-fresh-start-config-assembly.md) | fresh-start、同步 RocksDB、Region 上界校验与 `TcpSocket bind→装配→listen` 已实现；端口冲突不消费目录 | 自动清空目录；身份默认值；只实现不装配；spawn_blocking 包装；提前 listen |
| [ADR-026](./docs/adr/ADR-026-state-machine-assembly.md) | 真实 Raft、AppliedView、Txn admission/回执分段、Range 读屏障、真实响应头与 OutcomeUnknown 已实现；ServerError 五类载荷中的手写 boxing 与 Peer 变体已由 ADR-027 取代；多节点与恢复未实现 | AppliedView 留 mvcc；双发布点；流水化派发；等 leader；header 推迟真实化；操作点一错误变体 |
| [ADR-027](./docs/adr/ADR-027-error-mvcc-boundary-convergence.md) | 已实现（2026-09-16）：DbError 与节点共享存储隔离具体引擎；请求 PeerError/生命周期 ServerError 分面；thiserror + anyhow 装配上下文；opaque MvccView；结果未知/不变量错误分类；data/snapshot 路径与 bootstrap 失败语义 | 原生 RocksDB 错误跨层；所有层 anyhow；宽泛 ServerError；所有异常 Unavailable；AppliedView 直接持 State；MVCC 独立发布；路径重叠；自动清理失败目录 |
| [ADR-028](./docs/adr/ADR-028-configuration-and-fail-fast-simplification.md) | 已实现：可信分层配置解析、anyhow 生命周期、内部不变量 fail-fast、release panic=abort；预留资源全部保留 | RawConfig/自定义配置校验；ConfigError/ServerError；内部不变量返回 gRPC；删除预留资源 |
| [ADR-029](./docs/adr/ADR-029-end-oversized-openraft-stage.md) | 结束范围过大的 Stage 004；保留已实现成果，未完成能力转为未来独立 Stage 候选 | 继续扩展 Stage；错误标记为 done；立即创建未获用户划界的子 Stage；回滚成果 |

---

## 应然 vs 实然差异

> 当前实现范围由用户明确选择；执行纪律偏离不等同于架构授权，不予隐去。

| 差异 | 应然（计划） | 实然（结果） | 原因 | 是否回溯更新应然文档 |
|------|------------|------------|------|-------------------|
| 本轮实施范围 | ADR 长期描述包含分布式路由、Go 客户端及共享设施 | 用户选择当前接口与装配，未来能力仍未实现 | 实际代码尚无这些设施，不以占位实现冒充完成 | 已在 spec 与 ADR 状态明确限定 |
| protocol 执行纪律 | 并行阶段禁止 formatter/build/test | 执行者擅自运行 rustfmt/protoc 校验 | 执行者误认为独占文件可豁免；Main 已制止并独立验收 | 不放宽契约；记录于 Contract 与 verify |
| static-config 执行纪律 | 并行阶段禁止 build/test | 执行者在 /tmp 构建并测试替代探针 | 执行者误认为工作区外可豁免；Main 不采信并用真实程序验收 | 不放宽契约；记录于 Contract 与 verify |
| 请求字段与测试归属 | 首次方案header=100并保留proto独立测试 | 按用户要求切换header首字段1、业务tag顺延并删除proto测试 | 用户后续明确修订 | 已更新spec、ADR、计划及执行契约 |
| 响应头身份字段顺序 | 首次实现 region_id=5 位于 ResponseHeader 块尾 | 按用户验收要求移至 member_id 下一行，编号保持 5 | 用户验收反馈要求系统设计统一 | 已更新 spec 与 ADR-013 |
| proto 身份字段 presence 与响应编号 | 此前为 optional 标量、ResponseHeader region_id=5 | 用户人工定稿为非可选标量，region_id=3、revision=4、raft_term=5，0 即未指定 | 用户直接修订 proto 定稿 | 已更新 spec 与 ADR-013 |
| 配置文件位置 | 进程工作目录 config.toml | 进程工作目录 server/config/config.toml，测试改为可观测行为断言 | 用户验收要求 | 已更新 spec 与 ADR-015 |
| 节点存储模块名 | node_storage.rs | node.rs，类型名 NodeStorage 不变 | 用户验收要求 | 已更新 spec |
| config 测试存废 | 三轮验收均含真实二进制配置测试 | 按用户指示整体删除 server/tests/config.rs | 用户验收判断 | 已更新 spec 与 ADR-015 |
| shared-helpers 验收竞态 | Main 应在执行者最终交付后验收 | Main 据进度消息提前验收，执行者最终态丢失常量与拒绝检查；集成测试捕获，Main 修复 | 验收时序失误 + 执行者未保持函数体逐字 | 已记录于契约与验收文档 |
| Peer 生命周期承载方 | 原实现 NodeStorage 持有 Arc<Peer> 并直接执行关闭 | 用户矫正为 Router 承载所有 Peer 生命周期，Node 仅持有全局共享数据 | 用户矫正设计 | 已更新 spec 与 ADR-014；actor 迁移轮已在代码层对齐 |
| PeerError 可见性 | spec 冻结片段写 pub(crate) | 保持 Stage 003 确立的 pub，作为公开 `ServerError::Peer` 的 source | 公共错误链需要类型可达 | 已更新 spec |
| Service 错误边界 | Service 直接消费 PeerError，仅 serve 末尾包装 | Node 统一返回 ServerError，Service 穷举五类 ServerError，并在 Peer 分支穷举 PeerError | 用户核实后指出不一致，后续再按处置语义收敛 | 已更新 spec、ADR-026 与代码 |
| 关闭协议与启动错误处理 | actor 迁移轮实现 begin_shutdown/drain/join，启动错误经 main 返回 Err | 按用户指示整体移除关闭协议（actor 随 channel 关闭退出），启动阶段错误直接 panic | 用户验收修订 | 已更新 spec、ADR-014/015/016 |
| 正确性审查修订 | Region 上界 panic、端口冲突消耗 fresh 目录、写入结果确定性混叠、节点身份重复持有 | 配置与存储双层闭合上界；预留端口后装配；OutcomeUnknown→DeadlineExceeded；NodeStorage/GlobalCtx 权威身份 | 2026-09-16 正确性审查与用户裁定 | 已更新 ADR-013/014/016/021/025/026、两份当前 Spec 与代码 |
| ServerError 分类 | 每个失败操作新增 Bind/LocalAddress/OpenStorage/RaftInit 等变体 | 固定为 InvalidArgument、Peer、Io、Network、Internal；操作差异进入 context，source 保留原始错误链 | 用户裁定按处置语义统一，Raft 错误不得伪装为 IO | 已更新 ADR-026、当前 Spec、代码与回归 |
| ADR-027 冻结片段泛型 | spec 冻结代码速写为非泛型 MvccStateMachine/MvccView | 实现保留 `<B: Backend = PrefixBackend>` 默认参数，raft 只观察冻结接口 | 维持 ADR-002 三后端契约测试，避免为速写删除泛型 | 已记录于 Contract deviation；接口签名与冻结一致 |
| ADR-027 执行注记 | spec 未规定测试播种与错误注入方式 | 抽出无回调私有 `write_entries`、cfg(test) `new_with_actor` 注入回执丢失；RwLock 中毒保持 Unavailable；ConfigError 公开导出 | openraft `LogFlushed::new` 为 pub(crate) 无法测试构造；中毒不在冻结不变量清单；公开 ServerError 载荷需类型可达（与 PeerError pub 先例一致） | 已记录于各 Contract Required Evidence |
| Stage 终态 | 持续扩展直到“完全接入 OpenRaft” | 以 `abandoned` 结束，已实现成果保留 | 原始成功标准/不做范围未冻结，Stage 连续吸收多个独立主题，已不适合继续实现和审阅 | 是：ADR-029 与本 Stage 终态 |
| 可信配置校验 | ADR-027/ADR-028 初版类型化并校验 identity、路径、fresh | 用户保证唯一配置正确且每次 data_dir pristine；Config 只做 Serde schema 解析 | 当前阶段没有不可信配置消费者，校验重复用户保证且增加复杂度 | 是：ADR-028 与最终 Spec |

---

## 验证结果

> 下表按时间保留各子轮次证据；最后一行是 Stage 结束时的当前实现证据。通过不等于原始总目标完成。

| 检查项 | 状态 | 证据 |
|--------|------|------|
| 最新首字段修正：fmt / build全部targets / workspace test / Clippy | 通过；49项测试；Clippy -D warnings；stable rustfmt仍有原有nightly-only配置警告 | [首字段验收](./verify/request-header-first.md) |
| 真实二进制静态配置 smoke | 配置端口 0 → 实际监听 34803；TCP 成功；SIGINT 后退出 0，临时目录已清理 | [进程证据](./verify/adr-interface-integration.md) |
| 响应头身份字段顺序：fmt / build全部targets / workspace test / Clippy | 通过；49项测试；Clippy -D warnings；wire 格式不变 | [响应头顺序验收](./verify/response-header-order.md) |
| proto定稿适配/配置迁移/模块改名：fmt / build全部targets / workspace test / Clippy / 真实二进制smoke | 通过；50项测试；监听127.0.0.1:2379 TCP成功、SIGINT退出0 | [三次修订验收](./verify/third-revision-acceptance.md) |
| Peer actor 化与邮箱管道：fmt / build全部targets / workspace test / Clippy / 真实二进制smoke | 通过；52项测试（40单元+10配置+2真实RPC）；监听127.0.0.1:2379 TCP成功、SIGINT退出0；tests/server.rs与config.rs零改动 | [actor迁移验收](./verify/peer-actor-pipeline.md) |
| Service 错误边界统一：fmt / build全部targets / workspace test / Clippy | 通过；52项测试 | [错误边界验收](./verify/service-error-boundary.md) |
| StateMachine 轮：fmt / check 全部 targets / workspace test / Clippy / 真实二进制 smoke | 通过；40 项测试；集成测试与 16 并发提案全程走真实共识路径；header 携带 region_id=1/raft_term≥1；WAL 202 字节持久化；SIGINT 退出 0 | [StateMachine 轮验收](./verify/state-machine-assembly.md) |
| log 存储轮：fmt / check 全部 targets / workspace test / Clippy / 三路径真实二进制 smoke | 通过；39 项测试；空目录启动真实建库（CURRENT/MANIFEST/IDENTITY）+ TCP 连接 + SIGINT 退出 0；非空 data_dir 与零 cluster_id 均 panic 退出 101 且诊断含路径/字段名 | [log 存储轮验收](./verify/log-store-fresh-start.md) |
| 关闭协议移除与启动 panic：fmt / build全部targets / workspace test / Clippy / 双路径 smoke | 通过；49项测试；正常路径 SIGINT 退出 0、缺配置 panic 退出 101 诊断完整 | [关闭移除验收](./verify/shutdown-removal.md) |
| Service 共享辅助函数上移：fmt / build全部targets / workspace test / Clippy | 通过；49项测试；纯移动零行为变化 | [共享辅助函数验收](./verify/service-shared-helpers.md) |
| config 测试删除与 command_meta 修复：fmt / build全部targets / workspace test / Clippy | 通过；39项测试（37单元+2真实RPC） | [共享辅助函数验收补记](./verify/service-shared-helpers.md) |
| OpenRaft 编译骨架：check 全部 targets / workspace test / Clippy / fmt check | 通过；39 项测试；仅编译接入，无运行接入 | [骨架验收](./verify/openraft-skeleton.md) |
| 正确性审查修订：Region/Fresh/结果确定性/身份所有权 | 通过；server 45 项测试；workspace all-targets check、server all-targets Clippy `-D warnings`、fmt check；真实进程监听 127.0.0.1:44727、TCP 成功、SIGINT 退出 0、WAL 202B | [正确性审查修订状态](./verify/server-correctness-concept-review.md#后续修订状态2026-09-16) |
| ADR-027 边界收敛：fmt / check 全 targets / server test / Clippy / 四场景真实 smoke / 架构检查 | 通过；58 项测试（53 单元 + 5 集成）；监听 127.0.0.1:59253、TCP 成功、SIGINT 退出 0、RocksDB 产物齐、snapshot 空；端口冲突/路径重叠/缺配置均 exit 101 且无目录副作用或链完整；raft 无 mvcc 内部、node 无 RocksDb、anyhow 限装配边界、请求面无 ServerError | [ADR-027 验收](./verify/error-boundary-convergence.md) |
| ADR-028 最终可信配置/fail-fast：fmt / workspace check / server test / Clippy / release build / 真实 smoke / sub-agent 审阅 | 通过；46 项测试；release 监听 127.0.0.1:51683、TCP 成功、SIGINT 退出 0、RocksDB 产物齐、snapshot 空；detached panic probe exit 134；两轮独立审阅的中风险均修复 | [ADR-028 验收](./verify/adr028-trusted-config-fail-fast.md) |

---

## 学习摘要

- **下次这样做**: 先把单 voter、snapshot/recovery、节点网络、membership、多 Region 拆成独立 Stage，每个 Stage 在实现前冻结可运行的成功标准。
- **下次别这样做**: 不再以“完全接入”这类开放目标启动 Stage，也不把连续设计修订和相邻能力无限追加到同一 Stage。

---

## 关联

- **上一轮 Stage**: [003-fake-raft-facade](../003-fake-raft-facade/STAGE.md)
- **下一轮计划**: 无（Stage 已放弃；剩余能力仅作为未来独立 Stage 候选，由用户另行决定）
