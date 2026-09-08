# Stage: Fake Raft Facade 与网络接入

**类型**: feat
**日期**: 2026-09-04 — 2026-09-08
**状态**: done
**决策者**: @13eholder

---
## MISSION（本轮目标）

- **目标**: 实现进程内 fake Raft facade——Peer 直连完整内存 MVCC 状态机，Service 经 Server/Router/Peer 路径对外提供 KV Txn/Range 服务并接入真实 gRPC 网络；返回与 etcd v3.6.5 一致的错误
- **用户**: KubeMeta 开发者——无需部署真实 Raft 集群即可端到端验证 Service 适配层与 MVCC 状态机，并为真实 Raft 接入固定调用链结构
- **成功标准**:
  - KV Range/Txn RPC 不再是 `unimplemented!()`，写请求经 Peer → `MvccStateMachine::apply_txn` → 快照发布，读请求经 `MvccReader`/`MvccSnapshot` 完成
  - Server 真实监听 TCP，注册 KV/Watch/Lease/Maintenance 四类 tonic Service；未实现方法返回 `UNIMPLEMENTED`，不使用 `unimplemented!()` panic
  - Range 历史读返回与 etcd 一致的 `ErrFutureRev`：gRPC `OutOfRange` + 相同消息文本（`etcdserver: mvcc: required revision is a future revision`）
  - `cargo test -p server` 通过，覆盖正常读写、非法输入、FutureRev 的转换传播与真实 TCP 端到端
- **约束**:
  - facade 是单进程内存直通实现，不引入共识、网络复制、多副本与持久化
  - 命令以 `TxnCommand` 进入 apply；读路径的 FutureRev 判定收敛在掌握 revision 水位的快照边界
  - 错误契约对标 etcd v3.6.5；协议行为以 Kubernetes v1.35.5 实际使用子集为准
  - Peer 以 Mutex 直接持有状态机并同步驱动（ADR-012）
- **不做**:
  - Watch 事件流、Lease 生命周期、Compact 水位与物理压缩（移出本 Stage，未来按各自规格重新立项）
  - 真实 Raft 共识、日志复制、成员管理与网络复制
  - LeaseRevoke/LeaseKeepAlive/LeaseTimeToLive/LeaseLeases 等其他 Lease RPC 的对外服务（Kubernetes 只使用 LeaseGrant；到期撤销是内部行为）
  - 持久化与快照恢复

---

## 应然文档（我们计划怎么做）

| 文档 | 来源技能 | 说明 |
|------|---------|------|
| [Stage 002 KV-STATE-MACHINE-DESIGN](../002-project-skeleton-data-model/KV-STATE-MACHINE-DESIGN.md) | api-and-interface-design | RPC 分层、KvStore 边界、apply 顺序与发布/通知约束（§7~§13 为接口形状来源） |
| [Fake Raft Facade 设计](./FACADE-STORAGE-SEMANTICS-DESIGN.md) | api-and-interface-design | facade/Command/Result 边界与 etcd 错误契约仍有效；Watch/Lease/Compact 章节已随 MISSION 收缩转为范围外参考 |
| [Server、Router、Peer 最小门面规格](./spec/minimal-facade.md) | spec-driven-development | 已批准执行方案的结构化规格；定义真实 Server、唯一 Peer Router、KV Txn/Range、UNIMPLEMENTED 与 TCP smoke 契约 |
| [Server 测试契约边界清理规格](./spec/test-suite-contract-boundaries.md) | spec-driven-development | ADR-009 的可执行规格；固定revision跳号、Delete转换校验、预留Command与测试分层验收条件 |
| [TxnResponseKind规格](./spec/txn-response-kind.md) | spec-driven-development | 定义Copy-only响应分类、TxnFailure复用、wire不变、独立评审与不提交门禁 |
| [Validated Range Command规格](./spec/validated-range-command.md) | spec-driven-development | Request→Command完成无状态范围校验与owned正则化；下层Range无错误返回 |

**范围外参考**（MISSION 收缩后不再构成本 Stage 应然；未来重新立项时的输入）：

| 文档 | 说明 |
|------|------|
| [Compact 异步批量执行讨论记录](./docs/compact-batch-worker-discussion.md) | 批次节流、唯一 State owner、逻辑/物理水位与 worker 恢复边界 |
| [WatchDispatcher 资源级有序分发讨论记录](./docs/watch-dispatcher-discussion.md) | OS Dispatcher、资源级顺序、无界入口、单 watcher 有界背压、resolved revision 与 replay/live fence |
| [Peer、PeerStorage 与 RegionStateMachine 边界讨论记录](./docs/peer-region-storage-boundary-discussion.md) | Peer/Region 中间层、TiKV PeerStorage 命名、KV/Watch/Lease/Compact/Maintenance 作用域与生命周期 |

---

## 实现计划

| 文档 | 来源技能 | 说明 |
|------|---------|------|
| [tasks/plan.md](./tasks/plan.md) | planning-and-task-breakdown | 最小门面的六个顺序阶段、检查点、风险与最终 smoke；不使用 sub-agent |
| [tasks/todo.md](./tasks/todo.md) | planning-and-task-breakdown | 九个原子任务及逐任务验收、验证、依赖和文件范围 |
| [测试契约边界清理计划](./tasks/test-suite-cleanup-plan.md) | planning-and-task-breakdown | 先补显式契约，再删除资源拆分、白盒和重复测试，最后仅提交非文档代码 |
| [测试契约边界清理任务](./tasks/test-suite-cleanup-todo.md) | planning-and-task-breakdown | 八个原子任务及聚焦验证、全量门禁和非文档提交要求 |
| [TxnResponseKind计划](./tasks/txn-response-kind-plan.md) | planning-and-task-breakdown | 领域类型、Service迁移、现有测试扩展、质量门禁与独立评审 |
| [TxnResponseKind任务](./tasks/txn-response-kind-todo.md) | planning-and-task-breakdown | 六个原子任务及验收、验证和用户审阅后提交要求 |
| [Validated Range Command计划](./tasks/validated-range-command-plan.md) | planning-and-task-breakdown | Command类型、协议转换、MVCC接口、调用迁移、验证与独立评审 |
| [Validated Range Command任务](./tasks/validated-range-command-todo.md) | planning-and-task-breakdown | 五项实现、测试、评审和未提交门禁 |

---

## Task Contracts（委派执行边界）

> 本 Stage 未使用可写委派，无 Task Contract。

| Task | Contract | 状态 | Deviation / Evidence |
|------|----------|------|----------------------|

---

## 实然文档（我们实际做成了什么样）

> 本节记录封版时的最终实现、关键决策与验证证据。

| 文档 | 来源技能 | 说明 |
|------|---------|------|
| [ADR-005：由唯一 State owner 串行执行异步批量物理压缩](./docs/adr/ADR-005-serialized-batched-compaction.md) | documentation-and-adrs | 范围外参考：Compact 移出本 Stage 后仅为未来立项保留的决策记录；RaftApply/CompactBatch 平级入队、单常驻 worker、500 revision 批次与 200ms 节流 |
| [ADR-006：使用独立 OS WatchDispatcher 提供资源级有序事件分发](./docs/adr/ADR-006-resource-ordered-watch-dispatcher.md) | documentation-and-adrs | 范围外参考：Watch 移出本 Stage 后仅为未来立项保留的决策记录；不做跨资源全局排序；无界 State owner 入口与每 watcher 有界通道；资源级 resolved/replay/catch-up |
| [ADR-007：在 RaftFacade 与 MVCC 之间引入 Peer 和 RegionStateMachine](./docs/adr/ADR-007-peer-region-storage-boundary.md) | documentation-and-adrs | 已被 ADR-008 取代当前实现范围；Peer/Region 分层只保留为未来 multi-Raft 设计参考 |
| [ADR-008：当前阶段采用 Server、Router、Peer 最小门面](./docs/adr/ADR-008-minimal-server-router-peer-facade.md) | documentation-and-adrs | 不模拟 Raft/Region；当前只保留 Server→Router→Peer→MVCC，真实 multi-Raft 到来后再扩展内部结构 |
| [ADR-009：按契约边界精简 Server 测试并保留预留 Command](./docs/adr/ADR-009-test-suite-contract-boundaries.md) | documentation-and-adrs | revision不要求连续；Delete空key由Command转换拒绝；删除白盒、重复和资源拆分测试。2026-09-08 决策更新：删除无消费者的 `KvCommand` 与一行包装转换，`DeleteCommand` 收敛为单元结构体 |
| [ADR-010：使用 TxnResponseKind 保存事务响应类型](./docs/adr/ADR-010-txn-response-kind.md) | documentation-and-adrs | 用Copy-only Put/Delete分类替代TxnSuccess克隆；TxnFailure继续决定compare失败响应；不改变执行与wire语义 |
| [ADR-011：在 RangeRequest 到 RangeCommand 边界完成范围正则化](./docs/adr/ADR-011-validate-range-at-command-boundary.md) | documentation-and-adrs | 取代ADR-009的下层Range形状校验；Command持有ValidatedRange，FutureRev仍由Peer判断 |
| [ADR-012：Peer 直接持有并同步驱动 MVCC 状态机](./docs/adr/ADR-012-peer-direct-state-ownership.md) | documentation-and-adrs | 取代owner task/队列/退出遥测；Peer以Mutex直接持有状态机，退出=take+锁中毒 |
| [Peer 直接持有规格](./spec/peer-direct-ownership.md) | spec-driven-development | 同步接口、drain语义、删除清单、测试计划与成功标准 |
| [Server、Router、Peer 最小门面验证记录](./verify/minimal-facade.md) | spec-driven-development / verification | 已实现调用链、行为契约、命令结果与应然/实然差异证据 |
| [Server 测试价值审查](./verify/test-suite-value-audit.md) | test audit | 审阅现有70项测试；最终取舍已由ADR-009收敛，本报告只作为决策输入 |
| [TxnResponseKind验证记录](./verify/txn-response-kind.md) | verification / code-reviewer | 18项聚焦、38项全量、真实TCP、fmt、clippy、workspace check通过；独立评审PASS且无发现 |
| [Validated Range Command验证记录](./verify/validated-range-command.md) | verification / code-reviewer | 7项Range、9项State、38项全量、真实TCP和静态门禁通过；首轮Important修复后复审PASS |
| [三维度一致性评审与处置记录](./verify/consistency-review.md) | code-simplification | 从概念/设计/实现三维度评审 server/（排除 Watch/Lease/Compact 与三后端实现体）；发现项按 C/D/I 分级，文末处置记录逐项落地并通过门禁 |
| [三后端 root-literal key 不一致取证](./verify/backend-root-literal-key-inconsistency.md) | verification | 取证 EtcdBackend 与 Prefix/TripleMap 在无尾斜线 resource root 字面量 key 上的前缀读分歧；2026-09-08 裁定为非法输入/子集外、不修复并关闭 |

### ADR（必填）

| ADR | 决策内容 | 替代方案 |
|-----|---------|---------|
| [ADR-005](./docs/adr/ADR-005-serialized-batched-compaction.md) | 逻辑 Compact 由 Raft apply 推进水位；物理 CompactBatch 由常驻 worker 调度并交唯一 State owner 串行执行；物理进度留在节点本地 | Compact task 直接写 StateMachine + Mutex；每请求启动 worker；一次同步裁剪；最终只发布一次；把物理进度写入 AppliedState |
| [ADR-006](./docs/adr/ADR-006-resource-ordered-watch-dispatcher.md) | WatchDispatcher OS 线程按 resource/range 过滤，仅保证单 watcher revision 递增且允许跳号；State owner 使用无界入口，每 watcher 使用有界通道并在 Full 时转 CatchingUp | 跨资源全局排序；`Map<(KeyRange,StartRevision),Watcher>`；StateMachine 直接发送；有界 owner 入口；共享 watcher 输出队列；普通 Range 回放 |
| [ADR-007](./docs/adr/ADR-007-peer-region-storage-boundary.md) | 已被 ADR-008 取代其 Stage 003 当前实现范围；未来 multi-Raft 的 Peer/Region 分层需在真实约束下重新讨论 | facade 直连 MVCC；PeerStorage 同时承载 Raft 与四类 Service；每 Peer 独立 Lease；Watch 注册下沉；Compact/Maintenance 路由到任意 Peer |
| [ADR-008](./docs/adr/ADR-008-minimal-server-router-peer-facade.md) | Stage 003 只实现 Server、唯一 Peer Router、Peer owner 与 MVCC；不创建 Fake 类型、Region 元数据、PeerStorage、空 Log/Snapshot 或其他占位抽象 | 预建完整 Peer/Region 分层；FakeRaftFacade/FakePeer；Service 直连 MVCC；Mutex 共享状态机；空 Log/Snapshot 对象 |
| [ADR-009](./docs/adr/ADR-009-test-suite-contract-boundaries.md) | 测试按Command、Service、State/Backend、Peer/Server边界分层；revision允许跳号；删除私有布局、固定候选等价和重复UNIMPLEMENTED测试；最终删除无消费者的 `KvCommand` 与冗余 `DeleteCommand::key` | 要求revision连续；全部转换测试迁到handler；保留全部白盒或固定差分测试；保留无消费者的统一入口枚举 |
| [ADR-010](./docs/adr/ADR-010-txn-response-kind.md) | 使用 `TxnResponseKind::{Put, Delete}` 在Command移交前保存最小响应分类；继续复用TxnFailure，不创建TxnResponsePlan包装 | TxnResponseType；TxnResponsePlan/Shape；克隆完整TxnSuccess；从TxnResult隐式推断 |
| [ADR-011](./docs/adr/ADR-011-validate-range-at-command-boundary.md) | RangeRequest→RangeCommand完成标量与Kubernetes范围正则化；Backend/State/Snapshot只接收ValidatedRange且不可失败 | Backend返回RangeError；Service与Backend重复校验；原始key/range_end穿过Router |
| [ADR-012](./docs/adr/ADR-012-peer-direct-state-ownership.md) | Peer以Mutex直接持有MvccStateMachine并同步驱动；退出=take+锁中毒；无队列、背压与退出遥测 | owner task+mpsc/oneshot+完整退出遥测；owner task+单一真值源简化；无锁CAS多写者 |

---

## 应然 vs 实然差异

| 差异 | 应然（计划） | 实然（结果） | 原因 | 是否回溯更新应然文档 |
|------|------------|------------|------|-------------------|
| 当前 facade 分层 | 早期设计预建 FakeRaftFacade、Region、PeerStorage、RegionStateMachine | 只实现 Server→Router→Peer→MVCC | 无真实Raft/Region约束时占位分层没有可验证语义；ADR-008改为最小门面 | 是：ADR-008、规格、计划和任务均已更新 |
| library公开错误类型 | 项目结构文字只列Server、ServerConfig，但接口签名使用ServerError | 同时公开ServerError | crate外调用者必须能够命名公共方法返回的错误类型 | 是：规格、计划和任务均已更新 |
| Range语义验证落点 | Backend构造fallible NormalizedRange并经Peer传播RangeError | Request→RangeCommand完成标量与Kubernetes范围正则化；下层只接收ValidatedRange且不可失败 | 无状态请求错误应在唯一不可信边界拒绝；FutureRev仍保留在Snapshot水位边界 | 是：ADR-011、规格、计划、任务和验证记录 |
| 测试契约与死代码 | 70项测试包含私有布局、固定Backend等价、Router转发和资源拆分占位测试 | 38项测试按Command、Service、State/Backend、Peer/Server边界分层；预留Command保留，资源拆分死链删除 | ADR-009要求测试只保护独立契约，revision允许跳号，Delete空key固定在Command转换边界 | 是：ADR-009、清理规格、计划、任务和验证记录 |
| Txn响应分类跨await保存 | KvStore克隆完整TxnSuccess以保留响应分支 | 只保存Copy-only TxnResponseKind与TxnFailure | 响应编码不需要Put value、lease或Delete key；ADR-010以最小分类解耦执行载荷 | 是：ADR-010、规格、计划、任务和验证记录 |
| Peer状态机所有权行使方式 | spawn owner task+有界mpsc+oneshot+watch退出遥测 | Peer直接以Mutex<Option<MvccStateMachine>>持有，txn/range/shutdown全同步 | 用户裁定owner task机制为过度设计；断连提交语义与Raft形状预对齐不属于本阶段契约；ADR-012 | 是：ADR-012、规格 |
| Stage范围 | 原MISSION包含Watch事件流、Lease到期与物理压缩 | 收缩为facade+网络接入：KV Txn/Range、四类Service注册、错误契约与TCP端到端 | 用户裁定三项主体功能不属于本Stage；相关设计与ADR转为范围外参考，未来按各自规格重新立项 | 是：MISSION、应然文档表已更新 |
| 预留 Command 边界与 lint 收敛 | ADR-009 保留 `KvCommand` 统一入口枚举与 `DeleteCommand::key` 字段；`lib.rs` crate 级 `allow(dead_code, unused_imports, unused_variables)` 为预留 Command 放宽 | 删除 `KvCommand` 枚举及三个一行包装 `TryFrom`；`DeleteCommand` 收敛为单元结构体（key 由 `TxnCommand` 携带）；crate 级 allow 删除，收敛为 `command.rs`/`etcd.rs`/`triple_map.rs` 模块级与逐项针对性 allow | 三维度一致性评审发现 `KvCommand` 零消费者、`DeleteCommand::key` 与 `TxnCommand::key` 冗余、crate 级 lint 放宽掩盖真实死代码；用户裁定收敛，推翻 ADR-009 原保留决定 | 是：ADR-009 已加 2026-09-08 决策更新注记 |

---

## 验证结果

| 检查项 | 状态 | 证据 |
|--------|------|------|
| Server→Router→Peer→MVCC真实路径 | ✅ | `cargo test -p server --test server`；create Txn后Range读回 |
| revision与响应同点 | ✅ | StateMachine、KV Service及TCP测试 |
| FutureRev与非法Range | ✅ | FutureRev保持精确OutOfRange消息；空key、负revision、逆序、跨资源和不支持范围在Command转换返回InvalidArgument |
| 四类Service安全注册 | ✅ | TCP调用KV/Watch/Lease/Maintenance；未实现方法返回UNIMPLEMENTED |
| Peer并发与关闭 | ✅ | 16线程并发Txn revision正且唯一但不要求连续；全部写入最终可见；shutdown等待在途写释放锁，关闭后拒绝；锁中毒fail-closed；Ctrl-C exit 0 |
| 构建与静态门禁 | ✅ | `cargo build`、38 tests、真实TCP、fmt check、clippy `-D warnings`、workspace check全部通过 |
| Advisor sub-agent审阅 | ✅ | 两轮FAIL问题全部修复；最终PASS；非阻断分配建议修复后复核仍PASS |
| 用户审阅错误边界修正 | ✅ | thiserror统一错误派生；revision/limit/空key仅在gRPC→Command边界校验；Delete空key精确拒绝；后续一致性评审删除无消费者的 `KvCommand` 与冗余 `DeleteCommand::key`；38 tests与clippy通过 |
| TxnResponseKind实现与评审 | ✅ | 五种Txn形态分类、Put/Delete及两类compare失败wire行为通过；Service无TxnSuccess克隆；独立code-reviewer PASS且无关键、重要或建议项 |
| Validated Range Command实现与评审 | ✅ | Backend/State/Snapshot Range无错误返回；三Backend get覆盖特殊key、历史、墓碑、missing；首轮Important修复后code-reviewer复审PASS |
| 三维度一致性评审处置 | ✅ | 概念/设计/实现评审的 C1/C3/C5/C6/D1/D3/I1-I4 及 `KvCommand`/`DeleteCommand.key` 收敛、I5-1 关闭全部落地；`cargo test -p server` 37 过 + 0 ignored、`--test server` 1 过、fmt、clippy `-D warnings`、`cargo check --workspace` 零警告（详见 [consistency-review.md](./verify/consistency-review.md) 处置记录） |
| 封版复核 | ✅ | 2026-09-08：`cargo test -p server` 38项通过，真实TCP集成测试1项通过；fmt check、clippy `-D warnings`、workspace check通过 |

→ 详见 [verify/minimal-facade.md](./verify/minimal-facade.md)

---

## 学习摘要

- **下次这样做**：先用真实 TCP 和错误契约固定最小可观察路径，再用独立评审把范围校验、响应分类与 Peer 所有权逐层收敛。
- **下次别这样做**：不要为尚未存在的 Raft、Watch 或 Compact 约束预建 owner task、Region 分层和预留 Command；无消费者的抽象应在当前 Stage 删除。

---

## 关联

- **上一轮 Stage**: [002-project-skeleton-data-model](../002-project-skeleton-data-model/STAGE.md)
- **下一轮计划**: 无
