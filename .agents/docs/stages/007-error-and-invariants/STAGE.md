# Stage 007：统一错误处理、系统不变量与独立 Peer 生命周期

**类型**：refactor
**日期**：2026-09-23 — 2026-10-21
**状态**：done
**决策者**：项目用户
**文档修订**：2026-10-04 按现行代码重建生命周期增量；2026-10-21 用户裁定不再等待补录文本独立审阅，直接封版。

2026-09-23 的 ADR-036/错误处理 Spec r4/Plan/Task/TASK-001—004 为原始历史基线，保留原文件、终态和验收记录。生命周期现行实现由新 ADR-038 与 Spec 补录；不能把旧文档里的“尚未实施”“合同 DRAFT”“下一步转 READY”继续当成当前状态，也不将事后补录伪装为实施前审批。

## MISSION（本轮目标）

- 目标：区分内部不变量、外部请求失败与真实运行失败，保留实际可得来源；所属模块构造内部组件，Peer 的创建、启动、登记由调用方显式分步编排。
- 用户：KubeMeta 开发者与自研 Kubernetes 存储客户端。
- 成功标准：描述/登记冲突和未描述 Peer 创建 fail-fast；请求失败可捕获、写结果未知不误判；启动错误按实际来源分类；RaftGroup 保持同源 Raft/reader，create_peer 不调用 start；bootstrap 在同一期限内创建、独立启动、登记；start 仅预留网络，serve 才监听；日志回调与完整 LogId 屏障不变量不回退。
- 约束：系统不变量优先；单节点、单 voter、fresh-start；生产固定 Region 1，范围 `[/registry/, /registry0)`；Config/StoreMeta 唯一共享且描述共享后不可变；生产代码写者串行。
- 不做：多节点、恢复、完整关闭/回滚、额外配置/协议、重试/幂等框架、性能优化；当前阶段不做注入或冒烟测试，不在生产逻辑中添加 cfg(test) 埋点。
- 本次文档工作：删除过时生命周期增量产物，按当前代码新建一份 ADR 和一份 Spec，修正阶段叙事及引用；不修改代码、不新增 Plan/Task/Task Contract、不自动封版。

## 应然文档与当前有效范围

| 文档 | 来源技能 | 说明 |
|---|---|---|
| [错误处理 Spec r4](spec/error-handling.md) | spec-driven-development | 2026-09-23 已批准并实施的原始基线；其旧 Server::bind/BindError/装配对象是历史接口 |
| [节点存储与独立 Peer 生命周期 Spec](spec/node-storage-lifecycle.md) | spec-driven-development | 2026-10-04 根据当前代码补录，2026-10-21 随封版按现状接受；反映该日基线快照，接口细节以现行代码为准 |

原始错误性质、描述/登记不变量、请求结果与日志回调约束继续有效；已变化的启动入口、组件所有权与创建/启动职责以当前生命周期 Spec 为准，不以历史 Spec 恢复旧 API。

## ADR

| ADR | 状态 | 决策内容 | 适用范围 |
|---|---|---|---|
| [ADR-036 r4](docs/adr/ADR-036-error-boundaries-and-invariants.md) | 已接受（2026-09-23），保留历史 | 不变量、请求失败、运行失败与最小类型化错误边界 | 原 TASK-001—004；生命周期旧接口见差异表 |
| [ADR-038](docs/adr/ADR-038-node-storage-and-peer-lifecycle.md) | 已接受（2026-10-21 封版裁定；补录性质保留，不宣称实现前已冻结） | RaftGroup 同源封装、独立 Peer::start、调用方分步编排、共享存储与网络/启动错误归属 | 2026-10-04 当前实现与本次文档重建 |

## 实现计划（原始基线保留）

| 文档 | 来源技能 | 说明 |
|---|---|---|
| [Plan r4](tasks/plan.md) | planning-and-task-breakdown | 原串行序列 001→003→004→002 的历史安排，不是当前增量待执行计划 |
| [Task r4](tasks/todo.md) | planning-and-task-breakdown | 原四任务 AC 与历史验收引用保留 |

本次只补录既有代码，不生成新的执行安排。未来新增实现先审阅新的决定与有效规格，再按实际需要安排任务；这里不补造不存在的委派或 READY 记录。

## Task Contracts（原始委派历史）

| Task | Contract | 状态 | Deviation / Evidence |
|---|---|---|---|
| TASK-001 | [TASK-001](task-contract/TASK-001.md) | COMPLETED | 2026-09-23 历史：fmt/check、描述/登记行为验收；deviation 3 项属 Spec 落实 |
| TASK-002 | [TASK-002](task-contract/TASK-002.md) | COMPLETED | 2026-09-23 历史：lib 49、集成 6、BindError::Io/CLI source 链验证；旧接口不代表当前实现，本次未重跑历史 smoke |
| TASK-003 | [TASK-003](task-contract/TASK-003.md) | COMPLETED | 2026-09-23 历史：raft 单测 6、append 完成路径；写失败分支证据限制保留 |
| TASK-004 | [TASK-004](task-contract/TASK-004.md) | COMPLETED | 2026-09-23 历史：lib 49、集成 6、完整 LogId 读屏障；deviation none |

旧生命周期 TASK-011—016 及其索引按用户要求移除，不标成新的取消或接管执行，不复用编号；保留现行代码和已观察的验证结果，不因删除文档撤回实现。本次没有新 Contract。

## 实然文档与实现摘要

- [系统不变量](../../architecture/invariants.md)：描述先行、调用方创建 → 独立启动 → 登记、完整 LogId 视图水位、日志回调与实际失败边界。
- [模块边界](../../architecture/module-boundaries.md)：NodeStorage/Peer/RaftGroup/Server 职责及装配白名单。
- [请求生命周期](../../architecture/request-flow.md)：crate 根 reserve → bootstrap → Server::new → serve；每组创建/启动/登记的同一 deadline。
- [错误处理约定](../../conventions/error-handling.md)：ConfigLoadError、StartupError、BootstrapError、RaftStartError 的来源与出口。

当前实现：

1. SharedStorage 定义在 raft/log_store.rs；RocksDb 只封装引擎、私有 CF 名称和同步写策略。各 Region 复用一个 DB，视图/MVCC writer/revision/admission permit 按组独立。
2. StateMachine::new 只构造状态机；reader 是独立能力。create_raft 内部装配并返回 RaftGroup，私有字段保持同源 Raft/reader；Peer 只持有该组句柄。
3. NodeStorage::create_peer 只构造，Peer::start 独立初始化和等待就绪，add_peer 只登记。生产 bootstrap_region 是明确调用三步的调用方，不把 start 藏回 create_peer。
4. bootstrap 一次准备共享资源，每 Region 一个 task；提交前计算固定 10 秒 deadline。创建/启动/登记共用期限；首个普通失败/超时请求取消其他 task 后立即返回，不等待收束或回滚。
5. crate 根 start 建立固定生产描述，先 reserve 预留端口，再启动节点；返回的 Server 未监听。serve 才 listen、开放既有四类 gRPC service；不增加节点关闭框架。
6. ConfigLoadError 当前为显式 Display 加 source 的薄包装；StartupError 和 RaftStartError 使用透明聚合，BootstrapError 保留 Region 身份。直接 DB 打开保留原错误，OpenRaft storage trait 只保留其可得诊断；CLI 加载/启动失败 exit(1)，serve 失败按现有 anyhow 格式 panic。

## 应然 vs 实然差异

| 差异类型 | 原始基线 | 当前实然 | 原因／当前依据 | 后续事项 |
|---|---|---|---|---|
| 规范变更 | Spec r4 的 Server::bind/BindError 汇总装配 | crate 根 start/StartupError，node::bootstrap/BootstrapError，Server reserve/new/serve | 模块职责与网络开放时机分离；ADR-038 D3—D5 | 不恢复旧别名 |
| 规范变更 | 独立传递 Raft/ViewReader、状态机构造同时返回 reader | StateMachine::reader，RaftGroup 同源封装，Peer 只持组 | 本轮用户明确裁定；ADR-038 D1 | 跨模块不开放重新配对 |
| 规范变更 | create_peer 创建并隐式启动/等待就绪 | 调用方显式 create_peer → Peer::start → add_peer | 用户本轮纠正创建与启动必须分离；ADR-038 D2 | 同一组 deadline 不重置 |
| 实然澄清 | 原错误 Spec 将 ConfigLoadError 写作 transparent | 当前 Io/Toml 使用显式 Display，from/source 保留原对象；StartupError/RaftStartError 才透明聚合 | server/src/config.rs、lib.rs、raft.rs 的实际定义 | 不承诺透明层各自成为 source 节点 |
| 文档治理替换 | 旧生命周期 ADR/Spec/Plan/Task/六合同的待审、已完成叙事并存 | 按当前代码重建 ADR-038 与 Spec，删除旧增量文件，保留原四合同 | 用户本次明确要求；只改文档，不撤代码 | 2026-10-21 已封版，补录文本按现状接受 |
| 证据限制 | 并发/超时/取消的结构描述 | 无确定性注入交错或硬实时返回证明；DB/Raft I/O 故障、release panic=abort 未运行触发 | 当前阶段不做注入/冒烟测试，禁止生产埋点 | 不把结构核对写成测试通过 |

## 验证结果

| 检查项 | 状态 | 证据及时间边界 |
|---|---|---|
| 原始设计与任务审阅 | 历史已通过 | 2026-09-23 用户接受 ADR-036 r4/错误 Spec/四任务；原合同保留 |
| 原始代码与对抗审阅 | 历史已通过 | 原阶段记录：lib 49、集成 6；Stage007Advisor blockers 0；不作为新文本的审批或本次复跑证据 |
| 当前生命周期代码回归 | 前序同日已通过，本次未重跑 | 本会话 2026-10-04：cargo test --workspace --locked，50 个单元 + 7 个集成通过；显式独立 start、原生初始化拒绝、两组隔离、实际 gRPC 启停/读写均在输出中 |
| 当前格式与静态检查 | 前序同日已通过，本次未重跑 | cargo fmt --all -- --check；cargo clippy --workspace --all-targets --locked -- -D warnings。stable rustfmt 的 nightly-only 配置提示不代表这些选项已生效 |
| 本次源码/文档对应核对 | 已完成读取 | 对照 lib/start、server reserve/new/serve、node create_peer/bootstrap_region、Peer::start、RaftGroup、共享 CF 与错误类型；源码基线见下节 |
| 本次文档链接/索引/合同镜像 | 通过（本次执行） | 12 份文档、60 个相对链接、0 失效；原四合同状态与前向索引一致；旧增量 10 份文件已删除且无失效链接残留；7 个 Stage 目录/索引匹配，007 保持 in-progress；源码摘要未变化。链接检查不证明锚点、符号或语义，后者另按源码核对 |
| 本次独立对抗审阅 | 未执行 | 不复用旧 reviewer 对旧生命周期方案的结果；新 ADR/Spec 文本待用户审阅 |
| 注入/冒烟/故障恢复验证 | 本次未执行 | 当前约束；不新增生产 cfg(test) 钩子，不宣称完整取消收束或恢复 |

## 修订记录（2026-10-04）

- 原版本定位：Stage 007 最近已提交版本为 `706da88f0a3a5f691be04b1551cfc148a465bba5`；原始 ADR-036/错误 Spec r4/四任务文档原样保留。该提交不是当前工作区生命周期代码的版本。
- 修订范围：删除旧 `ADR-037-storage-bootstrap-and-client-server.md`、`spec/storage-lifecycle.md`、`tasks/lifecycle-plan.md`、`tasks/lifecycle-todo.md`、六份新增生命周期合同；新建 ADR-038 与 `spec/node-storage-lifecycle.md`，更新本 Stage 和活文档旧引用。
- 当前源码基线 SHA-256：`4b82580784052f8d30e3882671f79c441e46516f2df58e28ff9731e02a0f725e`。计算方法：下列相对路径按字典序排列，逐文件拼接 UTF-8 路径、NUL、原始内容、NUL，再计算 SHA-256。本次只改文档，完成时检查摘要未变化。

```text
Cargo.lock
Cargo.toml
server/src/bin/server.rs
server/src/config.rs
server/src/lib.rs
server/src/node.rs
server/src/peer.rs
server/src/raft.rs
server/src/raft/log_store.rs
server/src/raft/rocksdb.rs
server/src/raft/state_machine.rs
server/src/router.rs
server/src/server.rs
server/src/service.rs
server/tests/server.rs
```

- 新增实现任务／合同：无；本次是现行代码补录，不复用旧编号、不伪造 READY/COMPLETED 链。
- 封版：未进行；保持 in-progress，与 Stage INDEX 一致。

## 封版记录（2026-10-21）

- 用户裁定：ADR-038 与生命周期 Spec 的补录文本不再等待独立审阅，按现状接受并封版；补录性质（非实现前冻结）保留。
- 封版门禁核对：TASK-001—004 四份 Contract 正文均为 COMPLETED，无 DRAFT/READY/BLOCKED/CANCELLED，镜像一致；旧 TASK-011—016 文件已删除，无残留索引；Stage 内相对链接检查 0 失效。差异表 3 项规范变更与 1 项实然澄清的结论已沉淀于 architecture/invariants、request-flow、module-boundaries 与 conventions/error-handling；活文档已由后续 Stage 演进为现行版本，本 Stage 实然摘要保留 2026-10-04 时点表述。无标"否"差异，无需新增 tech-debt 登记；证据限制属项目级"不做注入测试"约束，关闭/生命周期相关债已由 2026-09-22 台账条目覆盖。
- 源码基线：2026-10-04 记录的 SHA-256 基线所列文件（含 server/src/raft/rocksdb.rs、server/src/router.rs 等）已被 Stage 011—014 合法演进或移除，摘要不再可比对；本 Stage 文档为该日快照，生命周期核心语义（create_peer → 独立 start → add_peer、RaftGroup 同源封装）与当前代码一致。
- 本次未重跑代码验证、未执行独立对抗审阅，按用户裁定接受；不以封版将历史验证记录冒充新证据。

## 学习摘要

- 生命周期分离必须体现在调用方的独立语句中，不能仅提取 start 方法又从 create 内隐式调用。
- 代码和用户裁定变化后，当前规范、历史证据与待审文本必须分开记录，不能混用旧合同状态或旧验证结果。

## 关联

- 上一轮：[Stage 006](../006-multiple-raft-skeleton/STAGE.md)，封版历史不回写。
- 技术依据：[OpenRaft 0.9.25](../../domain/openraft.md)；外部事实不替代系统不变量裁定。
- 下一步：无既定计划；运行时生命周期收口属未来另行裁定的工作。
