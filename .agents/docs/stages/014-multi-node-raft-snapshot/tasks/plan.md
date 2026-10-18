# 实施计划：多节点 Raft 网络、快照与启动成形

**版本**：修订 1
**状态**：TASK-001～014全部完成，R1/R2/R3合并审查通过，非文档实现已独立提交；用户于2026-10-19批准封版并提交文档，Stage为done，本次不重跑实现验收。

## 依据与语义边界

采用 [ADR-054](../docs/adr/ADR-054-multi-node-raft-network-snapshot.md)、[Spec](../spec/multi-node-raft-snapshot.md)、[接口输入](../spec/interfaces.md) 与[自包含设计](../../../design/raft-network-snapshot-multinode-plan.md)。成形路径、快照内容、传输编码、心跳与 NotLeader 语义已由用户裁决；本计划只安排落点、依赖、写集与检查点。

执行前补充裁定：用户选择 create_raft 直接接收 `&RaftConfig`（ADR D09、interfaces 修订2），TASK-006/010 已更新接口输入与消费者写集并重新核验；配置含义与任务 AC 保持不变。

规范准备时的单 Store/单 voter/无网络/无快照表述已由TASK-001迁移为批准目标；后续以真实运行证据逐项验收，不能以旧测试反向否决或把目标当已实现。

## 任务与波次

| 波次 | 任务 | 交付 | 必须先有的输入 |
|---|---|---|---|
| A | TASK-001（编排者执行） | 不变量、依赖白名单、错误模式正本迁移 | 已接受 ADR、已批准 Spec |
| B | TASK-002 | Scheduler Bootstrap V2 持久化与恢复 | TASK-001；S3 |
| B | TASK-004 | Config、双 socket 与通告 | TASK-001；S1 |
| B | TASK-009 | MVCC 逻辑快照记录与 opaque view | TASK-001；S6.2 |
| C | TASK-003 | Scheduler N peer 服务路径与心跳校验 | TASK-002；S3 |
| C | TASK-005 | 拓扑发现、StoreMeta 成员与 PeerNode 映射 | TASK-003、TASK-004；S1/S2/S4.3 |
| D | TASK-006 | Raft wire proto、出站网络与 PeerNode TypeConfig | TASK-005；S4.1/S4.2/S5 |
| E | TASK-007 | 入站 Raft 服务、Raft 实例注册表与 peer listener | TASK-006；S4.4/S5.3 |
| E | TASK-008 | 单 voter → learner → voter 成形与 readiness | TASK-005、TASK-006、TASK-007；S4.2 |
| F | TASK-010 | SnapshotFile、状态机方法、策略与配置 | TASK-004、TASK-008、TASK-009；S6 |
| F | TASK-012 | leader-only 心跳、完整 progress 与 client listener 门禁 | TASK-003、TASK-008、TASK-010；S7.1 |
| F | TASK-013 | NotLeader、gRPC 错误信封与 Go client 路由修正 | TASK-008、TASK-012；S7.2 |
| G | TASK-011 | 快照分块传输与 learner 追赶 | TASK-007、TASK-010；S5/S6 |
| H | TASK-014 | devstart 多节点编排、端到端验收与实然收口 | TASK-011、TASK-012、TASK-013；S8 |

并行只在同波次互不依赖且可写文件不重叠时成立：

- B：TASK-002（scheduler meta/model）、TASK-004（server config/bootstrap bind）、TASK-009（mvcc）互不重叠。
- C：TASK-003 在 B 后独占 scheduler service/metadata；TASK-005 依赖 TASK-003/004，独占 server bootstrap discovery/scheduler client/global_ctx。
- F 内部顺序：TASK-010 → TASK-012 → TASK-013。TASK-010 先完成 `create_raft` 调用点迁移（`node.rs`）；TASK-012 再改 `node.rs` 心跳类型与 `peer.rs::heartbeat_snapshot`；TASK-013 最后改 `peer.rs` NotLeader/execution/service/error proto/Go。`node.rs` 与 `peer.rs` 不得并行写。
- TASK-011 与 TASK-012 在 TASK-010 交接后可并行：前者独占 `raft/net.rs`、`server/raft.rs` 与新快照集成测试文件，后者独占 `node.rs`、`peer.rs`、`server.rs`、`scheduler.rs` 与其单元测试。TASK-011 不修改 `server.rs` 模块声明或已有公共测试入口；确需接线时由主 agent 串行安排。TASK-013 在 TASK-012 后执行，可与尚未结束的 TASK-011 并行；TASK-014 等三者全部交接后再开始。

## 中间状态与检查点

允许受控集成批次内生产者先改签名、消费者随后迁移；中间变更不得作为可运行交付提交。子 agent 实现期间不运行构建、测试、lint 或 formatter；交接后由主 agent 统一安排本检查点所需命令。依赖任务的实现交接与 Contract 完成验收分开：同批次下游可消费已交接的冻结接口，Contract 只在映射证据齐全后转为 COMPLETED。

1. **检查点 A（规范前置）**：TASK-001 完成静态验收；活文档不再与多节点/网络/快照/NotLeader 冲突；未冒称功能已实现。
2. **检查点 B（拓扑与配置）**：TASK-002/003 作为同一 Scheduler 集成批次统一验收，不在二者之间构建；TASK-004/005 与 TASK-009 的目标用例在各自实现交接后统一执行。记录 Scheduler V2 恢复、拓扑映射、单节点配置与 MVCC 逻辑恢复证据。
3. **检查点 C（传输与成形）**：TASK-006/007/008 按序完成后，统一执行真实 localhost socket 的三 RPC、注册表/监听顺序和三组 Raft 成形场景。
4. **检查点 D（快照）**：TASK-010/011 完成后执行快照文件生命周期、原子安装及 purge 后 learner 追赶场景；同时独立推进 TASK-012/013。共享测试入口或被读取实现仍在改动时，等待相关写入交接再运行。
5. **检查点 E（运行收口）**：TASK-012/013/014 完成后执行心跳门禁、NotLeader 路由和真实 devstart 3 节点 Range/CAS；统一执行 TASK-014/V4 的 Rust/Go 全量命令一次，复用结果覆盖各 Contract 的同命令要求。

只执行既有 Contract 的必要验收；不重跑 ADR/Spec/Contract 的已通过设计审查，不新增故障注入、模拟或额外冒烟检查。一个命令覆盖多个 AC 时引用同一份证据；审查修复后仅重跑受影响项，若修复影响最终全量结果则更新该结果。

## 共享文件与责任

- Scheduler 是单一集成批次：TASK-002 与 TASK-003 之间不设独立检查点，二者共同编译；可运行检查与 `Metadata::open` 验收放在 TASK-003 完成后。
- `scheduler/src/meta_store.rs`、`model.rs`：TASK-002 独占。
- `scheduler/src/metadata.rs`：TASK-002 负责 V2 类型、restore、`BootstrapPlan`/`plan_bootstrap`/`publish_bootstrap` 的 V2 适配；TASK-003 只做必要的服务调用点与测试适配。TASK-002 的 `Metadata::open` 验收在 TASK-003 完成后执行。
- `scheduler/src/service.rs`：TASK-003 独占。
- `server/src/config.rs`、`bootstrap.rs` 的 bind/start 顶层：TASK-004 负责 bind/config；TASK-005 在 TASK-004 后修改 discovery 段；TASK-007 在 TASK-005 后接 `start` 的 peer socket → `bootstrap_node` → `Server::new` 接线。
- `server/src/bootstrap/node.rs`：TASK-007 先加 listener 启动；TASK-008 在其后改 `region_start_timeout_ms` 期限来源。按 E 波次顺序写。
- `server/src/raft.rs` 的 `PeerNode` 定义与 `server/src/lib.rs` re-export：TASK-005 独占；TASK-006 在 TASK-005 后把 `PeerNode` 接入 `TypeConfig::Node`/NetworkFactory；TASK-008 改 RaftStartError/start 函数；TASK-010 改 SnapshotData/快照配置。按 C→D→E→F 顺序，不允许并行写。
- `server/src/scheduler.rs`：TASK-005 独占（新增 GetRegion/GetAllStores/StoreRecord/RegionRoute）；TASK-012 只扩展心跳输入。
- `server/src/node/global_ctx.rs`、`node.rs` 的 RegionMeta/StoreMeta/注册表：TASK-005 与 TASK-007 顺序修改；TASK-012 扩展 HeartbeatSnapshot。
- `server/src/raft/net.rs`：TASK-006 独占基础三 RPC；TASK-011 在 TASK-010 后追加快照分块联调。
- `server/src/raft/state_machine.rs`、`snapshot.rs`：TASK-010 独占。
- `server/src/mvcc/*`：TASK-009 独占。
- `server/src/peer.rs`、`peer/execution.rs`：TASK-008 → TASK-012 → TASK-013 顺序修改；TASK-008 完成成形，TASK-012 改 `heartbeat_snapshot`，TASK-013 再落 NotLeader 错误映射。TASK-012/013 不得并行写 `peer.rs`。
- `server/src/server.rs`：TASK-007（入站 listener 监督/限额）与 TASK-012（心跳/门禁）顺序修改。
- `protos/kubemeta/error.proto`、`client/go/*`：TASK-013 独占；Go 生成由 TASK-013 负责，写集包含 `client/go/client/v3/kv.go` 与 `txn.go` 的调用方适配（若需要）。
- 活文档：TASK-001 的前置正本与 TASK-014 的真实实现收口均由主 agent 亲自执行；同时同步 `.agents/docs/domain/openraft.md` 的本轮事实。sub agent 只读，不写任何 `.agents/docs/**`。

## 风险与应对

| 风险 | 处理 |
|---|---|
| 先改代码后补不变量/白名单 | TASK-001 是 A 波次硬前置；检查点 A 未通过不得进入 B |
| Scheduler V2 旧 key 被静默忽略 | TASK-002 使用新 key + 显式 V1 拒绝；TASK-003 在集成批次完成后覆盖 `Metadata::open`/服务恢复用例 |
| bootstrap 等待 N Store 的竞态 | 有界等待 + 具名 Topology 错误；AlreadyBootstrapped 通过 GetRegion 校验采纳 |
| peer listener/注册表晚于 Peer::start | TASK-007/008 的启动顺序用例；检查点 C 阻断 |
| learner 等待期不可入站 | create_peer 先登记 Raft 实例，add_peer 后登记 Router |
| 心跳由 follower 覆盖 Scheduler | TASK-012 leader-only + 发送前 `current_leader == self`；TASK-003 集合校验 |
| vote/append 线格式偏离或 Fatal 投影错误 | 只编码 `Fatal<u64>`；`APIError(Infallible)` 不可构造；TASK-006 真实往返用例 |
| append 超限 | PayloadTooLarge + entries hint；双侧 tonic 上限；TASK-006/011 |
| 快照安装先发布后落盘 | TASK-010 固定 decode→重建→rename+sync→发布；AC13 |
| 快照临时/正式文件误删 | SnapshotFile remove_on_drop；TASK-010 AC11 |
| fresh-start 被旧快照/旧目录污染 | 非空 region snap_dir fail-fast；TASK-010 AC11 |
| 无节点重入被误当缺陷 | ADR D01 明确；TASK-014 文档写明运行边界 |

## 授权与执行门禁

- ADR/Spec 已通过 StageSpecReviewer；14 份 Contract 已由 ContractReviewer 复审通过，状态 READY。
- 用户已于 2026-10-18 明确批准计划并要求执行；不再申请重复确认，按既有 Contract 与本计划推进。
- 实施由主 agent 分派 `task` sub agent 执行代码/测试；主 agent 负责任务拆分、接口约束、验收、审阅与集成，不直接编写实现代码。
- TASK-001 的活文档正本与 TASK-014 的文档收口由主 agent 亲自执行；子 agent 不修改 `.agents/docs/**`、Stage、Contract、Todo、INDEX 或 verify 记录。
- 实现交接时由主 agent 核对写集、接口和停止条件；多任务在下述批次一起交给 `reviewer` 审查，不为每个 Task 单独启动审查。命令结果与审查结论均满足后才完成相应 Contract；未运行项不得记为通过。
- 用户 2026-10-18 最新指令：主 agent 编排调度并验收；多个任务合并审查且交给 reviewer sub agent；只允许提交设计/文档之外的内容；不做多余验证。工作区只有主 agent 和本次委派的 sub agent。

## 执行批次与合并审查

任务编号、AC、Spec、ADR 和冻结接口保持修订 1；以下是执行安排补充，不改变 Contract 的语义输入与修改权限。

| 审查批次 | 实现调度 | 合并审查范围 | 通过条件 |
|---|---|---|---|
| R1：规范、拓扑与逻辑快照 | 主 agent 先完成 TASK-001；一批启动 Scheduler（TASK-002 → TASK-003）、配置（TASK-004）、MVCC（TASK-009）三个互斥写集的 task sub agent；TASK-003/004 交接后推进 TASK-005 | TASK-001、002、003、004、005、009，一次交给新的 reviewer | 检查点 A/B 的映射证据齐全；V2 恢复、完整 PeerNode 拓扑、配置与 MVCC 边界无阻断问题 |
| R2：Raft 数据面与成形 | R1 通过后按 TASK-006 → TASK-007 → TASK-008 顺序交接共享文件 | TASK-006、007、008，一次交给新的 reviewer，并授予 R1 相关接口只读权限 | 检查点 C 通过；线格式、远端错误、消息上限、入站顺序与完整成员映射一致 |
| R3：快照与运行闭环 | R2 通过后完成 TASK-010；一批启动 TASK-011 与 TASK-012；TASK-012 交接后推进 TASK-013；TASK-011/012/013 交接后推进 TASK-014 的 C1～C3，主 agent 完成 C4 | TASK-010、011、012、013、014，一次交给新的 reviewer，并授予前批相关实现只读权限 | 检查点 D/E 与 AC01～AC20 证据齐全；快照、水位、心跳、NotLeader 和 devstart 形成真实闭环 |

每次实现委派要求按顺序读取：已加载仓库规则 → Contract 指定的 architecture/conventions → 完整 READY Contract → 对应 Spec/interfaces/ADR 章节 → 目标实现及已授权的依赖内部。分派信封逐项列出精确可写文件、跨模块内部只读范围、已完成交接和冻结接口；sub agent 不修改文档、不操作 JJ、不越权修复其他任务。

同批次 Contract 可以交给同一实现 agent 顺序完成，但开始下一任务前须先读取其完整 Contract，不把多个 Contract 合成扩大权限的契约。每个 agent 交接文件/符号清单、逐 AC 实现说明、待统一执行的验证项、deviation 和错误上游假设；主 agent 维护唯一证据与状态记录。

reviewer 只读，阅读顺序为仓库规则 → 本批 Contract/任务 AC → 适用规范 → 最新实现与本批实际证据。审查覆盖跨任务语义、错误确定性、资源生命周期、模块依赖与验收遗漏；返回严重级别、路径/符号、触发条件、影响及修复要求，不以未运行命令声称验证通过。

审查发现由主 agent 按原 ownership 交回实现者；不产生新语义的修复留在原任务边界内，涉及新架构或越权时停止受影响分支并按 Contract 处理。由本批 reviewer 定向复审修复，禁止为同一未变化范围另开一轮全量审查。主 agent 读取最新修改，核对全部 AC 映射与概念一致性后完成 Contract、Todo 和 Stage 索引同步。

## 验收、提交与封版边界

- 主 agent 独占 `.agents/docs/**` 与全部 JJ 操作；子 agent 的“实现已交接”不等于任务已验收。
- R1/R2 不提交可能仍依赖后续启动、心跳或快照迁移的中间状态。R3 通过且所有有效任务验收后，形成一次完整、可运行的非文档实现提交。
- 提交前使用本次实际变更文件的显式 fileset 执行 `jj split`，只选代码、proto、配置、必要生成物及行为测试；排除 `.agents/docs/**`、所有 design/文档文件与无关文件。文档保留在工作副本，不随代码提交；不移动发布书签、不推送远端。
- 提交信息遵循[提交规范](../../../conventions/commits.md)：中文类型前缀，标题不带阶段或 ADR 编号；正文描述交付行为；尾部使用固定 `Stage:` 链接。建议标题：`feat: 实现多节点 Raft 复制与逻辑快照`。
- 提交前记录本次链接/索引检查，并核对选中 fileset 与排除范围；不以反复状态扫描替代验收证据。
- 最终交付提交 change/commit 标识、三批审查结论、AC01～AC20 证据索引、未提交文档清单与真实阻断项。用户未明确授权封版前不将 Stage 标为 done；任务完成与封版授权分别记录。

## 本次规划交付记录

- 2026-10-18：已落盘 R1/R2/R3 调度、合并审查、必要验收复用与非文档提交安排；未修改任务 AC、冻结接口或实现代码。
- 本次通过 Python `pathlib`/正则检查四份修改文档的 34 个相对链接，失效 0；14 份 Contract 均被 Stage 索引且保持 READY，遗漏/多余均为 0；Stage 与总索引均保持 draft。该检查仅证明路径存在和状态索引一致，不证明锚点或语义一致性。
- 规划交付时未启动实现/reviewer、未运行构建/测试、未提交；后续执行证据维护在verify/implementation.md与各Contract，设计/文档保持工作副本。
