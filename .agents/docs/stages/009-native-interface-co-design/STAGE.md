# Stage 009：原生服务端接口重构与 Server／Client／Scheduler 协同设计

**类型**：refactor
**日期**：2026-10-11 — 2026-10-12
**状态**：done
**决策者**：项目用户

**立项批准**：2026-10-11 用户明确要求“创建 stage9，重构服务端接口，协同设计 server、client、scheduler”。此前用户已选择 B：精简参数接口，使用必要 etcd 派生结果与 error，定义 KubeMeta 原生错误并由客户端转换；计划复制必要客户端/proto，创建 `kubemetapb` 并修改 Rust 服务端。

**用户裁决**：[user_design.md](../../../../user_design.md) 为本轮 D01–D40 的新裁决依据。D03 要求迁移包路径后保持既有调用方式，即必要调用面的源码 drop-in；D20 原生业务错误放响应头；D21 对外转换为 etcd 错误；D37 将本轮交付明确收窄为原生协议定义＋Range/CAS。未实现的 Go 接口按用户 D01/D34–D36 裁决保留不可用入口；panic 的边界与非法请求处理仍需区分，不据此宣称完整 Kubernetes 运行兼容。

**追加裁决**：用户选择方案 7C（Go 完整构造与自动路由运行路径延后）、Region 保持现有范围且不实现 Compact；Rust 错误体系不重建；路由错误先判断是否可安全重试，最终才转换公开错误。其余细化建议接受，记录于 [ADR-041](docs/adr/ADR-041-native-contract-scope-and-errors.md)。当前仅一个 agent，不做额外写者防护检查。
**接任会话裁决（2026-10-11）**：用户允许互不依赖且文件集互斥的任务并行施工（覆盖默认单写者约束，已回写 delegation），并要求多次更改聚合为四批交 reviewer sub agent 审查；同日用户明确授权开始实现，验收与文档防腐由主模型执行，每个审查批次通过后提交代码（仅代码，不提交文档）。执行阶段波次/审查批/验收流程见[编排调度与验收计划](tasks/orchestration.md)。

**身份裁决**：RegionMismatch 仅比较 region_id；受信元数据与实际 Peer 的 peer_id 不一致必须 fail-fast，不定义普通 PeerMismatch RPC 错误或客户端重试分支。规则已回写系统不变量，未新增本轮运行字段/检查。

**当前阶段**：已封版（2026-10-12 用户确认）。十二任务 COMPLETED、R1–R4 审查关闭、封版门禁通过（V4：链接 0 断裂/镜像一致/无取消残留）；证据入口[实现审查记录](verify/implementation-review-log.md)。

## MISSION（本轮目标）

- 目标：以 Go 兼容调用面、KubeMeta 原生 RPC、内部 Command 三个契约重构服务端接口；协同确定 Go Client、Server、Scheduler 的元数据、读写、错误、路由、重试与生命周期边界，随后按冻结范围完成 clean cutover。
- 用户：唯一目标应用 Kubernetes v1.35.5 的存储接入，以及 KubeMeta 开发者。
- 成功标准：
  - AC-01：D01–D40 的本轮适用项形成明确裁定；D37 已限定原生协议定义＋Range/CAS；后续项写清范围与归属，不默默扩入 Scheduler、TSO 等运行实现。
  - AC-02：Go 导出方法、必要 etcd 派生类型/错误、复制清单，与原生 KV/Scheduler/元数据/错误契约逐项对应；Go/Rust 从同一份原生 schema 生成绑定。
  - AC-03：在现有单 Store/单 voter/有限 Region 装配下，原生 RPC → Command → Node/Peer/Raft/MVCC 的 Range/CAS 路径成立；请求原子性与当前一致性语义保持，不额外读回补齐事务结果。真实 RPC 调用者显式给出原生上下文；Go Client.New、自动发现/路由与 Scheduler 不列为本轮运行验收前提。
  - AC-04：原生响应与现有领域路径区分成功、明确未生效及结果未知；公开错误转换与“先按确定性判断可重试性，再映射”的目标客户端契约明确。Go 自动路由/重试运行实现延后，不以伪客户端或空缓存宣称验证通过。
  - AC-05：受影响原生服务入口、构建/生成配置、已有 RPC 测试与活文档同步迁移，移除旧 etcd 服务/转换路径，不保留双协议 shim 或假成功。必要 Go 兼容 API/proto 产物保留既有调用语法，其完整构造/运行与 Kubernetes 运行迁移延后；编译兼容与运行验收分别记录。
  - AC-06：冻结范围对应的单元与真实 RPC 集成验证，以及本次文档链接/Stage 索引检查均有实际证据；当前创建骨架不冒充任何运行验收。
- 约束：系统不变量最高优先级；当前业务语义、MVCC revision、Raft 应用进度读屏障与发布保证保持；额外语义变更先按有效裁定回写活文档。沿用顶层模块出口与依赖白名单；当前仅主模型一个 agent，不创建写者锁、不安排额外工作区并发/写者检查；不做注入/冒烟测试、不增加生产测试埋点；文档中文。
- 不做：完整 etcd API/clientv3 运行实现、Go 完整构造/自动发现/路由、Scheduler 运行实现、TSO、持久化/恢复、Auth/Cluster 管理业务、跨 Region 协调、全范围初始化、compact_rev_key 特殊绕过或其他假成功。补副本、Split、快照与 Watch/Compact/Lease/Status 业务化留后续；当前生产固定 Region 1 的受信装配保留，但不新增外部请求默认 Region 兜底。

## 应然文档（我们计划怎么做）

| 文档 | 来源技能 | 说明 |
|------|----------|------|
| [完整议题清单 D01–D40](../../design/kubemeta-client-server-scheduler-discussion.md) | api-and-interface-design、planning-and-task-breakdown | 唯一讨论清单；区分已确定方向与未接受建议，不是冻结规范 |
| [三方协同设计边界](design/coordination-boundaries.md) | api-and-interface-design、spec-driven-development | 契约责任、当前基线、活文档冲突与冻结门禁；讨论状态 |
| [详细 Spec](spec/native-interface-refactor.md) | spec-driven-development | 行为、实现边界、源文件/出口、迁移与验收；v2 reviewer 共识版，待用户确认 |
| [字段级 API 契约](design/native-api-contract.md) | api-and-interface-design | 四份完整 native schema、13 Scheduler 协议、必要 Go ABI、结果/错误映射唯一来源；v2 reviewer 共识版 |
| [D01–D40 裁决追踪](spec/decision-traceability.md) | spec-driven-development | 每项裁决的正文归属，避免遗漏；不建立第二份字段契约 |

## ADR（实现前决策，必填）

| ADR | 状态 | 决策内容 | 适用范围 |
|-----|------|----------|----------|
| [ADR-040](docs/adr/ADR-040-native-api-compatibility-boundary.md) | 已接受（用户明确选择方向） | B 精简 Go 入口、复制必要 etcd 代码、原生 kubemetapb/错误、客户端转换、Rust 原生服务端 clean cutover | 本轮架构方向；不代批 D01–D40 的具体接口与实现范围 |
| [ADR-041](docs/adr/ADR-041-native-contract-scope-and-errors.md) | 已接受（用户追加裁决） | 受限 Txn 语法、原生元数据与错误职责、重试优先于公开映射、Rust 错误体系不重建、方案 7C 与现有 Region 范围 | 本轮协议/服务端 Range/CAS；Go/Scheduler/TSO 运行延后 |

ADR-040/041 的方向与交付边界已接受。具体消息字段、类型和复制清单由 Spec/API 契约精确化；若出现新的架构选择，先追加并接受 ADR，不能以生成物或代码行为反向批准。无需重复提交已经接受的 7C、Region 范围和 Rust 错误边界。

## 实现计划

| 文档 | 来源技能 | 说明 |
|------|----------|------|
| [Plan](tasks/plan.md) | planning-and-task-breakdown | 十二任务、真实依赖与过渡编译/检查点；当前审查稿，不编码 |
| [Task／Todo](tasks/todo.md) | planning-and-task-breakdown | 稳定 Task/AC，父验收正文唯一来源，全部 pending |
| [执行知识手册](tasks/execution-handbook.md) | task-contract | 已核实调用面、签名/字段、helpers、结果错误、Rustcaller知识，自包含，不让worker外查 |
| [兼容六文件素材](design/compatibility-materials.md) | task-contract | 完整必要compat schema与gogo选项，执行者直接按固定输入落库 |
| [验证recipe](tasks/verification-recipes.md) | task-contract | 完整编译见证、实际RPC输入与预期/命令，不要求执行者发明验证 |
| [编排调度与验收计划](tasks/orchestration.md) | planning-and-task-breakdown | 并行波次/聚合审查批/逐任务验收；执行阶段调度正文 |

用户已明确授权本轮规划与契约审查，不将其解释为实现分派。首次READY前核验上游/计划接受、依赖证据和输入修订；本轮不自动编码。

## Task Contracts（委派执行边界）

| Task | Contract | 状态 | Deviation / Evidence |
|------|----------|------|----------------------|
| TASK-001 | [TASK-001](task-contract/TASK-001.md) | COMPLETED | 2026-10-11 验收：V1 复核 exit=0/3589B，descriptor 与 API §3/§4 字节级等同；AC-01～03 证据完整；deviation：仅注释/排版（不进 descriptor） |
| TASK-002 | [TASK-002](task-contract/TASK-002.md) | COMPLETED | 2026-10-11 验收：V1 复核 10906B、15 方法/stream 断言 PASS；V2 复核 build Finished + 50 passed；旧 exports 逐字节不变；deviation none |
| TASK-003 | [TASK-003](task-contract/TASK-003.md) | COMPLETED | 2026-10-11 验收+R2 minor 修复复核（版本冻结门禁/sha 一致）；deviation：2 处披露扩展 |
| TASK-004 | [TASK-004](task-contract/TASK-004.md) | COMPLETED | 2026-10-11 验收+R2 major 修复复核（已知描述归一 sentinel）；R2 复查 agree；deviation none |
| TASK-005 | [TASK-005](task-contract/TASK-005.md) | COMPLETED | 2026-10-11 验收：generate/build 复核通过、素材逐字全等、无服务/grpc 产物；deviation none |
| TASK-006 | [TASK-006](task-contract/TASK-006.md) | COMPLETED | 2026-10-11 二次验收：接口对齐 §7.3+SOURCES 刷新；R3 复查 agree；deviation：1 处位置披露 |
| TASK-007 | [TASK-007](task-contract/TASK-007.md) | COMPLETED | 2026-10-11 二次验收：构造 panic 映射落地；R3 复查 agree；deviation none |
| TASK-008 | [TASK-008](task-contract/TASK-008.md) | COMPLETED | 2026-10-11 验收：witness/纯方法测试复核通过、Revision=H 实证；deviation none |
| TASK-009 | [TASK-009](task-contract/TASK-009.md) | COMPLETED | 2026-10-11 二次验收：保守性修复+sentinel 通路；R3 复查 agree；deviation：4 处测试增强 |
| TASK-010 | [TASK-010](task-contract/TASK-010.md) | COMPLETED | 2026-10-11 验收：build/51 passed 复核、旧 wire codes 保持、epoch=(1,1)；deviation：3 处契约内执行选择 |
| TASK-011 | [TASK-011](task-contract/TASK-011.md) | COMPLETED | 2026-10-11 二次验收：空 key field 细化；R3 复查 agree；deviation none |
| TASK-012 | [TASK-012](task-contract/TASK-012.md) | COMPLETED | 2026-10-11 验收：ABI 见证+真实跨语言互通+活文档迁移+AC 闭环；deviation：3 处披露 |

Contract 正文是状态、ownership 与 Required Evidence 的事实来源；首次落盘即逐项前向索引。尚无实现分派，不能从索引表将契约反向改为READY或把取消/交接视为验收。

## 实然文档（我们实际做成了什么样）

- 已将 D01–D40 全部保存为 Markdown，未截取为少量议题。
- 已维护协同设计、ADR-040/041 与用户范围/身份裁决；Spec/API v2 完成 reviewer 共识，明确文档共识和 IDL 编译都不等于生产运行交付。
- 已将 Stage 009 登记至 INDEX。
- Spec/API、Plan/Todo/十二Contract与独立执行知识包已由同一reviewer达成agree（未决0）；实现阶段（2026-10-11/12）按[编排计划](tasks/orchestration.md)完成十二任务：四份 kubemetapb schema、Rust 生成接入与原生服务原子切换（旧 etcd wire 删除）、client/go 生成基线/兼容消息/核心 ABI/options/五方法包装/纯适配，跨产物 ABI 见证与真实 Go→Rust RPC 互通实测通过（历史 R=1/H=2、陈旧 CAS 无副作用）。

## 应然 vs 实然差异

| 差异类型 | 原始基线 | 当前结果 | 原因 | 批准依据／当前有效来源 | 后续事项 |
|----------|----------|----------|------|----------------------|----------|
| 规范变更（架构方向） | Multiple-Raft 设计 §8.4/阶段 0 继续扩展 etcd 请求头表达数据面路由 | 本轮以独立原生协议 kubemeta.v1 落地并切换生产路径；设计文档 §8.4/阶段 0 已加取代注记 | 用户区分兼容调用面与 KubeMeta wire，并选择 B | ADR-040；[ADR-041](docs/adr/ADR-041-native-contract-scope-and-errors.md)；Stage 009 实现 | 无（本轮已切换；设计其余阶段仍按其计划推进） |
| 前置文档冲突，未作为例外接受 | Multiple-Raft 基线 C1–C7 记录已批准；现行 invariants/API 子集仍记录旧范围、身份与读屏障 | 本轮实际涉及的数据面条款已在 api-subset/request-flow/module-boundaries 迁移为原生现状；C1–C7 其余条款（fresh-start/恢复、白名单扩展等）未回写，保持原状 | 既有裁定尚未全部同步，不能将目标状态当作已实现状态 | 系统不变量优先级；user_design.md D37 | C1–C7 回写属设计计划后续阶段执行项（见设计文档阶段 0 注记） |

实现阶段无新增规范偏离；各任务 deviation 均为契约内执行选择，逐份记录于 Contract Status 与本表镜像。

## 验证结果

| 检查项 | 状态 | 证据 |
|--------|------|------|
| 本轮 Markdown 相对链接、Stage 目录与 009 索引 | 以本次记录为准 | [文档检查记录](verify/doc-check.md)；检查后生成，不引用历史通过结果 |
| 用户裁决同步后的文档链路 | 以本次记录为准 | [裁决同步检查](verify/user-decision-doc-check.md)；不复用立项前的链接通过记录 |
| journal 源码核对与本次范围同步 | 以本次记录为准 | [本次核对记录](verify/txn-scope-doc-check.md)；不冒充 journal/compactor 的运行验证 |
| Spec/API 对抗审查共识 | agree，无剩余问题 | [审查与讨论记录](verify/spec-review.md)；首轮 1 major/5 minor，v2 全部关闭，不冒充运行验证 |
| 最终 Spec IDL／相对链接／索引 | 通过 | [最终文档与 IDL 检查](verify/spec-doc-check.md)：4 份 IDL 实际 protoc 编译，47 个相对链接有效，D01–D40 追踪完整；不证明 Go/Rust ABI 或运行 |
| Plan/Todo/十二执行Contract对抗审查 | agree，无剩余问题 | [本轮审查记录](verify/task-contract-review.md)；复用原reviewer，minor笔误已修订关闭 |
| 任务/权限/知识包/链接/IDL | 通过 | [本轮检查](verify/task-contract-doc-check.md)：12契约/36AC/DAG/镜像一致，181链接与12anchors有效，六compat IDL真实编译；不代表实现Task已完成 |
| Go/Rust 构建与真实 RPC 行为 | 通过（2026-10-12 记录） | [实现审查记录](verify/implementation-review-log.md) R1–R4；[Spec AC 证据对照](verify/implementation-results.md)：generate.sh/build/vet/clippy 全绿、server 集成 9 passed、跨语言真实互通（R=1/H=2、失败 CAS 无副作用）、消费者 ABI 编译见证；不冒充完整 K8s 运行 |

## 学习摘要

- 下次这样做：冻结素材+机械对照（descriptor 逐字节比对、素材 verbatim 落库）让无外部知识的执行者可靠交付；按依赖波次聚合审查（R2/R3 各抓出真实保守性/ABI 缺陷）不降低把关强度。
- 下次别这样做：不要把"待执行"的门禁当已闭环写进验收记录（R4 的 V4 教训），活文档不能凭记忆速写——逐字段核对代码后再落笔。

## 关联

- 上一轮 Stage：[Stage 008](../008-unit-test-relocation/STAGE.md)。
- 内部错误与生命周期依据：[Stage 007](../007-error-and-invariants/STAGE.md)（当前索引为 in-progress；本轮不改写其历史验收）。
- Multiple-Raft 当前骨架：[Stage 006](../006-multiple-raft-skeleton/STAGE.md)。
- 系统不变量：[invariants.md](../../architecture/invariants.md)。
- 当前调用面：[api-subset.md](../../architecture/api-subset.md)。
- 模块边界：[module-boundaries.md](../../architecture/module-boundaries.md)。
- 目标设计：[multiple-raft-scheduler-v2.md](../../design/multiple-raft-scheduler-v2.md)。
- 上游已核实事实：[etcd-go-client.md](../../domain/etcd-go-client.md)。
- 接任编排入口：[HANDOFF.md](HANDOFF.md)，包含本阶段目标、关闭的设计、当前状态、12任务/DAG、执行者知识要求、READY/调度/验收流程与已执行验证边界。
- 下一步：十二任务与 R1–R4 审查全部完成，封版门禁已执行（链接 0 断裂、镜像一致、ADR 已补实施结果）；待用户确认后转 done 并同步 INDEX。
