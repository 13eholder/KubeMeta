# Task Contract：规范正本前置迁移

## Status

COMPLETED

已通过 READY 门禁：ADR-054 已接受、Spec/接口/Plan/Task 已核验；由编排者执行文档迁移，无 sub agent 委派。

## Task

- ID：TASK-001
- Source：[任务列表 TASK-001](../tasks/todo.md#task-001)，修订 1。
- Result：后续实现可以依赖一致的多节点、Raft 数据面、快照和 NotLeader 规范。

## Authority Sources

- Repository policy：`/home/zmy/work/k8s/KubeMeta/AGENTS.md`（硬规则、文档防腐、唯一正本）。
- ADR：[ADR-054](../docs/adr/ADR-054-multi-node-raft-network-snapshot.md) D01～D08。
- Spec：[多节点 Raft 网络、快照与启动成形](../spec/multi-node-raft-snapshot.md) R01～R10、AC01～AC20。
- Interfaces：[共享接口输入](../spec/interfaces.md) S1～S8。
- Depends on：ADR/Spec 审查通过（StageSpecReviewer 第三轮确认）。
- Input Revisions：ADR-054 2026-10-18；Spec 修订 1；interfaces 修订 1；Plan 修订 1；Task 修订 1。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-001/AC-01 | C1 / P1 | V1 |
| TASK-001/AC-02 | C2 / P2 | V2 |
| TASK-001/AC-03 | C3 / P3 | V3 |
| TASK-001/AC-04 | C1～C3 / P4 | V4 |

## Change Targets

### C1：不变量正本

- File：`.agents/docs/architecture/invariants.md`（修改）。
- Type / Structure：不适用；修改“运行时装配与身份”“Region 描述与路由”“Raft 日志与状态机”“启动与关闭”等与多节点相关的章节。
- Function / Method：不适用。
- Current Behavior：把系统描述为单 Store、单 voter、固定单 peer、无 Raft 网络、无快照；`peer_url` 仅登记。
- Target Behavior：写明 N Store/N voter、单全范围 Region、Scheduler 为拓扑权威；peer listener listen 先于 Raft 实例创建/入站登记；Raft 实例先于 `Peer::start` 入站；Router 在 start 成功后登记；快照构建/安装/purge 的目标语义；NotLeader 是客户端可见的重路由信号；fresh-start 与无节点重入约束保持不变。不得宣称运行时已验证。
- Interface：I1。

### C2：模块依赖白名单

- File：`.agents/docs/architecture/module-boundaries.md`（修改）。
- Type / Structure：不适用；修改“允许依赖与装配白名单”“禁止依赖”“机械检查清单”中与 raft、node、server、proto/tonic 相关的行。
- Function / Method：不适用。
- Current Behavior：`raft` 无网络依赖；禁止 node/peer/raft → 网络客户端；`server → raft` 未列入。
- Target Behavior：新增并限定 `raft → kubemeta-proto/tonic`（仅 Raft 数据面传输，不依赖 SchedulerClient/node/service）与 `server → raft`（仅入站适配）；`node` 的 heartbeat 快照保持协议无关，不依赖 Scheduler DTO；其余禁止项保留，禁止把例外扩大为控制面发现。
- Interface：I1。

### C3：错误模式正本

- File：`.agents/docs/conventions/error-handling.md`（修改）。
- Type / Structure：不适用；修改“先按失败性质决定行动”“请求、复制与回调的结果确定性”及相关错误分类章节。
- Function / Method：不适用。
- Current Behavior：无 NotLeader、PayloadTooLarge、快照安装失败和远端 Fatal 投影的分类。
- Target Behavior：区分 NotLeader（RefreshMetadata/NotApplied）、PayloadTooLarge（拆分重发）、Timeout/Unreachable/Network、远端 Fatal、快照 decode/install 失败；明确未知写不得重放，快照失败不得部分发布。具体不变量正文仍由 C1 唯一维护，错误文档只维护行动模式。
- Interface：I1。

## Preconditions

- ADR-054 已按当前修订接受；Spec/interfaces/Plan/Task 已核验。
- 本轮不要求代码、构建或测试先存在；不得把未实现能力写成已验证。
- 三份正本的当前内容已读取，理解单节点旧表述的绑定关系。
- 本任务只改文档，由主 agent 亲自执行，不分派 sub agent。

## Postconditions

- P1：C1 与 ADR D01～D08、Spec R01～R10 一致；未涉及约束保留。
- P2：C2 的白名单与禁止清单自洽；`raft` 不因新增数据面边获得 Scheduler/node 依赖。
- P3：C3 的错误行动模式与 C1 一致；不把普通不可用、未知写、快照安装失败混为一类。
- P4：三份活文档自包含，不引用 stages 路径、Stage 编号或 ADR 编号；相对链接可达。

## Owns

- 仅三份规范正本的定向迁移与本次编辑直接造成的链接修复。

## Does Not Own

- 代码、配置、生成物、实现状态、旧阶段记录、Spec/ADR 语义修改、兄弟任务的证据。

## Invariants

- AGENTS.md 硬规则：不变量优先；文档中文；代码不新增注释；活文档不引用 stages/ADR 编号。
- ADR D01/D03/D04/D05/D06/D07/D08 的语义边界。
- 现有 fresh-start、动态身份、Kernel 可见 API 子集和错误所有权约束保持不变。

## Interfaces

- Consumes：ADR-054、Spec、interfaces、现有活文档。
- Produces：后续实现可依赖的规范正本；无代码签名变化。
- C1～C3 Changes：无代码接口变化。
- C1～C3 Callers：后续 TASK-004～014 的 Contract 引用对应章节；不修改其正文。

## Allowed

- 修改 C1～C3；读取相关活文档与本任务上游输入；修复本次编辑直接造成的目标内链接。
- 章节内重排、措辞收敛和去除旧单节点描述由执行者决定。

## Ask First

- 需要改变已批准的 ADR/Spec 语义、写其他正本或追改历史记录。
- 发现三份正本之间存在无法在本任务内消解的实质冲突。

## Forbidden

- 复制整份设计进每个活文档；用链接替代正本关键规则。
- 宣称 runtime、测试或验收已完成。
- 修改源码、生成物、配置或无关文档。
- 在活文档中写入 stages 路径、Stage 编号或 ADR 编号。

## Verification

- V1：逐条核对 C1 与 ADR D01～D08、Spec R01～R10；确认 N voter、真实 PeerNode 初始化、启动顺序、快照、NotLeader 和 fresh-start 表述一致。
- V2：检查 C2 白名单与禁止清单无自相矛盾；`raft → proto/tonic` 仅数据面，`server → raft` 仅入站；node heartbeat 不依赖 Scheduler DTO。
- V3：检查 C3 的行动模式与 C1 一致；NotLeader/PayloadTooLarge/Fatal/快照失败/未知写分类无冲突。
- V4：grep 三份文档无 `stages/`、`ADR-`、Stage 编号引用；相对链接存在性检查通过并记录输出。

## Required Evidence

- 修改文件与章节：invariants 的身份/装配、NotLeader、逻辑快照、受信部署；module-boundaries 的数据面白名单、装配与禁止项；error-handling 的启动/运行分类、请求确定性与 Raft/快照错误行动。
- V1～V3：主 agent 已核对完整成员映射、真实成员初始化、监听/注册表/start/Router 顺序、快照原子发布、leader-only 心跳和 fresh-start；数据面依赖例外与禁止项一致；NotLeader 确定未生效与 OutcomeUnknown 不重放分离。
- V4：2026-10-18 Python pathlib/正则检查三份正本；6 个相对链接可达，无 stages/、ADR 编号或 Stage 编号引用，退出成功。
- Contract deviation：none；与真实代码冲突的上游假设：none（本任务为实现前规范迁移，未声称代码已经具备能力）。
- 未运行项：无；本任务不涉及运行时验收。对抗性审查随 R1 合并进行。

## Stop Conditions

- 发现 ADR/Spec 与现有活文档的冲突超出本任务可消解范围。
- 需要改变已批准语义、写其他正本或修改代码。
- 三份正本无法在不引用 stages/ADR 编号的前提下自包含。
