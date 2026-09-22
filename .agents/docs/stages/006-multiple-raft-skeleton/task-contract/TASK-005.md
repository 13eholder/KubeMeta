# Task Contract：活文档回沉淀与验收归档

## Status

COMPLETED

修订 r5；2026-09-22 DocsClosureWriter 完成五篇文档，Main 验收并修正文案归属，完成链接/索引检查及证据归档。用户要求结束追加复审、迅速收口；不重复代码验证，不提交、不封版。

## Task

- ID：TASK-005
- Source：[父 Task r5](../tasks/todo.md)，标题 TASK-005：活文档回沉淀与验收归档。
- Result：交付父 Task 的 AC-01、AC-02，不扩展相邻职责。

## Authority Sources

- Repository policy：仓库已加载规则；[模块边界](../../../architecture/module-boundaries.md)、[委派规范](../../../conventions/delegation.md)、[测试规范](../../../conventions/testing.md)。
- ADR：ADR-031/033/034 r1、ADR-032 r4 与 [ADR-035 r1](../docs/adr/ADR-035-resource-level-shutdown.md) 均已接受；原 D4 的全任务 join 表述不得回沉淀为当前保证。
- Spec：[主 Spec r5](../spec/multiple-raft-skeleton.md) 与 [Config Spec r2](../spec/shared-config.md)；如实区分项目完成任务、core/tick join、StateMachine 释放、new失败tick取消及DB句柄drop。
- Depends on：TASK-004；依赖未完成前不 READY。
- Input Revisions：ADR-035 r1、主 Spec/Plan/父 Task r5、Config Spec r2；验收完成后核对实际实现与全部前序证据，不以历史通过记录代替本次检查。
- 阅读顺序：适用仓库规则 → 上述 architecture/conventions → ADR → Spec → 父 Task → 本 Contract → Change Targets。内部只读授权：command/kv.rs、raft.rs、raft/state_machine.rs、raft/rocksdb.rs、raft/log_store.rs、现有 service/kv/convert.rs；仅用于理解边界，不允许跨模块调用这些内部路径。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-005/AC-01 | C1 / P1 | V1 |
| TASK-005/AC-02 | C2 / P2 | V2、V3 |

## Change Targets

### C1：活文档
- File：.agents/docs/architecture/overview.md、module-boundaries.md、request-flow.md、api-subset.md（四者均位于 architecture/，修改）。
- Type / Structure：不适用；章节为分层/当前边界、允许依赖白名单、请求与关闭生命周期、当前请求头与错误边界。
- Function / Method：不适用。
- Current Behavior：文档描述单 Region 身份与无范围校验/关闭路径。
- Target Behavior：记录 StoreMeta 添加/共享、GlobalCtx 唯一 Config、私有方法按需读配置且不缓存、Peer 运行 semaphore 例外、构造/创建/登记分离及范围/生命周期。TASK-002 已同步 router→node 只读配置许可，本任务核对后补充其他活文档；不把许可推迟到本任务才建立。
- 配置代码审阅遗留明确归属：module-boundaries.md“错误的统一暴露”须补 KeyOutOfRegion → FailedPrecondition（TASK-002 reviewer P3）；本任务 AC-01 验收时关闭，不保留至最终交付。
- Interface：I1。

### C2：本轮证据
- File：本目录相邻 verify/VERIFY.md（修改，精确路径由 Contract 所在目录 ../verify/VERIFY.md 定位）。
- Type / Structure：不适用；按 TASK/AC 的证据章节。
- Function / Method：不适用。
- Current Behavior：仅有文档创建验证，无实现证据。
- Target Behavior：记录实际命令、结果、文件/符号范围、每项 AC 证据与未完成事项；不覆盖原文档检查记录，不伪造历史通过结果。
- Interface：I1。

## Preconditions

- 上游文档批准、依赖任务验收完成，主模型逐项核验后才可执行；当前均不是默认已满足。
- 部署配置由部署方保证，目录 fresh；Command 形状由现有转换层建立。执行者不增加重复 validation 或恢复 fallback。

## Postconditions

- P1：父 AC-01 对应 Change Targets 可观察行为成立，证据按映射记录。
- P2：父 AC-02 对应 Change Targets 可观察行为成立，没有扩大接口或改变其他组/层职责。

## Owns

已实现行为文档和证据归档。

## Does Not Own

架构重新裁定、历史 Stage 改写、自动封版或宣布未执行验收通过。

## Invariants

- ADR-031：唯一 StoreMeta 经 Arc<GlobalCtx> 共享；每 Store 每 Region 至多一个副本；生产一个组，无 Peer 通信。
- Spec S12/S15：组内 revision、线性读及入队后 permit 归属不变；取消不撤销已接纳工作。
- 模块边界：只使用所属模块根出口；内部读取授权不产生依赖许可。

## Interfaces

- I1：无代码接口变化。仅文档描述与证据；父 Task 验收及 Contract 状态由主模型根据真实证据更新。
- Consumes：已完成 TASK-001—004 的证据、当前实现及批准后 ADR/Spec。
- Produces：自包含活文档与验证记录。

## Allowed

- 仅修改 C1 四篇活文档与 C2 验证文件；结构/函数不适用。
- 函数内部算法、私有 helper 与局部命名由执行者决定；不得以细节自由改变已批准语义。
- 每次只有一个代码写者；跳过格式化器、lint 和项目全量测试，中间只运行 Verification 指定的聚焦验证；TASK-004 由主模型统一执行最终检查。

## Ask First

- 修改 Change Targets 以外路径、修改公开签名或增加依赖；需要额外测试文件/领域知识文档时先申请精确写权限。

## Forbidden

- 自动分配全局 revision、动态 Region RPC、Peer 消息总线、持久目录/恢复、proto/config 兼容 shim。
- 修改 vendor/生成文件或封版历史；把 DRAFT 当 READY；测试失败时削弱断言或吞掉错误。

## Verification

- V1：C1/P1 → 对照真实模块出口与测试结果逐项核实四篇活文档；不得用链接代替关键语义正文。
- V2：C2/P2 → 执行 Markdown 相对链接目标检查及 Stage/Contract 索引检查，记录脚本与输出。逐项核对 TASK-001—005 AC 与实际证据，缺失项明确未完成。此检查不证明锚点、代码符号或语义，需人工逐项核实。
- V3：确认没有改写已封版 Stage；任务完成后主模型再同步状态镜像，用户未授权不得 done。

## Required Evidence

- AC-01/V1：四篇 architecture 活文档已对照当前实现更新：唯一 Config/StoreMeta、分步构造/创建/登记、完整范围门禁、资源级关闭与能力限制；module-boundaries 补 KeyOutOfRegion → FailedPrecondition，关闭 TASK-002 P3。Main 已读最终文档，修正 Peer 自建 Semaphore、bootstrap 编排关系及 create_peer 失败收尾归属。
- AC-02/V2/V3：VERIFY 保留历史，补齐 TASK-002—005 逐 AC 证据及既有 69 项测试、Clippy/格式检查、真实 smoke 结果。Main 使用 Python pathlib/re 扫描 Markdown 相对文件目标及五份 Contract/Stage 镜像、13 项 AC 映射；本轮无断链，历史 8 处断链保留；详见 [本次记录](../verify/VERIFY.md)。Stage/INDEX 保持 in-progress，无自动封版。
- 修改范围：四篇 architecture 与 VERIFY；无代码/接口变化。执行者未运行格式、lint、build 或测试；Main 不重复用户已认可的代码验证。
- Deviation：写入范围无偏离；执行者额外只读 server/src/lib.rs 超出列明读取范围，无写入或依赖扩大，已记录。上游假设冲突：none。

## Stop Conditions

- 上游版本变化、依赖未完成、内部类型/接口与本文不符。
- 必须越权写文件、引入新协议/范围例外、改变用户已确定前提才能完成。
- 无法证明 admission/关闭资源语义，或特殊 key 的真实使用与批准范围冲突；停止并报告具体符号和最小所需裁定。
