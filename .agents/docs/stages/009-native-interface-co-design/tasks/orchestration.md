# 编排调度与验收计划：Stage 009 实现阶段

**修订**：v1（2026-10-11）。
**性质**：执行阶段调度与验收预案；不取代 [Spec](../spec/native-interface-refactor.md)、[API](../design/native-api-contract.md)、[Todo](todo.md) 与各 [Contract](../task-contract/TASK-001.md) 的权威正文。生产实现尚未开始；按 [HANDOFF](../HANDOFF.md) §6.2，启动执行仍需用户在接任会话中的明确指令。

## 0. 接任会话用户裁决记录（2026-10-11）

1. **并行施工授权**：DAG 上互不依赖、且 Contract 文件集互斥的任务，允许两个执行 sub agent 并行实现。该授权覆盖 HANDOFF §6.5 与 [delegation](../../../conventions/delegation.md) 并发约束中"文件互不重叠也不得并发修改"的默认串行规则（已回写该文档）；主模型仍不与执行者同时改代码，串行链任务仍串行。
2. **聚合审查**：多个任务的更改聚合成批交 reviewer sub agent 对抗审查，不逐任务触发。
3. 其余门禁不变：READY 逐项核验、前置必须真实 COMPLETED、并行写者文件集互斥、review 只读、不重开已关闭设计。

## 1. 调度模型

- **写者规则**：同一波内并行执行者的 Change Targets 文件集先由主模型核对互斥（§2 证据列）再派发；主模型不同时改代码；reviewer 只读。
- **READY 门禁（逐项，不批量）**：全部直接前置 Contract COMPLETED 且证据复核通过 + 覆盖该前置的审查批（§3）无未处置 major + 输入版本（Plan §2 SHA / Contract Input Revisions）未变。每波只激活该波任务的 Contract。
- **派发信封**：按 task-contract 技能步骤 9——给 Contract 精确路径 + 阅读顺序（Contract → [手册](execution-handbook.md)/[素材](../design/compatibility-materials.md)/[recipe](verification-recipes.md) 相关节 → 目标文件）+ 明确"不外查外部源码、实际与资料不符即停"。不复制第二份契约正文。
- **节奏**：执行者交回 Required Evidence → 主模型按 §4 逐任务验收 → COMPLETED → 推动下一波 READY；波次边界触发审查批（§3）。

## 2. 波次编排

任务依赖（DAG，无环）：

```mermaid
flowchart TD
    T001[TASK-001 meta/error schema] --> T002[TASK-002 KV/Scheduler schema + Rust 生成]
    T002 --> T003[TASK-003 Go module/生成基线]
    T002 --> T010[TASK-010 静态 epoch/错误信息]
    T003 --> T004[TASK-004 兼容 KV/MVCC + rpctypes]
    T002 --> T011[TASK-011 原生服务原子切换]
    T010 --> T011
    T004 --> T005[TASK-005 附属兼容消息闭包]
    T005 --> T006[TASK-006 Go 核心 ABI]
    T006 --> T007[TASK-007 options/受限 Txn]
    T007 --> T008[TASK-008 五方法包装]
    T002 --> T009[TASK-009 正规化/结果/错误适配]
    T005 --> T009
    T007 --> T009
    T008 --> T012[TASK-012 跨产物验收]
    T009 --> T012
    T011 --> T012
```

| 波次 | 任务（∥＝并行） | 前置 | 文件域与互斥证据 |
|---|---|---|---|
| W1 | 001 | — | `proto/protos/kubemetapb/{meta,error}.proto` 新增 |
| W2 | 002 | 001 | `kubemetapb/{kv,scheduler}.proto`、`proto/{build.rs,src/lib.rs,Cargo.toml}` |
| W3 | 003 ∥ 010 | 002 | 003＝`client/go/**` 与 `proto/protos/etcdcompat/SOURCES.md`；010＝`server/src|tests/**`；零交集 |
| W4 | 004 ∥ 011 | 003；002+010 | 004＝`proto/protos/etcdcompat/{mvcc,kv}.proto`、`client/go/api/v3/**`、`client/go/go.{mod,sum}`；011＝`server/**`、`proto/{build.rs,src/lib.rs}`、删 `proto/protos/etcd/api/**` 与 VERSION；etcdcompat 与 gogo.proto 由 011 Contract 明确保留不删；零交集 |
| W5 | 005 | 004 | `proto/protos/etcdcompat/{watch,lease,maintenance,cluster}.proto` + 生成物 |
| W6 | 006 | 005 | `client/go/client/v3/{config,client,interfaces,types,op,compare}.go` |
| W7 | 007 | 006 | `client/v3/{op,compare,txn,ctx,compact_op}.go`（对 006 文件的接续编辑，显式串行交接） |
| W8 | 008 ∥ 009 | 007；002+005+007 | 008＝`client/v3/kubernetes/**` 与 `client/v3/watch{,_test}.go`；009＝`client/go/internal/compat/**`；009 Contract 禁 import `client/v3`，文件与依赖方向双重防冲突 |
| W9 | 012 | 008+009+011 | 临时见证目录（recipe A/D/E）+ `verify/**` + 活文档 |

- 关键链 001→002→003→004→005→006→007→008→012 共 9 波；003∥010、004∥011、008∥009 是 DAG 允许的全部并行对，其余任务均在关键链上。
- 构建并发：W3/W4 中 cargo 与 go 互不共享构建产物；W8 两个 go 执行者仅共享 module cache，go 命令并发安全。
- 单波失败不阻塞另一支：W3 中 010 未过验收不阻塞 004 的 READY（004 只依赖 003），但 W4 派发前 011 的前置（002+010）必须齐。

## 3. 聚合审查批（reviewer sub agent）

| 批 | 时机（阻断下一波派发） | 覆盖任务 | 审查重点 | 对应 [Plan §5](plan.md) CP |
|---|---|---|---|---|
| R1 | W2 完成后，阻断 W3 | 001、002 | schema 与 API §3–§6 逐字段/编号/oneof/Bytes、生成出口、无 PeerMismatch 与空服务 | CP-01 |
| R2 | W4 完成后，阻断 W5 | 003、004、010、011 | 工具固定与可重复生成、compat 冻结素材落库保 ABI、epoch 初始 (1,1) 与错误数据在发生处、原子切换无双注册/无中间断编译、旧 wire 删除闭包完整 | CP-04 |
| R3 | W8 完成后，阻断 W9 | 005、006、007、008、009 | 消息闭包与源字段形状、ABI type 相互引用闭合、options/受限 Txn 表达、包装 Revision=H 与失败同次回读、适配无 facade 循环、错误分类确定性 | CP-02、CP-03 |
| R4 | W9 完成后 | 012 | 消费者 drop-in 编译见证、真实 RPC 互通、全 AC 证据闭环、活文档迁移与链接/索引检查 | CP-05 |

- 审查批阻断下一波派发：reviewer 发现问题的返工爆炸半径 ≤ 一个波次；代价是四轮审查串在关键路径上，换取聚合审查的轮次压缩。
- reviewer 信封：阅读顺序（AGENTS → [invariants](../../../architecture/invariants.md) → 本批 Contract → 手册相关节 → 实际变更文件）；只读范围＝本批任务文件域 + Stage 文档；重点＝契约合规、不变量、[testing](../../../conventions/testing.md)（禁 wording/mock-echo/抄写测试）、Forbidden 项；明确不得重开已关闭设计（7C、身份裁决、错误边界、Region 范围）。
- findings 处置：minor → 主模型派单写者修复并补证据，原 Contract 记 deviation；major → 相关 Contract 退 READY/DRAFT，下游按 task-contract 技能"上游变化与 READY 失效"重验后重派；审查结论落 `verify/`。

## 4. 逐任务验收（主模型）

执行者交回后、COMPLETED 前逐项执行：

1. **范围合规**：实际修改文件/符号清单（含新增私有 helper）对照 Change Targets 与 Allowed；越权即退回。
2. **证据复核**：重跑该 Contract 的 V 主命令（编译/测试），实际输出与 Required Evidence 一致；不以执行者自述替代。
3. **导出迁移**：涉及导出符号变更（010/011 Rust、006 起 Go 新包）按工具政策用 LSP refs 复核 caller 闭包。
4. **契约合规抽查**：Forbidden/Invariants 关键项逐批固定抽查——010 未动 CommandMeta 三字段、011 无双注册/无 fallback、009 无 `client/v3` import、008 未用 R 覆盖 H。
5. **Required Evidence 完整**：Task AC 逐项映射、deviation（或 none）、上游假设冲突（或 none）。
6. **状态同步**：通过后 Contract→COMPLETED → Todo 勾选 → STAGE.md 镜像更新；非 none deviation 同时入 Stage 差异表。

波次边界由主模型统一复跑 [Plan §5](plan.md) 对应 CP 命令；CP 证据与单任务证据分开记录，不互相冒充。

## 5. 异常路径与固定边界

- **Stop Condition 上报**：执行者发现源码与手册矛盾、需要越权、前置不实 → 停止交主模型；主模型消解后修上游输入并按 READY 失效处理，不可消解上报用户。
- **固定边界**：不重开已关闭设计；不双协议/fallback/默认 Region/临时 epoch；不做注入/冒烟/生产 cfg(test) 钩子；012 不越权补实现；全部 Contract COMPLETED 前不申请封版，封版按 stage 技能完整门禁（索引/终态/差异/链接等价检查/学习摘要）执行。

## 6. 启动前检查

- [ ] 用户明确启动指令已记录（接任会话）。
- [ ] Stage 视情况转 in-progress 并同步 INDEX。
- [ ] TASK-001 Contract 完整性/AC 映射/Plan §2 输入 SHA 复核 → DRAFT→READY → STAGE 镜像。
- [ ] 分派信封含 Contract 路径、阅读顺序、知识包节号与停止条件。
