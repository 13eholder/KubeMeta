# Task Contract：规范正本迁移

## 状态（Status）

COMPLETED

已通过 READY 门禁（用户 2026-10-17 批准计划与接口并授权实施）；由编排者本人执行文档迁移，无 sub agent 委派。

## 父任务（Task）

- ID：TASK-001。
- Source：[任务列表 TASK-001](../tasks/todo.md#task-001)，修订 1。
- Result：后续实现可以依赖一致的不变量、依赖白名单和错误模式。

## 权威输入（Authority Sources）

阅读顺序：运行环境注入的仓库规则 → [ADR-053](../docs/adr/ADR-053-tso-watermark-read-write.md) D01～D10 → [Spec](../spec/tso-integration.md) R01～R09 → [接口输入](../spec/interfaces.md) → 下述三份目标全文。

输入版本：ADR-053 已接受于 2026-10-17；Spec 修订 4；接口输入修订 2；父 Task 修订 1；Plan 修订 2；自包含设计 SHA-256 为 `e51c6c1ad1db1f1f605aa26c0c332516bbb7e8a75a572b389b4c88053588ca1f`。运行规则优先；发现不属于上述已批准语义的冲突先报告。

## 验收映射（Acceptance Mapping）

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-001/AC-01 | C1 / P1 | V1 |
| TASK-001/AC-02 | C2 / P1 | V2 |
| TASK-001/AC-03 | C3 / P1 | V3 |

## 变更对象（Change Targets）

### C1：不变量

- File：`.agents/docs/architecture/invariants.md`，修改。
- 结构/函数：不适用；章节为“读屏障与发布视图”“MVCC 命令与业务结果”，新增 TSO 上界与发号不变量的必要正文。
- 当前：业务 revision 与变更一一对应；普通读依赖 ensure_linearizable；不校验 revision 上限。
- 目标：写明稀疏 r、F、有效空操作、RevisionReject、Advance 与同视图读；Scheduler 计算时溢出 fail-fast；MVCC 不重复数值上限校验。保留受信部署、身份和存储回调约束，避免把尚未实现能力写成已验证。
- Interface：I1。

### C2：依赖白名单

- File：`.agents/docs/architecture/module-boundaries.md`，修改。
- 结构/函数：不适用；“允许依赖与装配白名单”“scheduler crate 模块边界”“错误的统一暴露”。
- 当前：node/peer 禁止网络客户端依赖，Tso 标 UNIMPLEMENTED。
- 目标：明确 Peer 经 scheduler 根的窄句柄取号，node 只注入；raft/mvcc 无网络依赖；Scheduler tso→metadata/meta_store，service/server 通过根出口装配。保留其余白名单，不因只读授权允许内部穿透。接口职责写清，运行实现状态留给最终收口。
- Interface：I1。

### C3：错误模式

- File：`.agents/docs/conventions/error-handling.md`，修改。
- 结构/函数：不适用；“先按失败性质决定行动”“请求、复制与回调的结果确定性”及相关 Scheduler fatal 规则。
- 当前：含空操作不推进 revision、读屏障旧 LogId 口径。
- 目标：空操作是正常业务结果但推进 F；TSO admission 前失败与 Raft 后未知分开；RevisionReject 有限替换和原 deadline；计算溢出与提交 I/O 故障分开。具体不变量正文仍由 C1 唯一维护，错误文档只维护行动模式。
- Interface：I1。

## 接口（Interfaces）

I1：无代码签名或 wire 变化。三份文档分别是规则、依赖、错误模式正本；外部引用路径保持。其余活文档的运行描述由 TASK-009 根据真实实现更新，不能提前标注 Tso 已交付。

## 前置与后置（Preconditions / Postconditions）

- 前置：用户已批准 ADR 所列语义；此任务不需要 TSO 代码先存在。
- P1：C1～C3 对已批准变化表述一致，保留未涉及规则；活文档自包含，无 stages 路径/编号/ADR 编号引用；无新的权限或行为例外。

## 职责（Owns / Does Not Own）

Owns：仅三份规范正本的定向迁移。
Does Not Own：代码、配置、实现状态、旧阶段、Spec/ADR 的语义修改、兄弟任务证据。

## 不变量（Invariants）

遵守 ADR D01/D03/D04/D05/D08/D09。心跳 watermark 保持日志 index；不能将 F 塞入既有心跳字段。Store fresh-start、动态身份和客户端参数校验责任均不改变。

## 权限（Allowed / Ask First / Forbidden）

- Allowed：仅 C1～C3；读相关现行活文档与本任务上游输入，修复本次编辑直接造成的目标内链接。
- Ask First：需要改变批准语义、写其他正本或追改历史记录。
- Forbidden：复制整份设计进每个活文档；用链接替代正本关键规则；宣称 runtime/测试已完成；修改源码、生成物或全局配置。

## 验证（Verification）

- V1：逐条核对 C1 与 ADR D02～D06，确认 F、r、C/H 不混用，空库按本次 C 而非固定 1。
- V2：检查 C2 的许可和禁令无自相矛盾，现有模块根/命令/配置职责保持；检查活文档未引用阶段路径或编号。
- V3：检查 C3 的错误处置与 C1 一致，真实 I/O 不误归 panic、未知写不误归无效果；执行目标文档相对链接存在性检查并记录结果。

## 必交证据（Required Evidence）

修改文件/章节、V1～V3 的核对结果与链接检查输出；Contract deviation 或 none；发现的源文档冲突及处置。无需构建/测试，不引用历史通过结果。

### Required Evidence 回填（2026-10-17，编排者）

- 修改文件/章节：`invariants.md`（最后核实日期；新增“全局 revision 发号”节；重写“读屏障与发布视图”；重写“MVCC 命令与业务结果”三条）；`module-boundaries.md`（最后核实日期；白名单 peer/scheduler/node/bootstrap 行、装配禁令段、scheduler 模块描述、scheduler crate 表新增 tso 行与 service 行、机械检查清单网络禁令行、client/go 边界补 TSO 消费句、“错误的统一暴露”写结果分支补 RevisionReject）；`error-handling.md`（最后核实日期；四行失败性质表、Scheduler 节新增 TSO 数值与持久化条目、结果确定性节重写 TSO/admission 前失败、RevisionReject 有限重提、水位读屏障三条）。
- V1：C1 与 ADR-053 D02～D06 逐条对应——C/H 分离与先落盘后应答、B=max(C,min_revision) 区间与 peek 不加一、计算时溢出 fail-fast、稀疏 r 与 F 解耦及 RevisionReject 无效果、Advance 幂等 max 与同一 AppliedView 完整发布、新鲜 peek/固定目标扫描/分页固定快照均已写入 invariants 正文；F 初始 0 已写明；空库按本次 peek 的 C 而非固定 1（废号使 C>1 时响应头仍为 C）。
- V2：白名单与机械检查清单同步修正（node/raft/mvcc → 网络客户端禁令替换旧 node/peer/raft 行），peer 经 scheduler 根窄句柄取号、node 仅注入、raft/mvcc 无网络依赖；三份文档 grep 无 `ADR-`/`stages/`/`Stage 编号` 引用。
- V3：错误文档行动模式与不变量正文一致（有效空操作推进 F、溢出 fail-fast 于提交/发布/响应之前、上界持久化走 poison/fatal、admission 前失败与 Raft 后未知分开）；机械检查输出：旧语义词（ensure_linearizable、read_log_id、不推进业务 revision、Tso UNIMPLEMENTED、本地自增）零残留；三份文档全部相对链接可达。
- Contract deviation：none。
- 与真实代码冲突的上游假设：none（本任务无代码前置；活文档不宣称 Tso runtime 已交付，运行实现状态留待 TASK-009 收口）。

## 停止条件（Stop Conditions）

发现已批准语义之外的新冲突、要求改变受信前提、需要给旧阶段追补决定，立即报告；不得以现有代码行为反向改写裁定。
