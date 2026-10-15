# ADR-053：全局 TSO、Region 水位与读写语义切换

## 状态

已接受（2026-10-17，架构语义）。用户在逐轮讨论中批准 Q1～Q13，随后授权形成完整设计并创建新阶段的 Stage、ADR、Spec。接受范围是下述既定语义；本次只交付文档，具体代码任务和可写委派尚未授权。

## 背景

Scheduler 已有 Tso 双向流 schema，但 handler 立即返回 UNIMPLEMENTED。Server 目前由 MVCC apply 内部自增 revision，CAS compare 失败和空删除不推进它；Range 使用 ensure_linearizable 与完整 LogId 校验，并相对本地 MVCC revision 判断未来版本。

仅接通发号会留下两套不一致的语义：预分配产生的空洞不再等于数据修改次数，读却仍可能把合法稀疏 revision 判为未来版本；取消、读写竞争和晚到日志也可能使低号写在已返回快照之后生效。因此本轮同时切换发号、apply 围栏、视图发布和读屏障。

## 决定

### D01：完整切换，保持当前部署范围

同时交付 Scheduler TSO、Server 预分配写、Region 水位 F 和 Range 水位读屏障。继续单 Store、单 voter、固定有限 Region 与动态身份；Store fresh-start，业务数据不恢复。Scheduler 上界先持久化后应答、正常重开从上界继续，独立于 Store 的恢复能力。

不做旧日志兼容、升级围栏、双 revision 来源、自动回退；不引入 Watch、Lease、Compact、Split、补副本、快照、多节点 Raft 或高可用 Scheduler。旧数据迁移不能成为本轮隐含前置工作。

依据：Q1、Q2。选择完整切换是为了使读写在同一 revision 合同下运行；fresh-start 允许删除旧本地自增日志执行分支。

### D02：分离当前值 C 与预留上界 H

TSO 使用有符号 i64 revision，独立于 u64 元数据 ID allocator。H 是同步持久化的包含端点上界，C 是逻辑当前值，保持 C≤H。新建 Scheduler C=1，首次取号为 2；Region 初始 F=0。空库最新读也以本次 peek 的 C 为目标，F<C 时执行 Advance(C)；仅在 C=1 时对应 Advance(1) 和响应 revision 1。有效空删除或废号使 C>1 时，空库响应头仍为 C。

分配 count=n 时，B=max(C,min_revision)，返回 [B+1,B+n]，新 C=B+n。peek 的新 C=max(C,min_revision)，不额外加一。只有候选 C 超过 H 才需要先扩容落盘。单纯扩 H 不改变运行中的 C；Scheduler 正常重开设置 C=H，剩余窗口废弃。

依据：Q6、Q10。窗口用于降低同步持久化频率，不用于让每次读平白推进一个窗口。

### D03：计算时溢出 fail-fast

Scheduler 在计算候选分配结果时使用受检算术或更宽中间类型。需要发出的号码超过 i64::MAX，立即 fail-fast，发生在提交、内存发布和响应之前。不返回普通耗尽错误，不允许回绕到负数再观察，不用饱和运算重复发号。

预留余量可以用更宽计算截到 i64::MAX；这是合法上界选取，不是饱和发号。C=i64::MAX 时 peek 仍可成功，任何非零分配终止进程。调度任务中的 panic 必须被服务监督传播，不能只杀死一条流。

依据：用户明确将 Q8 改为 Scheduler 边界校验、溢出 fail-fast，并在 Q8.1 确认“计算时”。这覆盖普通 IdExhausted 的原建议。

### D04：稀疏 revision 与水位解耦

Raft 状态机唯一拥有 F。有效 Txn 的 r>F，apply 后 F=r；实际数据修改使用 r 写版本。CAS compare 失败、删除不存在 key 也是有效业务执行，推进 F 并返回 r，但不创建 MVCC 版本。

r≤F 的 Txn 为 RevisionReject，不求值 compare、不修改 MVCC、不推进 F；日志应用进度仍推进。MVCC 消费显式 r，不发号、不感知 Raft term 或网络。

依据：Q4。F 代表封闭的 revision 区间，不代表数据修改次数。

### D05：Advance 幂等与完整发布

Advance(T) 将 F 更新为 max(F,T)，T≤F 为正常成功空操作，不触发 RevisionReject。它不产生数据版本，但与其他日志一样推进 last_applied。F、MVCC、完整 LogId 和 membership 在同一 AppliedView 中发布，先于 apply 返回。

读取先确认完整视图的 F 满足目标；不足时走真实 Advance。只有屏障已成功却无法观察到承诺的视图时才 fail-fast，普通尚未追上的状态不是不变量破坏。

依据：Q9。该决定同时防止重复 Advance 被误判失败和视图字段跨版本拼接。

### D06：新鲜 peek 与 Range 合同

只允许 peek 发出前已入批的读共享其结果；后到读进入新批次。令本次 peek 返回 C：最新读目标为 C，指定正 revision R≤C 时目标为 R，成功响应头都返回 C；R>C 返回 FutureRevision。读必须扫描满足目标水位的同一完整视图，并按固定目标做历史过滤，而不是扫描该视图的最新数据。

稀疏 revision 是合法快照，KV create_revision/mod_revision 仍是实际数据版本。分页固定原快照 R，不能随后续响应头 C 漂移。原生负 revision 的既有成功空结果和 Go 客户端独占负值拒绝职责保持不变。

依据：Q5、Q13。快照目标与当前值分离，确保后到读包含此前已完成写，历史读不被本地最后修改 revision 误拒绝。

### D07：流模式与顺序关联

保留既有 proto 字段和编号。peek=true 要求 count=0；分配要求非零 uint32 count；min_revision 必须非负。peek 返回 first_revision=0、count=0、current_revision=C；分配返回区间首号、原 count 和末号。模式非法走 InvalidRequest 信封，不改状态；同流逐请求顺序响应，业务错误也占响应位置且不终止流。

Scheduler 只计算区间端点，不按 count 分配数组。Server 不预取、不回收号码；发出后取消的槽位作废，不能转赠后续请求。已取消 exchange 必须消费响应槽位或废弃整条旧流，避免关联错位。

依据：Q11 以及 Q7 的不回收和取消边界。无 request ID 的协议必须以严格次序或整流代次隔离保持关联。

### D08：以 Raft admission 区分结果不确定性

TSO 响应未知时可在原绝对 deadline 内废号重取，因为尚未形成业务提案；这类失败对写是 NotAdmitted，对读是 ReadUnavailable。禁止退回本地发号、缓存 peek 或旧视图。

Raft admission 后没有终态是 OutcomeUnknown，不得盲目重放。只有确定 RevisionReject 才允许首次之外最多 3 次替换提案。全部尝试共享原 deadline，取消、过期或次数耗尽后不再启动新提案。均确定未生效时返回 NotAdmitted。permit 持有到真实回执终结，不因调用方取消提前释放。

依据：Q7、Q12。号码可以浪费，业务写不能因结果未知而重复执行。

### D09：依赖注入与持久化职责

执行设计采用窄 TSO 句柄由 bootstrap/node 注入 Peer，Peer 经 scheduler 模块根调用网络能力；网络模块不反向依赖 Peer/Raft/MVCC，raft/mvcc 继续无网络依赖。该依赖变化必须显式更新白名单，不能穿透内部模块。

Scheduler 的 TSO 业务状态独立于路由视图与 ID allocator；MetaStore 拥有记录编码，Metadata 协调硬状态提交，service 只做协议适配。提交开始后必须完成取消安全收尾，失败进入现有 fatal/poisoned 收束。

这是既定目标的实施细化，完整约束记录在[自包含实施设计](../../../../design/tso-scheduler-server-implementation.md)第 4、6、11 节。Rust 精确签名与任务 ownership 在可写分派前冻结，不由本 ADR 虚构当前已有符号。

### D10：文档充分性与实施门禁

“设计足够”指实现者不必再裁定外部可见语义和正确性边界，不要求先规定每个内部 helper。当前最高优先级不变量仍描述切换前行为；代码实现前必须将已批准的 revision、水位、读屏障和依赖变化同步到其唯一活文档正本，保留其他约束。不能通过现有代码或旧测试反向否决本轮人类裁定。

依据：Q3。ADR 记录原因，Spec 定义阶段目标与验收映射，自包含设计完整承载可携带的执行语义。文档间发现实质冲突须停止分派并修正，不默默挑选方便的版本。

## 替代方案与拒绝原因

| 方案 | 拒绝原因 |
|---|---|
| 只实现 Tso RPC，保留旧读/写语义 | 稀疏 revision、水位与 FutureRevision 无法闭合 |
| 把 H 当作运行中的 peek 当前值 | 持久化预留无故扩大所有读目标 |
| 无变化 Txn 保持 F 不变 | 无法统一表达有效命令已封闭其 revision 的事实 |
| 新读复用已发出的 peek | 可漏掉读开始前已完成的写 |
| 超时后一律换号重提 | 无法区分废号与业务写结果未知，可能重复执行 |
| 普通耗尽错误或负数回绕 | 与用户明确的计算时 fail-fast 裁定冲突 |
| 保留旧 Txn 本地自增重放分支 | fresh-start 不需要兼容，双来源增加正确性分支 |

## 后果与验收

号码将因取消、响应丢失、比较失败、空删除、窗口重开而稀疏。线性读依赖新鲜 Scheduler peek；Scheduler 不可用时不能靠缓存继续提供该语义。全局 C 超前于本 Region F 时，读需要 Advance；F 已满足则不写新日志。

文档阶段尚未实现代码，不能据此宣称吞吐、延迟、崩溃恢复或故障容错已验证。阶段验收与命令由[Spec](../../spec/tso-integration.md)组织，架构安全论证与完整行为定义见自包含设计。
