# TSO 实施任务

**版本**：修订 1
**状态**：任务定义待批准，全部未执行。

阶段 AC01～AC15 的完整定义保留在[自包含设计](../../../design/tso-scheduler-server-implementation.md)；以下 AC-01 等为任务内稳定编号，跨文档使用 TASK-NNN/AC-NN。Task 目标与验收在此维护，精确变更对象、签名和写权限只在 Contract 维护。验证命令由集成负责人按 [Plan](./plan.md) 统一执行，不在子任务中途运行。

## TASK-001

**目标**：迁移已批准的不变量、模块依赖与错误模式正本，使后续代码任务有一致的规范依据。

**验收条件**：
- [ ] AC-01：revision/F、有效空操作、Advance、读屏障和溢出边界写入不变量，未涉及的身份与 fresh-start 约束保持。
- [ ] AC-02：Peer→TSO 窄句柄、node 装配、raft/mvcc 无网络依赖的白名单闭合；禁止内部模块穿透。
- [ ] AC-03：错误正本区分 TSO 失败、RevisionReject、NotAdmitted、OutcomeUnknown 与 fatal；无与新语义冲突的旧拒绝条件。

**依赖**：无；实施授权与输入批准是共同门禁。
**验证/Contract**：[TASK-001](../task-contract/TASK-001.md) 的 Acceptance Mapping、V1～V3。

## TASK-002

**目标**：实现 Scheduler 独立 TSO 上界记录与全局发号状态，保持 ID allocator 原行为。

**验收条件**：
- [ ] AC-01：真实同步落盘覆盖 C 后才发布；新建 C=1，正常重开从 H 继续，窗口内请求不逐次落 current。
- [ ] AC-02：跨调用取号/peek 原子串行化，精确处理 count 与下界，区间互不重叠，取消不回滚或重用。
- [ ] AC-03：有符号计算边界 fail-fast 早于提交/发布；MAX 上 peek 可执行；I/O 失败保持原因并进入既有 fatal 收束。

**依赖**：TASK-001。
**验证/Contract**：[TASK-002](../task-contract/TASK-002.md) 的 Acceptance Mapping、V1～V3。

## TASK-003

**目标**：将真实 TSO 状态装入 Scheduler 服务，对外提供有界双向流并监督错误生命周期。

**验收条件**：
- [ ] AC-01：逐条校验 header/cluster/mode/min_revision，同流逐请求同序响应，业务拒绝不修改状态且后续消息仍可执行。
- [ ] AC-02：输出关闭/取消不回滚发号，流与提交任务有界；panic/fatal 被进程生命周期观测，不能静默失去 handler。
- [ ] AC-03：生产 start/serve 注册真实 Tso；其他 12 个元数据 RPC、ID 分配、错误优先级和 proto 字段保持。

**依赖**：TASK-002。
**验证/Contract**：[TASK-003](../task-contract/TASK-003.md) 的 Acceptance Mapping、V1～V3。

## TASK-004

**目标**：一次切换 Raft/MVCC 的领域接口、F 状态与显式历史扫描能力。

**验收条件**：
- [ ] AC-01：Txn(r) 的有效修改、有效空操作、RevisionReject 三类结果精确，MVCC 删除本地发号且拒绝不执行 compare。
- [ ] AC-02：Advance 幂等、Blank/Membership/拒绝推进日志进度，F/MVCC/LogId/membership 在 apply 返回前完整发布。
- [ ] AC-03：显式 read_revision 可读稀疏历史，视图含后写时仍过滤到目标，删除/空结果/KV 版本正确；无 MVCC 网络或 Raft 依赖。

**依赖**：TASK-001；生产调用方由 TASK-006/007 在同一 cutover 批次迁移。
**验证/Contract**：[TASK-004](../task-contract/TASK-004.md) 的 Acceptance Mapping、V1～V3。

## TASK-005

**目标**：实现 Server 对既有 Tso wire 的窄网络句柄，不承担 Peer 业务排序与状态。

**验收条件**：
- [ ] AC-01：取号/peek 请求携带绑定 cluster 和下界；返回区间、计数及 current 经过协议校验；成功结果不得来自本地计数器。
- [ ] AC-02：同流响应关联、断流代次和取消闭合；沿用原 deadline 与有界退避，未知分配可废号重取。
- [ ] AC-03：不缓存 peek 供新读，不预取；关闭/取消释放连接，类型化远端错误不压平；不反向持有 Peer/Raft/MVCC。

**依赖**：TASK-001；真实远端验收使用 TASK-003 输出。
**验证/Contract**：[TASK-005](../task-contract/TASK-005.md) 的 Acceptance Mapping、V1～V3。

## TASK-006

**目标**：在 Peer 内落实有序写、peek 批次与 Advance 屏障，并保持真实终态资源管理。

**验收条件**：
- [ ] AC-01：只为等待写取号，按号序 admission；RevisionReject 首次外最多三次替换；已接纳结果未知不重提。
- [ ] AC-02：读批在 peek 发出前冻结；Range 以 C 判未来、以 R 扫描；空库 C>1 正确；成功屏障后的完整视图门禁正确。
- [ ] AC-03：一次逻辑请求共用原 deadline 与 permit；重提不二次申请自己持有的 permit；取消不提前释放在途容量、不串响应或无限重试。

**依赖**：TASK-004、TASK-005。
**验证/Contract**：[TASK-006](../task-contract/TASK-006.md) 的 Acceptance Mapping、V1～V3。

## TASK-007

**目标**：将新 Peer/TSO 能力接入唯一生产启动路径并迁移显式测试装配。

**验收条件**：
- [ ] AC-01：bootstrap/node 经根出口注入真实已绑定 TSO 句柄，Peer 构造与全部调用方闭合；不扩 Config 公共参数面或建立第二发现机制。
- [ ] AC-02：保持两阶段 socket、首心跳 ACK、动态身份三方检查和既有心跳语义；TSO 下界不使用日志 index。
- [ ] AC-03：测试装配使用真实 TSO 能力或直接状态机测试，不增加 fake allocator、生产 fallback 或注入钩子；生命周期没有遗留独立任务。

**依赖**：TASK-003、TASK-006。
**验证/Contract**：[TASK-007](../task-contract/TASK-007.md) 的 Acceptance Mapping、V1～V3。

## TASK-008

**目标**：核对 Go 客户端在稀疏 revision 与新头语义下的消费行为，保留协议和重试边界。

**验收条件**：
- [ ] AC-01：Range/CAS 解码保留响应 revision 与 KV 实际版本；分页由调用方固定 R，不因新头 C 漂移。
- [ ] AC-02：FutureRevision、NotAdmitted、OutcomeUnknown、cluster mismatch 的既有分类与本地参数校验职责保持；未知写不重放。
- [ ] AC-03：客户端不取号、不承担屏障、不新增自动分页锁版；现有生产代码符合时保持不改，以真实行为证据证明兼容。

**依赖**：TASK-007。
**验证/Contract**：[TASK-008](../task-contract/TASK-008.md) 的 Acceptance Mapping、V1～V3。

## TASK-009

**目标**：归集全链路验收和回归证据，按最终真实实现收口当前活文档与使用说明。

**验收条件**：
- [ ] AC-01：阶段 AC01～AC15 全部映射到本次验证证据，真实 Scheduler/Server/Client 的正常 Range/CAS/历史读路径可观察；失败项不计通过。
- [ ] AC-02：运行并记录适用 Rust/Go 检查，任务与契约证据闭合；不引入故障注入、模拟集群或 Store 恢复验收。
- [ ] AC-03：API、请求流、运行概览和使用文档反映真实能力，链接与索引检查通过；无本地发号/旧屏障/未实现 Tso 的过时运行描述。

**依赖**：TASK-002～TASK-008 的全部输出；TASK-001 的规范迁移。
**验证/Contract**：[TASK-009](../task-contract/TASK-009.md) 的 Acceptance Mapping、V1～V3。

## 阶段验收归属

| 阶段 AC | 主要责任 | 最终证据归集 |
|---|---|---|
| AC01～AC03 | TASK-002；TASK-003 证明真实 RPC | TASK-009/AC-01 |
| AC04 | TASK-003、TASK-005 | TASK-009/AC-01 |
| AC05 | TASK-002、TASK-003 | TASK-009/AC-01 |
| AC06～AC08 | TASK-004、TASK-006 | TASK-009/AC-01 |
| AC09～AC10 | TASK-004、TASK-006、TASK-008 | TASK-009/AC-01 |
| AC11 | TASK-005、TASK-006 | TASK-009/AC-01 |
| AC12 | TASK-004、TASK-006、TASK-008 | TASK-009/AC-01 |
| AC13 | TASK-002、TASK-003、TASK-005、TASK-006 | TASK-009/AC-01 |
| AC14 | TASK-003、TASK-007 | TASK-009/AC-01 |
| AC15 | TASK-006、TASK-007、TASK-008 | TASK-009/AC-01 |

当前所有复选框保持未完成。契约 DRAFT 只表示分派门禁尚未激活，不能把本文已编写当成上述任务已执行。
