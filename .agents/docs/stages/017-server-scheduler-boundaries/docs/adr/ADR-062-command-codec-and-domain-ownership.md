# ADR-062：统一命令表达与协议转换归属

## 状态

已接受（2026-10-22，用户授权采用设计；新的 StageDesignGateReview 对 R1 明确 AGREE，实施前）。

## 日期

2026-10-22

## 输入版本

本文修订号 R1。用户已要求采用本设计并建立新阶段文档；方案依据为[已一致的问题报告](../../../../design/server-scheduler-boundary-review-plan.md)。本轮正式语义以本文与 [Spec](../../spec/server-scheduler-boundaries.md) 为准，报告保留调查依据。

## 上下文

service 定义请求转换、错误信封和结果编码；scheduler 定义控制面 DTO 与 codec；Server 把 Peer 心跳再转换成第二套 DTO。按调用位置放转换，使类型和语义归属分裂。直接搬函数则会产生 command→peer/context/scheduler→command 环。

从第一性原理看，事实由状态拥有者采集，表达由合同拥有者转换，发送由通信拥有者执行。TinyKV 的 task channel 是结构参考，课程代码并未集中全部转换，不能将其当成该决定的授权来源。外部证据见 [TinyKV 记录](../../../../domain/tinykv-control-plane.md)。

## 决定

### D1：command 是领域类型与纯协议转换的唯一 owner

command 的纯领域类型不带 proto/tonic 字段；其 codec 实现允许依赖 kubemeta-proto，禁止依赖 service、context、node、peer、raft、scheduler。统一 Range/CAS、结果/错误、身份信封、控制面请求/响应、心跳和 TSO 的纯转换与表示性校验。

PeerError 和 OutcomeUnknownCause 的中立定义实际迁入 command，使用 ExecutionError 与 OutcomeUnknownCause；不留旧 alias/re-export。RaftStopError、NodeStartError、NodeStopError、BindError、RunError 等生命周期错误留原模块。command 的 codec 错误由 Client 包装，不能返回 scheduler::Error。

service 每次从真实 StoreMeta 取 cluster/store/region/range 值，再调用 command；command 不持整个 StoreMeta，不另造 Context。Peer 直接生产 command 的心跳模型，Node 汇集，Server 不再逐字段转换。

### D2：转换不替代执行安全门禁

保留 header/CID→context/epoch→wire 解码→Router Region/ready/epoch→Peer 范围→admission 的原顺序。可信客户端拥有业务形状矩阵；不新增服务端重复矩阵校验。OpenRaft 到中立执行错误的归约留 Peer；Raft wire、日志与快照的机械字节编码留 raft。

CAS 四结果分支、可选 KV、Range count/more、真实范围诊断、同源 revision/raft_term、失败响应无 execution/result、业务失败 gRPC OK 均保持。OutcomeUnknown 不授权重放，RevisionReject 仍是内部确定无效果回执。

### D3：恢复类型化 UnrepresentableRange

遵循系统不变量而非当前 InvalidRequest 压平实现。在 native Error.kind 使用新编号 16：`UnrepresentableRange unrepresentable_range = 16`，定义空消息 `UnrepresentableRange {}`；不复用编号 2～15。Go compat 对读归 EffectReadOnly + RetryNone，对写收到此不相容类别保守 EffectUnknown + RetryNone；MapError 使用 gRPC InvalidArgument 并保留诊断，不新增 etcd sentinel。结构错误仍为 InvalidRequest。生成物只经现有生成器更新。

### D4：兼容性与既有决定关系

本轮 beta 干净切换，无旧类型别名、适配 shim 或双 codec。ADR-061 的单 Context、唯一 Router、stage/register、Peer 自持 RaftGroup 和 TaskSet 合同保留；其心跳/TSO 具体归属由 ADR-063 取代。旧 command 禁 proto 的模块归属在本轮 TASK-001 明确修订；TSO、MVCC、Raft 正确性不变量不变。

## 替代方案

- 只搬 service/kv/convert.rs：结果/错误和控制面转换仍分散，拒绝。
- command 引用 PeerError/StoreMeta：产生反向依赖，拒绝。
- 全部下层直接用 native 类型：网络合同污染执行层，拒绝。
- 把 Raft/快照字节序列化搬入 command：带入 OpenRaft/存储责任，拒绝。

## 后果

转换变更只在 command 穷尽维护，service 和 Client 更窄；代价是需要原子迁移错误定义、所有消费者和测试。Spec S1/I1～I3 固定出口；具体执行权限后续投影到 TASK-002～004 Contract，不由执行者重新决定。
