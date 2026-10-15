# Task Contract：Peer 有序写与水位读

## 状态（Status）

COMPLETED

静态验收（2026-10-17，含注释违规返工与编译/挂起修复）+ 统一验证回填：`cargo test -p server --lib` 全绿；审查点①阻断 2/3 修复复验。证据索引见 [implementation.md](../verify/implementation.md)。

## 父任务（Task）

- ID：TASK-006。
- Source：[任务列表 TASK-006](../tasks/todo.md#task-006)，修订 1。
- Result：Peer 真实使用 TSO、F/Advance，保持请求与回执资源生命周期。

## 权威输入（Authority Sources）

阅读顺序：仓库规则 → [ADR-053](../docs/adr/ADR-053-tso-watermark-read-write.md) D04～D09 → [Spec](../spec/tso-integration.md) R03～R07/R09 → [接口输入](../spec/interfaces.md) S2/S3/S4 → peer.rs、Router/service 的只读错误映射和现有测试。

版本：ADR 已接受 2026-10-17；Spec 修订 4；接口修订 2；Task 修订 1；Plan 修订 2；设计摘要 `e51c6c1ad1db1f1f605aa26c0c332516bbb7e8a75a572b389b4c88053588ca1f`。先消费 TASK-004/005 的真实出口。

## 验收映射（Acceptance Mapping）

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-006/AC-01 | C1、C2 / P1 | V1 |
| TASK-006/AC-02 | C1、C3 / P2 | V2 |
| TASK-006/AC-03 | C2、C3 / P3 | V3 |

## 变更对象（Change Targets）

### C1：Peer 构造与内部调度状态

- File：`server/src/peer.rs`，修改 Peer 字段和 Peer::new；可将私有执行结构拆到拟新增 `server/src/peer/execution.rs`，其模块声明也由本任务负责。
- 当前：可克隆句柄只共享 Raft/GlobalCtx/permit，无 TSO。
- 目标：按 S4 增加 TsoClient；同一 Region clone 共享写排序、读合批与 permit 状态，不使用全节点大锁串行化所有 Region。保留身份三方检查和 Peer::start 的 Raft 就绪流程。
- Interface：S4 构造签名；txn/range/start/heartbeat_snapshot 的既有签名保持。

### C2：写、完成任务与有限重提

- File：`server/src/peer.rs::Peer::txn` 及私有完成逻辑，内部可拆至 C1 指定 execution.rs。
- 当前：获得 permit 后直接提交旧 Txn，完成任务持 permit 等回执。
- 目标：取得 permit 后只为已等待写取号，取号下界从真实 F 读取；固定批次槽位并按取号次序 admission。使用 S3 Txn，接到正常 Txn 结果结束；仅 RevisionReject 允许换号重新排队，首次外至多 3 次。
- 每个逻辑请求持原 permit 跨替换尝试，不重新申请自己持有的 permit；原 deadline 与调用方存活约束下一次替换。只有当前尝试已 admission 且终态未知才是 OutcomeUnknown；前次已明确拒绝、正在下一轮 TSO 等待时仍是确定无效果，不能因“曾 admission”一律误报未知。
- admission 成功到转交完成任务之间无 await。结果已就绪时保持既有结果优先于定时器的处理原则；调用者超时不提前释放仍在途容量。
- Interface：S2/S3 与既有 PeerError；service 按路径将 Unavailable 编码 NotAdmitted，不新增客户端可见 RevisionReject。

### C3：读合批与 Range

- File：`server/src/peer.rs::Peer::range` 及内部读合批逻辑。
- 当前：ensure_linearizable、LogId 屏障后相对 view.revision 判断未来并扫描。
- 目标：peek 发出前冻结批次，下界取批内已观察 F 最大值。每位成员保持自己的原 deadline/取消状态，一人终止不能错误取消仍有效成员或转赠写号码；必要时在剩余预算重组批次。
- 以 peek C 判断未来；latest 固定目标 C、历史正数目标 R、原生负数保持成功空读。F 不足时共享覆盖目标的 Advance，成功后核验同一完整视图及原生完整 LogId；实际扫描只用该视图、显式目标和响应 C。
- 不复用已发出 peek 给后到读；不能把分配响应冒充新读 peek。读 permit 持到真实屏障终结并覆盖扫描，取消不回滚 Advance。
- Interface：S2/S3；PeerError::FutureRevision 字段保持，current_revision 改为 C。

## 接口（Interfaces）

已有 `txn(&self, route: CommandMeta, deadline: Instant, command: TxnCommand) -> Result<TxnOutcome, PeerError>` 与对应 range 签名不变。PeerError 类型不增加 TSO wire 依赖；把真实 TSO 错误诊断保留到现有 Unavailable 诊断出口，分类通过请求阶段而非错误字符串推导。

Peer::new 的调用方迁移归 TASK-007；本任务独占 `server/tests/unit/peer.rs` 的直接构造和 Peer 字面量迁移，消费 S4 中 TASK-007 定义的真实 fixture。构造缺口作为同批集成依赖，不增临时 stub。

## 前置与后置（Preconditions / Postconditions）

- 前置：Router 已提供原 deadline、Region 路由；S2 绑定真实身份；S3 已提供 F 与显式扫描。
- P1：写严格有序、无预取、重试有界，未知业务结果不重放。
- P2：本次读目标、响应当前值、数据版本三者不混用；空库 C>1、稀疏历史及视图包含后写均正确。
- P3：permit/取消/回执形成闭合生命周期；批次不得绕过 admission 容量、重提不得自锁。

## 职责（Owns / Does Not Own）

Owns：peer.rs、可选拟新增 peer/execution.rs、`server/tests/unit/peer.rs`。
Does Not Own：NodeStorage/GlobalCtx/Router、bootstrap、server.rs、scheduler 客户端、Raft/MVCC 类型、service 与 proto。心跳 watermark 和 leader_last_log_index 的实现语义不变。

## 不变量（Invariants）

先路由/范围、再 admission。F 仅由日志推进，Peer 不在本地取号或改水位；不能把 API 的读不可用与一致性缺陷混淆。先检查 F 不足是正常分支，成功屏障后承诺缺失才 fail-fast。

## 权限（Allowed / Ask First / Forbidden）

- Allowed：仅写集；读取 node/router、service、raft 根及 ViewReader 返回出口，必要内部只读核验不等于可穿透依赖。
- Ask First：需要改变 PeerError/S2/S3/S4、扩 Server 生命周期或引入公共 actor API。
- Forbidden：本地 revision、缓存 peek、无限重试、未知写重放、跳过permit、修改心跳含义、生产注释/注入钩子。

## 验证（Verification）

TASK-007 fixture 接通后，由负责人统一执行 `cargo test -p server --lib`、真实正常路径场景：

- V1：并发有效写/空操作的精确版本、旧号拒绝换号上限与错误分类，验证同 Region 提案顺序；RevisionReject 状态转移由 TASK-004 直接日志测试补证。
- V2：peek 边界、空库 C>1、FutureRevision、历史与最新读分离；同视图含较新版本时结果不越过目标。
- V3：同请求跨替换只有一个 permit、deadline 不刷新、取消后真实回执终态才回收；不以睡眠概率或 mock 回声冒充交错覆盖，不能添加生产注入代码。

## 必交证据（Required Evidence）

改动符号与私有调度结构、结果阶段分类、原 deadline/permit 所有权说明、V1～V3 测试/场景与最终输出；deviation/无法证明的边界或 none。中途不跑构建/测试/格式化。

### Required Evidence 回填（2026-10-17）

- 修改符号：Peer::new 五参（peer.rs）、PeerExecution/WriteCoordinator/ReadCoordinator/WriteStage/MAX_REVISION_REPLACEMENTS=3（peer/execution.rs 新增）。测试：并发写有序 revision、空库 C>1、稀疏历史固定目标过滤、FutureRevision、取消隔离成员、expired 写不耗号。
- 交错边界（如实登记）：RevisionReject 连续重提上限/跨替换 permit 终态/admission 后取消在无注入钩子前提下不可确定性构造，由日志级测试+实现常量+审查复核承载（见 implementation.md 测试边界节）。
- Contract deviation：none（注释违规一次，已返工清零）。上游冲突：none。

## 停止条件（Stop Conditions）

现有 OpenRaft 回执不足以证明确定无效果，或必须扩大多节点/恢复语义才能实现时报告；不得以猜测的回执分类自动重放。
