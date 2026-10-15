# Task Contract：Server TSO 网络句柄

## 状态（Status）

COMPLETED

静态验收（2026-10-17）+ 统一验证回填：取消关联与原 deadline 两真实用例通过；e2e 真实取号。证据索引见 [implementation.md](../verify/implementation.md)。

## 父任务（Task）

- ID：TASK-005。
- Source：[任务列表 TASK-005](../tasks/todo.md#task-005)，修订 1。
- Result：可克隆、取消安全、无常驻 actor 的 TSO 网络句柄。

## 权威输入（Authority Sources）

阅读顺序：仓库规则 → [ADR-053](../docs/adr/ADR-053-tso-watermark-read-write.md) D06～D09 → [Spec](../spec/tso-integration.md) R02/R06/R07 → [接口输入](../spec/interfaces.md) S2 → scheduler 客户端与真实测试支持。

版本：ADR 已接受 2026-10-17；Spec 修订 4；接口修订 2；Task 修订 1；Plan 修订 2；设计摘要 `e51c6c1ad1db1f1f605aa26c0c332516bbb7e8a75a572b389b4c88053588ca1f`。生产注入调用方由 TASK-007 迁移，Peer 消费由 TASK-006 负责。

## 验收映射（Acceptance Mapping）

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-005/AC-01 | C1、C2 / P1 | V1 |
| TASK-005/AC-02 | C2 / P2 | V2 |
| TASK-005/AC-03 | C1、C2 / P3 | V3 |

## 变更对象（Change Targets）

### C1：派生出口

- File：`server/src/scheduler.rs`，新增私有子模块声明/根 re-export 与 Client::tso_client。
- 当前：Client 持有 Channel、cluster_id、启动 budget 和 policy；无 TSO 调用。
- 目标：按 S2 从已完成 get_members 的 Client 派生句柄，不增加发现；不复制启动固定 budget 作为运行期限。保留 Client 的控制面/心跳方法和 Error 分类。
- Interface：S2；消费者是 TASK-007 的 bootstrap，根导出的 TsoClient/TsoRange 仅 pub(crate)。

### C2：TSO exchange

- File：`server/src/scheduler/tso.rs`，拟新增 TsoClient/TsoRange 与 S2 方法。
- 目标：同一共享流至多一项未完成 exchange；无常驻 actor；请求使用绑定身份、合法 count 和给定下界。真实响应校验必须拒绝 first=1、count 不匹配、current 与受检区间末尾不匹配、peek 非零 first/count 等畸形成功消息，不产生默认号码。取消/中断已发 exchange 时整体废弃旧流，防止迟到响应进入下一次请求。
- 运行 deadline 由调用者传入；单次 timeout 取原 deadline 与当前单次 RPC 限额的较早值。重试使用原预算、既有 retryable 分类和有界退避，不能因派生句柄较早创建而过早失效。
- Interface：S2；不接受 Peer、Command、Raft/MVCC 类型。合批与写序列归 TASK-006。

### C3：真实客户端验证

- Files：`server/tests/unit/scheduler.rs`、`server/tests/unit/scheduler/test_support.rs`，修改受影响的真实测试 fixture 与新增边界行为。
- 当前：支持真实 SchedulerHarness；Proxy::tso 未转发。
- 目标：正常调用直接连接真实 Scheduler 测试 TSO；响应校验边界可构造消息作为真实解析函数的单元输入。禁止 fake TSO 服务、故障代理扩展和生产注入钩子；既有 Proxy 若不参与 TSO 场景可保持。验证拒绝语义和取消后的真实下一请求，不测纯转发次数。
- Interface：测试私有 helper 可内部拆分，生产 S2 不变。

## 接口（Interfaces）

以 S2 为精确目标签名；既有 Client::{connect,connect_with,get_members}、心跳方法与 Error 枚举签名保持。TsoRange 与 Scheduler crate 的 TsoAllocation 是各自模块 DTO，不跨 crate 依赖业务实现。无新的 crate root export。

## 前置与后置（Preconditions / Postconditions）

- 前置：Client 已绑定非零 cluster；S2 调用方持有原绝对 deadline、min_revision≥0。
- P1：返回的区间/peek 来自真实远端并满足 S2 协议检查，错误保留类别与来源。
- P2：取消和重连均不会错配响应；已分配未知号作废，旧流不能跨代复用。
- P3：不缓存旧 peek 给新读、不预取、不持有节点业务状态，不增加需要 Server 新监督接口的后台 actor。

## 职责（Owns / Does Not Own）

Owns：C1～C3 四文件，其中 tso.rs 拟新增。
Does Not Own：Peer、node、bootstrap、Server::serve、GlobalCtx、Config、proto、Go；不改 Scheduler 服务实现。

## 不变量（Invariants）

运行预算不是 Client 的启动 budget。Business/Protocol 拒绝不得无限重试；header 身份错配不能被吞掉后切集群。服务端给出的持久化上界 H 不在 wire 中，不能从 current_revision 猜测 H 或擅自预分配。

## 权限（Allowed / Ask First / Forbidden）

- Allowed：上述写集与私有连接状态；源码引用查找可跨读取 Server，但不改变其他模块。
- Ask First：需要公共 close/supervisor、改变 S2 错误类型或引入新依赖。
- Forbidden：actor 框架、第二套发现、启动 budget 限制运行期、缓存 peek、fake allocator、修改 Proto 或生产注释/注入路径。

## 验证（Verification）

集成后统一运行 `cargo test -p server --lib` 与真实对端场景：

- V1：正常 alloc/peek/下界抬升使用真实 Scheduler，精确断言 first/count/current 与身份；另直接调用真实响应校验函数，至少覆盖 first=1、count 不匹配、current 不匹配、peek 非零 first/count 的拒绝，断言返回 Protocol 而非默认号。该单元输入不是模拟服务，不需要故障代理或生产注入；常量区间计算不要求生成号码数组。
- V2：取消/关闭后下个真实请求的响应仍匹配，原 deadline 不刷新；测试不添加故障注入服务或模拟时钟。
- V3：检查不依赖启动 budget、无后台 actor/Peer 反向依赖、无缓存 peek；既有控制面/心跳客户端测试回归。

## 必交证据（Required Evidence）

S2 签名、私有连接/取消所有权说明、真实测试位置和最终命令输出、未修改公开接口的检查；deviation/输入冲突或 none。不在子任务中途运行构建/测试/格式化。

### Required Evidence 回填（2026-10-17）

- 修改符号：TsoClient/TsoRange/TsoShared/TsoStream/StreamExchange 与 exchange_once/open_stream/validate_*（scheduler/tso.rs 新增 + 模块根 re-export + Client::tso_client）。测试：分配区间、first=1、count/current 不匹配、溢出、peek 形状、下界、取消废弃流后下一请求关联、网络重试原 deadline（真实 SchedulerHarness，无 fake）。
- V1～V3：`cargo test -p server` 通过；e2e 真实取号序列正确。clippy 修复：Copy 传值、Waker::noop()。
- Contract deviation：none。上游冲突：none。

## 停止条件（Stop Conditions）

现有 Error/Channel 模式无法在 S2 内闭合，或需要改变身份/重试语义时停止；不能通过每次返回固定值或绕开 TSO 来缩减范围。
