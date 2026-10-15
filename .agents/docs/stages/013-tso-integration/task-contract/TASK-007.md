# Task Contract：生产与测试装配注入

## 状态（Status）

COMPLETED

静态验收（2026-10-17，含测试注释返工与两处测试修复）+ 统一验证回填：`cargo test --workspace` 278 过；审查点②阻断修复复验。证据索引见 [implementation.md](../verify/implementation.md)。

## 父任务（Task）

- ID：TASK-007。
- Source：[任务列表 TASK-007](../tasks/todo.md#task-007)，修订 1。
- Result：唯一生产路径注入真实 TSO，所有直接构造调用方完成迁移。

## 权威输入（Authority Sources）

阅读顺序：仓库规则 → [ADR-053](../docs/adr/ADR-053-tso-watermark-read-write.md) D01/D09 → [Spec](../spec/tso-integration.md) R08/R09 → [接口输入](../spec/interfaces.md) S2/S4 → node/bootstrap 与列出的构造调用方。

版本：ADR 已接受 2026-10-17；Spec 修订 4；接口修订 2；Task 修订 1；Plan 修订 2；设计摘要 `e51c6c1ad1db1f1f605aa26c0c332516bbb7e8a75a572b389b4c88053588ca1f`。必须消费真实 TsoClient 与 Peer 新构造，不制造替身。

## 验收映射（Acceptance Mapping）

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-007/AC-01 | C1、C2 / P1 | V1 |
| TASK-007/AC-02 | C1、C2 / P2 | V2 |
| TASK-007/AC-03 | C3 / P3 | V3 |

## 变更对象（Change Targets）

### C1：NodeStorage

- File：`server/src/node.rs`，修改 NodeStorage 字段/new/create_peer。
- 当前：new 只接受 GlobalCtx 与 SharedStorage；create_peer 调四参数 Peer::new。
- 目标：按 S4 持有 TsoClient，在 create_peer 时克隆传入新 Peer 构造。继续只 create、不隐式 start/add，保留描述存在性和身份门禁。
- Interface：S4。NodeStorage::{txn,range,add_peer,store_meta,heartbeat_snapshot} 签名和语义保持；不把网络句柄放进 GlobalCtx。

### C2：bootstrap 调用方

- Files：`server/src/bootstrap/node.rs::bootstrap_node`、`server/src/bootstrap.rs::start`。
- 当前：bootstrap_node 两参数，调用旧 NodeStorage::new。
- 目标：S4 三参数，start 在既有 Client::get_members 成功后派生 TsoClient 并传递；原 Client 仍交给 Server 心跳。保持共享配置/StoreMeta、三步 Peer 装配、bind/listen/首 ACK 顺序。
- Interface：S4。公开 start(Config)、BootstrapError、Server::new/serve 和 Config 构造不变，`bootstrap/region.rs` 无需因 TSO 句柄改变。

### C3：真实 fixture 与既有构造/行为测试迁移

- Files：`server/src/node.rs::test_support`（既有测试支持模块），以及 `server/tests/unit/node.rs`、`server/tests/unit/raft.rs`、`server/tests/unit/node/global_ctx.rs`、`server/tests/unit/node/router.rs`、`server/tests/unit/service/kv.rs`、`server/tests/server.rs`。
- 目标：实现 S4 TsoFixture，以真实 Scheduler 提供句柄并保持到测试请求结束，显式关闭并清理自己的目录。迁移所有本任务写集内 Peer/NodeStorage/bootstrap_node 调用；把本地从 1 连续递增或 compare 失败不推进头 revision 的失效行为断言替换为已批准的消费者语义。
- 保留多 Region 数据隔离，但不能继续要求各 Region 从同一全局号码开始。对心跳 watermark 的日志 index 断言保持，不能改为 F。
- Interface：S4 测试出口。`server/tests/unit/peer.rs` 由 TASK-006 迁移；共享 fixture 不得作为生产注入路径。

## 接口（Interfaces）

S4 是精确构造签名；Peer/NodeStorage 的 crate-private 变化不扩公开库接口。`GlobalCtx`、Router、Server::serve、service::peer_error、Range/CAS wire 编码保持；新 RangeOutcome/TxnOutcome 的值由既有编码路径传出。

主模型 LSP 已核对 Peer::new 与 NodeStorage::new 的生产/测试引用；bootstrap_node 的已知调用方为 bootstrap::start 和 service/kv 单测。实施前重查引用，出现新的直接调用方先登记给集成负责人；不要因为测试方便污染 GlobalCtx 或开放内部状态。

## 前置与后置（Preconditions / Postconditions）

- 前置：TASK-003 的真实服务和 TASK-006 的 Peer 构造有效，S2 派生能力已存在。
- P1：生产唯一装配从已发现身份派生 TSO，没有第二发现或本地回退。
- P2：原动态身份、心跳语义和启动顺序不变，TSO min_revision 来自 F 而不是日志 index。
- P3：所有列出的测试构造闭合，真实 fixture 生命周期有界，新增测试不依赖外部已有服务或目录。

## 职责（Owns / Does Not Own）

Owns：C1/C2 三个生产文件及 C3 列出的测试文件；源码中的既有 test_support 是测试设施，不授予生产条件分支权限。
Does Not Own：Peer、scheduler 客户端、Raft/MVCC、GlobalCtx/Router 生产结构、Server::serve、proto、Go、Config 和旧阶段。

## 不变量（Invariants）

三类 ID 不混用，Peer 构造/start/登记的三方身份门禁保留。测试只创建并清理自身资源；失败/提前退出也不得留下永久服务。无常驻 TSO actor，因此不新增网络监督公共接口。

## 权限（Allowed / Ask First / Forbidden）

- Allowed：上述写集；测试 fixture 可拥有真实服务器、shutdown/join 和临时目录，数据请求必须仍走真实代码。
- Ask First：需要改生产 service 编码、Config 或未列入的构造调用方；真实 fixture 无法在现有测试边界表达。
- Forbidden：假的计数器、全局静态测试服务器、生产 cfg(test) 行为钩子、删除用户目录、修改心跳含义、引入恢复身份或 pending/catalog。

## 验证（Verification）

与前置切换一起由集成负责人执行 `cargo test -p server` 和真实启动场景：

- V1：完整构造引用检查、生产启动真实 Range/CAS、所有直接调用方编译闭合，无旧构造 alias。
- V2：既有 peer_id/start/登记门禁、client socket/首 ACK、心跳 snapshot 测试保持预期；没有以 F 替换 log index。
- V3：列出的单测及集成测试在隔离目录运行，真实 fixture close 完成；CAS 空操作、稀疏历史和跨 Region 全局号的新断言正确。

## 必交证据（Required Evidence）

调用方迁移清单、fixture 资源生命周期、公共签名未变化的检查、V1～V3 最终输出；deviation/未分配调用方或 none。中途不运行构建/测试/格式化，不把测试脚手架当生产完成。

### Required Evidence 回填（2026-10-17）

- 修改符号：NodeStorage 三参与 create_peer 注入（node.rs）、TsoFixture/tso_fixture（node.rs::test_support）、bootstrap_node 三参与 start 派生句柄（bootstrap/node.rs、bootstrap.rs）；C3 六个测试文件迁移。写集外修复（审查点②发现 4 登记）：peer/execution.rs enqueue 同步化与 deadline 兜底、scheduler/tso.rs Copy 传值、peer.rs metrics guard 作用域、scheduler.rs 过期桩测试删除——均为行为保持修复。
- V1～V3：构造引用闭合（grep 复核）；`cargo test --workspace` 278/0；e2e 生产装配 AC14 通过；心跳 watermark 保持日志序断言（审查点②修复后）。
- Contract deviation：注释违规一次（已返工）；上游冲突：none。

## 停止条件（Stop Conditions）

必须改变当前部署形态或公共启动 API 才能接入、出现需要 fake 才能通过的测试、构造依赖缺失时，报告并停下相关修改，不能扩范围修复。
