# Stage 016：Raft 节点生命周期与单注册表

**类型**：refactor  
**日期**：2026-10-21 — 2026-10-22  
**状态**：done  
**决策者**：项目用户

## MISSION（本轮目标）

- 目标：把节点生命周期收拢为 ADR-061 与 Spec 定义的目标合同，派生并执行 TASK-001～TASK-006，经统一 reviewer 审查修复至 AGREE。
- 用户：后续实施者、reviewer、维护节点启动/停止与 Router 注册语义的工程师。
- 成功标准：ADR-061/Spec 与六份 Contract 完成并验收；生产代码、测试与五份活文档同步；V01～V05 与统一 reviewer 最终 AGREE；用户确认后 Stage 封版为 done。
- 约束：设计先于实施；代码实施由 task sub agent 承担、文档与验收由主模型承担；不新增依赖、兼容 shim、生产测试钩子或注释；不做故障注入、mock、模拟集群或冒烟测试。
- 不做：节点重入/滚动升级、在线扩缩容、协议/持久化格式变更、未经用户确认的 Stage 封版。

## 应然文档（我们计划怎么做）

| 文档 | 来源技能 | 说明 |
|---|---|---|
| [ADR-061](./docs/adr/ADR-061-node-storage-lifecycle-router-and-context.md) | documentation-and-adrs | NodeContext、Router 单表、对象生命周期与既有 ADR 关系 |
| [Spec](./spec/raft-node-lifecycle-and-registry.md) | spec-driven-development | 目标行为、AC01–AC10、范围与任务边界 |
| [Plan](./tasks/plan.md) | planning-and-task-breakdown | 设计审查、六份契约、两批契约审查、顺序实施与统一验收顺序 |
| [Todo](./tasks/todo.md) | planning-and-task-breakdown | TASK-001～TASK-006 及稳定 AC 引用 |

## ADR（实现前决策，必填）

| ADR | 状态 | 决策内容 | 适用任务／修订 |
|---|---|---|---|
| [ADR-061](./docs/adr/ADR-061-node-storage-lifecycle-router-and-context.md) | 已接受（2026-10-21，实施前；含 D7–D9 复审） | 保留单 Arc NodeContext；Router 单表 stage/register；Server/NodeStorage/Peer 各自拥有构造与 start/stop；PeerStartMode 仅调用参数；bootstrap 只构造资源与计划；新增节点级 TaskSet 与 RaftGroup 窄接口 | TASK-001～TASK-006 |

## 实现计划

| 文档 | 来源技能 | 说明 |
|---|---|---|
| [Plan](./tasks/plan.md) | planning-and-task-breakdown | 设计审查、六份契约、两批契约审查、顺序实施与统一验收顺序 |
| [Task](./tasks/todo.md) | planning-and-task-breakdown | TASK-001～TASK-006 全部完成；AC 证据见各 Contract 与最终验收记录 |

## Task Contracts（委派执行边界）
| Task | Contract | 状态 | Deviation / Evidence |
|---|---|---|---|
| [TASK-001](./task-contract/TASK-001.md) | [TASK-001](./task-contract/TASK-001.md) | COMPLETED | 2026-10-21：context/DTO 迁移完成；`cargo test --locked -p server` 179 passed、clippy 0 warnings、server nightly fmt 通过；2 项已批准偏差见 Contract |
| [TASK-002](./task-contract/TASK-002.md) | [TASK-002](./task-contract/TASK-002.md) | COMPLETED | 2026-10-21：TaskSet 与四类任务纳管完成；`cargo test --locked -p server` 189 passed、clippy 0 warnings、server nightly fmt 通过；偏差与线性化修复见 Contract |
| [TASK-003](./task-contract/TASK-003.md) | [TASK-003](./task-contract/TASK-003.md) | COMPLETED | 2026-10-21：region_has_state 与 RaftGroup 窄能力完成；`cargo test --locked -p server` 191 passed、clippy 0 warnings、server nightly fmt 通过；临时 expect 见 Contract |
| [TASK-004](./task-contract/TASK-004.md) | [TASK-004](./task-contract/TASK-004.md) | COMPLETED | 2026-10-21：Router 单表与 Node/Peer 生命周期完成；`cargo test --locked -p server` 197 passed、clippy 0 warnings、server nightly fmt 通过；偏差见 Contract |
| [TASK-005](./task-contract/TASK-005.md) | [TASK-005](./task-contract/TASK-005.md) | COMPLETED | 2026-10-21：bind/run 唯一生命周期与六符号出口完成；`cargo test --locked -p server` 198 passed、clippy 0 warnings、server nightly fmt 通过；偏差见 Contract |
| [TASK-006](./task-contract/TASK-006.md) | [TASK-006](./task-contract/TASK-006.md) | COMPLETED | 2026-10-22：测试系统性迁移、scheduler fmt、anyhow 依赖清理、五活文档与统一补救完成；最终 server 204 passed、workspace 375 passed、fmt/clippy 通过；统一 reviewer AGREE（0.97） |

## 实然文档（我们实际做成了什么样）

| 文档 | 来源技能 | 说明 |
|---|---|---|
| [ADR/SPEC 审查记录](./verify/review-adr-spec.md) | reviewer | 设计审查两轮闭环；修订版 AGREE（0.96） |
| [Contract 批次 A 审查记录](./verify/review-task-contract-batch-a.md) | reviewer | TASK-001～003 审查闭环；AGREE（0.98） |
| [Contract 批次 B 审查记录](./verify/review-task-contract-batch-b.md) | reviewer | TASK-004～006 审查闭环；AGREE（0.97） |
| [统一实现审查记录](./verify/review-unified-implementation.md) | reviewer | 初审 REQUEST_CHANGES → 两轮修复 → 最终 AGREE（0.97） |
| [最终验收记录](./verify/final-acceptance.md) | 主模型 | V01～V05、AC01～AC10 与最终工作区门禁证据 |

## 应然 vs 实然差异

| 差异类型 | 原始基线 | 实际结果 | 原因 | 批准依据／当前有效来源 | 后续事项 |
|---|---|---|---|---|---|
| 规范变更 | 首轮 ADR/Spec 未覆盖 TaskSet、`region_has_state` 与 raw Raft 能力收口的实现接口 | ADR-061 新增 D7～D9，Spec R3/R5/R7～R9 与相关 AC 扩展 | 代码映射发现这些是必要上游决策，不能由 Contract 发明 | reviewer 缺口补充复审 AGREE（0.96）；当前 ADR-061 与 Spec | 无 |
| 计划偏离 | Spec 初版计划单一 TASK-001 原子 Contract | 拆为 TASK-001～TASK-006 顺序 Contract，并按两批交独立 reviewer | 用户要求全部 Contract 完成后分批聚合审查 | 用户指令；当前 Spec §5、Plan v2、Todo v2 | 按顺序实施并逐份完成 Contract |
| Contract 补充 | TASK-001 C3 未枚举 `server/src/service/kv.rs` | 实施发现该文件消费 `crate::node::StoreMeta`，已完成仅导入路径迁移并补入 Contract C3/I3 | 删除 node re-export 后的必然调用方，非行为扩展 | 主模型验收决策；当前 TASK-001 Contract | 无 |
| 验证基线偏离 | TASK-001 原验证要求全仓 nightly fmt 通过 | 变更前基线即存在 scheduler 格式差异；本任务仅同步 server 包格式并通过 `cargo +nightly fmt -p server -- --check`，server 两个 snapshot 文件格式-only 变更 | 不越权修改 scheduler；完整 AC10 门禁保留 | 主模型验收决策；TASK-001 Contract V5/Required Evidence | TASK-006 统一处理全仓 fmt 基线并执行 AC10 |
| 实现修正 | TASK-002 首版父子登记检查在 TaskSet 锁外读取父存活标志，存在父终结/子登记竞态 | `ParentLifetime::drop` 与 `TaskSet::spawn` 的父存活检查改在同一 `TaskSetState` 锁内线性化；迟于父终结的子登记稳定 fail-fast | 主模型验收发现并发边界缺口，未放行首版 | 主模型验收决策；TASK-002 Contract Required Evidence | 无 |
| 临时实现偏差 | TASK-004/005 接线前 `next_completed`/`wait`/`close_external_producers` 无生产调用方 | 临时 `expect(dead_code)` 通过 clippy，后继接线时必须摘除 | 顺序拆分产生的中间编译状态 | TASK-002 Contract Required Evidence | TASK-004/005 摘除 |
| API 事实修正 | Contract 伪码默认可使用 `JoinError::into_inner` | 稳定 tokio 仅提供 `into_panic()`；Panicked 分支改用等价 `into_panic()` 恢复 unwind | tokio_unstable 能力不引入 | TASK-002 Contract Required Evidence | 无 |
| 临时实现偏差 | TASK-004/005 接线前 `RaftGroup::{shutdown, core_stop_reason}`、`region_has_state` 与 `RaftStateError` re-export 无生产调用方 | 临时 `expect(dead_code/unused_imports)` 通过 clippy，后继接线时必须摘除 | 顺序拆分产生的中间编译状态 | TASK-003 Contract Required Evidence | TASK-004/005 摘除 |
| Contract 修正 | TASK-004 原文要求重复 stop 返回“首次结论” | 重复 stop 不重复执行并返回 Ok；首次错误由唯一 run 收尾消费。`NodeStopError` source 冻结为非 Clone，无法向任意重复调用者重建首次错误 | 保持错误类型与 source 保真，不引入克隆包装层 | 主模型验收决策；当前 TASK-004 Contract C2 | TASK-005 保持 run 唯一 stop 消费 |
| 临时实现偏差 | TASK-005 接线前 `NodeStorage::{check_raft_groups, tasks}` 无生产调用方 | 临时 `expect(dead_code)` 通过 clippy，后继接线时必须摘除 | 顺序拆分产生的中间编译状态 | TASK-004 Contract Required Evidence | TASK-005 摘除 |
| 验证覆盖偏离 | TASK-004 V3 原计划真实构造 close 后 RevisionReject 重入 | 该分支以源码审查验证；诚实 TSO 下生产写提案 revision 永远高于已发布水位，真实触发需注入/mock，属本 Stage 禁止项 | 不为覆盖率引入禁止测试 | TASK-004 Contract Required Evidence | 统一 reviewer 复核门禁线性化 |
| 硬规则修正 | TASK-004 实现首版为新增 `Router::register` 添加两行文档注释 | 主模型验收发现后删除新增注释并复跑 router 测试与 fmt | 仓库禁止新增注释 | 主模型验收决策；TASK-004 Contract Required Evidence | 无 |
| Contract 补充 | TASK-005 C6 未枚举 `tests/unit/{context,node,server/raft}.rs` | 三个文件因公共出口/生命周期切换成为编译必需调用方，已最小迁移并补入 Contract C6 | 删除旧出口后的必然调用方，非行为扩展 | 主模型验收决策；当前 TASK-005 Contract C6 | TASK-006 最终整理测试形态 |
| 测试形态偏离 | 旧用例依赖外部预杀 PeerServer 后交给 Server 的注入点 | run 内部拥有 PeerServer 后改为真实退出 + `peer_exit` 映射与真实任务取消映射；transport 分支源码审阅 | 禁止新增生产测试钩子/注入 | TASK-005 Contract Required Evidence | 统一 reviewer 复核 |
| 实现修正 | TASK-005 首版运行期 PeerServer transport/cancel 退出仍 panic | 修正为 `RunError::{PeerTransport,PeerCancelled}` 来源链，统一收尾后返回；新增真实取消映射测试 | 主模型验收发现错误边界偏差，未放行首版 | 主模型验收决策；TASK-005 Contract Required Evidence | 无 |
| 范围扩展 | Stage 初版目标止于设计与 READY Contract | 用户随后授权实施：代码交 task sub agent、文档/验收由主模型承担，六份 Contract 全部执行并统一 review | 用户明确改变执行阶段 | 用户指令；当前 Stage MISSION/Plan/Todo | 无 |
| 统一审查修正 | TASK-004/005 首版存在 close 接纳竞态、PeerServer handle 二次 await、首要/收尾错误来源不完整、持久重启水位断言缺口 | C8 修复为同步接纳门禁、已消费 handle 不再等待、RunError 同报 primary/cleanup 来源链、重启首次读前断言 watermark | 统一 reviewer 初审/复审发现 correctness 缺口 | TASK-006 Contract C8/Required Evidence；最终 AGREE（0.97） | 无 |
| 依赖清理 | server 代码已无 anyhow，但 Cargo.toml 仍保留直接依赖 | C7 删除 server 直接 anyhow 与 lock 边；第三方 proto/prost 构建传递边保留 | 公共出口与库内错误边界已切换 | TASK-006 Contract C7/Required Evidence | 无 |
| 格式基线收口 | scheduler 10 个文件在 Stage 前即不满足 nightly fmt | C6 仅做 rustfmt 差异；格式化前后非空白 token 多重集一致 | AC10 要求全仓 fmt 通过，不做语义改动 | TASK-006 Contract C6/Required Evidence | 无 |
| 测试稳定性修正 | 角色 guard 测试在满载并发下受真实选举抖动影响 | 显式等待 peer 2 成为 leader，并在 30 秒预算内重试真实选举至 guard 释放；断言不变 | `!=旧 leader` 会捕获 None 过渡，旧 leader 可重新掌权 | TASK-006 Contract Required Evidence | 无 |
| 测试时序适配 | bootstrap retry/identity 与慢响应用例依赖旧 serve/私有字段节奏 | 改为真实 proxy 心跳/前缀/本地 leader 语义断言；慢响应等待预算 5s→30s，生产常数不变 | run 接管心跳后外部观察时序变化 | TASK-005 Contract Required Evidence | TASK-006 全量回归复核 |

## 验证结果

| 检查项 | 状态 | 证据 |
|---|---|---|
| ADR+SPEC reviewer 一致 | 通过 | [ADR/SPEC 审查记录](./verify/review-adr-spec.md)：修订版最终 AGREE，confidence 0.96；ADR-061 已接受，Spec 已批准 |
| 批次 A Contracts READY | 通过 | [批次 A 审查记录](./verify/review-task-contract-batch-a.md)：TASK-001～003 最终 AGREE，confidence 0.98 |
| 批次 B Contracts READY | 通过 | [批次 B 审查记录](./verify/review-task-contract-batch-b.md)：TASK-004～006 最终 AGREE，confidence 0.97 |
| 文档链接、索引与状态检查 | 通过 | 2026-10-21 机械检查：14 个 Markdown 文件链接/代码块、六份 READY 镜像、两批审查证据、INDEX 与批准状态一致 |
| TASK-001 实现验证 | 通过（含记录偏差） | `cargo test --locked -p server`：179 passed/0 failed；workspace clippy `-D warnings` 通过；server nightly fmt 通过；架构检索无 peer→node、旧 context 路径或生产 `raft::PeerNode` 残留 |
| TASK-002 实现验证 | 通过（含记录偏差） | `cargo test --locked -p server`：189 passed/0 failed；workspace clippy `-D warnings` 通过；server nightly fmt 通过；`peer/execution.rs` 无裸 `tokio::spawn`，TaskSet 锁序为链尾 |
| TASK-003 实现验证 | 通过（含记录偏差） | `cargo test --locked -p server`：191 passed/0 failed；workspace clippy `-D warnings` 通过；server nightly fmt 通过；生产 `.raft()`/`fn raft(` 清零，raw 能力仅 `cfg(test)` 的 `raft_for_test()` |
| TASK-004 实现验证 | 通过（含记录偏差） | `cargo test --locked -p server`：197 passed/0 failed；workspace clippy `-D warnings` 通过；server nightly fmt 通过；生产无 create_peer/add_peer/raft_groups，server::raft 不取得 RaftGroup，start 先全部 stage 后逐组 start/register |
| TASK-005 实现验证 | 通过（含记录偏差） | `cargo test --locked -p server`：198 passed/0 failed；workspace clippy `-D warnings` 通过；server nightly fmt 通过；crate 根恰六符号，库内无 anyhow/旧公共入口/临时 expect |
| TASK-006 实现验证 | 通过（含记录偏差） | 最终 `cargo test --locked -p server`：204 passed/0 failed；`cargo test --locked --workspace`：375 passed/0 failed；全仓 nightly fmt 与 workspace clippy `-D warnings` 通过；旧入口/raw/anyhow 直接依赖残留清零 |
| 统一实现 review | 通过 | [统一实现审查记录](./verify/review-unified-implementation.md)：初审 REQUEST_CHANGES → 修复 blocker/required → 最终 AGREE，confidence 0.97 |
| Stage 16 最终验收 | 通过 | [最终验收记录](./verify/final-acceptance.md)：V01～V05 与 AC01～AC10 证据齐备 |

## 学习摘要

- 下次这样做：涉及关闭/接纳线性化时直接设计单一同步门禁并让测试观察状态转换；监督任务句柄一旦被 select 消费就显式置为已消费；持久恢复测试在首次业务读前断言恢复水位；满载时序测试等待显式新状态并在预算内重试真实过渡。
- 下次别这样做：不要用先检查 AtomicBool 再改状态的两次操作冒充线性化；不要把“不等于旧值”当作稳定新状态；不要丢弃统一收尾错误；不要把 Contract READY 当作实现完成或以历史通过记录替代当次链接/索引检查。

## 关联

- 上一轮 Stage：[015-manual-repo-cleanup](../015-manual-repo-cleanup/STAGE.md)
- 下一轮计划：无（本轮已封版；后续工作另建 Stage）。
