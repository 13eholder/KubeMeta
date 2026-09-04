# Stage: 项目骨架与数据模型定义

**类型**: feat
**日期**: 2026-08-30 — 2026-09-04
**状态**: done
**决策者**: @13eholder

---

## MISSION（本轮目标）

- **目标**: 定义 server 项目骨架和内存 MVCC 数据模型，建立 Command、Service、MVCC 的模块边界，为后续接入 Raft 和实现各项 RPC 提供稳定基础
- **用户**: KubeMeta 开发者——获得职责清晰、可独立演进和验证的存储服务基础结构
- **成功标准**:
  - 建立 `command`、`service`、`mvcc` 的项目骨架，模块依赖方向和可见性符合设计文档
  - `State` 与 `KeyIndex` 隐藏在 `mvcc/` 内部，对外只暴露受约束的状态机写能力和不可变快照读能力
  - KeyIndex 的 put/lookup/tombstone 数据模型与 etcd v3.6.5 `server/storage/mvcc/key_index.go` 的目标语义对齐
  - 项目骨架可以编译，现有数据模型测试通过
  - Kubernetes v1.35.5 实际使用的 etcd API 子集均有内部 Command/Query 与受约束的 proto 转换
- **约束**:
  - 本系统唯一服务的上层应用是 Kubernetes v1.35.5，协议与行为对标 etcd v3.6.5
  - 只实现 Kubernetes v1.35.5 实际使用的 etcd API 子集
  - 每个受支持的 MVCC 写事务最多修改一个 key，内部 revision 统一使用 `i64`
  - 当前 Lease 支持限定为 LeaseGrant；LeaseGrant 不修改 MVCC keyspace，不推进 MVCC revision
  - MVCC 主体代码由决策者本人编写（古法编程）；本轮 Command 与 proto 转换按用户请求由 Agent 实现
  - Command 不依赖 proto/tonic，MVCC 不依赖 proto/tonic 或具体 Raft 实现
- **不做**:
  - KV、Lease、Watch、Maintenance Service 的完整业务实现
  - 具体 Raft handle、proposal、ReadIndex 和 apply waiter 接入
  - 持久化、Lease 到期与撤销、Watch 事件流

---

## 当前进展（2026-09-01 核实）

**已完成：**
- 已形成 ArcSwap 状态发布、RPC 分层和模块布局设计文档
- 已按目标布局拆分 `command/`、`service/` 和 `mvcc/`；`State` 与 `KeyIndex` 已迁入 `mvcc/`
- 已创建 KV、Watch、Lease、Maintenance Service trait 骨架
- 已依据 `ref.md` 和 etcd client 源码记录 Kubernetes v1.35.5 使用的 API 子集和 Command 转换约束
- 已为 KV Range/Txn/Compact、WatchCreate/Cancel/Progress、LeaseGrant 定义内部 Command 与 `TryFrom`，Maintenance Status 使用不会失败的 `From`
- `KvCommand` 已统一包含 `RangeCommand`、`TxnCommand`、`CompactCommand`；Delete 使用携带 key 的 `DeleteCommand` 并在转换边界拒绝其他参数
- 已接受 [ADR-001](./docs/adr/ADR-001-command-conversion-boundary.md)：Maintenance Status 改用 `From`，proto 校验错误直接留在 gRPC 适配层，Watch 负 start revision 约束附上游依据
- `convert_failure` 保留原始 `Vec<RequestOp>` 输入并直接校验 failure `RangeRequest`，不再构造仅用于校验的 `RangeCommand`
- Rust 单元测试已统一为 `test_<场景>_<行为>`；每个源文件的测试按领域位于 `tests::command::<service>` 或 `tests::mvcc::<module>`
- 已接受 [ADR-002](./docs/adr/ADR-002-mvcc-state-backend-candidates.md)：使用泛型静态分发维护 Etcd、Prefix、TripleMap 三种候选后端，State 不直接接收 Command；三个后端的 revision 历史统一直接保存完整 `KeyValue`。
- 已接受 [ADR-003](./docs/adr/ADR-003-backend-range-normalization.md)：保持 `State::range` 的原始借用参数接口，由 `Backend::range` 默认方法统一正规化 Kubernetes 单资源范围、解析 effective revision，再委派具体后端处理完整 key 或资源内 suffix 视图
- 已按 `backend.rs + backend/` 布局实现 `EtcdBackend`、`PrefixBackend`、`TripleMapBackend`，由泛型 `State<B>` 静态分发
- 已实现条件 Put/Delete、latest/historical Get、半开区间 Range、limit/count/more、count-only、keys-only 与资源拆分；三个后端的 revision 历史均保存完整 `KeyValue`，普通读取过滤墓碑
- 已迁移并保留 `test_index_lifecycle`、`test_key_split`、原有说明注释和 TODO；新增三后端统一契约及差分测试
- 已实现 ADR-003：Backend 默认入口统一正规化 Range 并选择 effective revision；Etcd 使用 full 视图，Prefix/TripleMap 只扫描单个 resource 的 local 视图；已删除跨资源扫描、二次过滤排序和 State revision 重复校验
- 已实现 `MvccStateMachine`、`MvccReader`、`MvccSnapshot` 与 ArcSwap 发布边界（`mvcc/state_machine.rs`）；`apply_txn` 收敛 compare 判定、分支选择、revision 分配与状态修改，仅在 keyspace 变化时发布新快照；applied index 与 proposal/read waiter 的关联随 Raft 接入再设计

**未完成：**
- 当前 Service 仅有 trait 骨架和协议转换，不属于本 Stage 的完整业务验收范围

---

## 应然文档（我们计划怎么做）

| 文档 | 来源技能 | 说明 |
|------|---------|------|
| [proto/protos/etcd/api/etcdserverpb/rpc.proto](../../../../proto/protos/etcd/api/etcdserverpb/rpc.proto) | — | 对外协议直接采用 etcd v3.6.5 上游 proto |
| etcd v3.6.5 `server/storage/mvcc/key_index.go` | — | 数据模型语义基准（外部引用，非本仓文档） |
| [KV-STATE-MACHINE-DESIGN.md](./KV-STATE-MACHINE-DESIGN.md) | api-and-interface-design / consistency-and-durability-verification / documentation-and-adrs | ArcSwap 快照发布、Raft apply 单写模型、完整 `KeyValue` revision 记录、墓碑与读取可见性、RPC 分层与线性一致读设计 |
| [MODULE-LAYOUT-DESIGN.md](./MODULE-LAYOUT-DESIGN.md) | api-and-interface-design / documentation-and-adrs | Command、service、MVCC 的基础数据结构、模块边界和项目布局 |
| [API-SUBSET.md](./API-SUBSET.md) | api-and-interface-design / documentation-and-adrs | 从 `ref.md` 收敛出的 Kubernetes v1.35.5 API 子集和 proto 转换约束 |

> KV RPC 契约与 MVCC 语义基准沿用 etcd 上游；Raft 接入后的状态发布、完整 revision 记录和职责边界记录于独立设计讨论文档。

---

## 实现计划

| 文档 | 来源技能 | 说明 |
|------|---------|------|
| [tasks/api-subset-command-plan.md](./tasks/api-subset-command-plan.md) | planning-and-task-breakdown | Kubernetes API 子集的 Command 与 proto 转换实现计划 |
| [tasks/api-subset-command-todo.md](./tasks/api-subset-command-todo.md) | planning-and-task-breakdown | 本轮实现和验证任务清单 |
| [tasks/mvcc-get-range-plan.md](./tasks/mvcc-get-range-plan.md) | planning-and-task-breakdown | MVCC 三候选 Backend、统一静态分发接口、Get/Range/条件写与差分验证计划 |
| [tasks/mvcc-get-range-todo.md](./tasks/mvcc-get-range-todo.md) | planning-and-task-breakdown | 三后端实现、契约测试、差分验证和回填清单 |

---

## 实然文档（我们实际做成了什么样）

> 已实现 ADR-002 定义的三种候选后端和统一行为契约；ADR-003 的 Range 正规化与单资源扫描、ADR-004 的索引阶段精确计数、限量物化和墓碑过滤均已完成验证与独立审查。

| 文档 | 来源技能 | 说明 |
|------|---------|------|
| [ADR-001：Command 转换与 gRPC 错误边界](./docs/adr/ADR-001-command-conversion-boundary.md) | documentation-and-adrs | Maintenance 的不可失败转换、Watch revision 语义和 gRPC 错误归属 |
| [ADR-002：以静态分发维护三种 MVCC State 候选后端](./docs/adr/ADR-002-mvcc-state-backend-candidates.md) | documentation-and-adrs | 三种内部数据布局、泛型 State 边界、全局 revision 与后续数据驱动选型 |
| [ADR-003：在 Backend 默认 Range 入口统一正规化单资源范围](./docs/adr/ADR-003-backend-range-normalization.md) | documentation-and-adrs | 保持 State 调用接口简单，由 Backend 默认入口统一收敛 Kubernetes 单资源 Range 语义 |
| [ADR-004：在索引阶段限量物化 Range 结果并过滤墓碑](./docs/adr/ADR-004-index-limited-range-materialization.md) | documentation-and-adrs | 保留精确 count，将 limit 下推到索引收集，并由索引或历史选择阶段统一过滤墓碑 |
| [Range 读取 End Key 情况讨论](./docs/range-end-key-cases.md) | documentation-and-adrs | ADR-003 落地后的 full/resource/local 正规化模型、支持范围与拒绝边界 |
| [实现评审报告](./docs/review/2026-09-01-implementation-review.md) | code-review-and-quality | Kubernetes key 模式、State 输入契约、三后端差分验证与最终裁决 |
| [Stage 整体实现审查报告](./docs/review/2026-09-04-stage-review.md) | code-review-and-quality | 成功标准逐项核对、关键语义演算、测试命名修正与剩余 Optional/Nit 清单 |

### ADR（必填）

| ADR | 决策内容 | 替代方案 |
|-----|---------|---------|
| [ADR-001](./docs/adr/ADR-001-command-conversion-boundary.md) | proto 输入校验错误留在 gRPC 适配层；Maintenance 使用 `From`；负 watch revision 继续拒绝 | 保留 `CommandError`、统一使用 `TryFrom`、将负 revision 解释为最新 |
| [ADR-002](./docs/adr/ADR-002-mvcc-state-backend-candidates.md) | 以 `backend.rs + backend/` 布局和泛型静态分发实现 Etcd、Prefix、TripleMap 三种候选后端；revision 历史统一直接保存完整 `KeyValue`，State 接收存储参数而非 Command | 立即选择任一布局、动态分发、只实现一个后续重写 |
| [ADR-003](./docs/adr/ADR-003-backend-range-normalization.md) | `State::range` 保留原始借用参数；`Backend::range` 默认方法统一正规化单资源范围和 effective revision，具体后端只处理 full 或 resource-local 视图 | 在 Command/query 层显式构造范围、在 State 内正规化、各后端分别解析、保留跨资源扫描 |
| [ADR-004](./docs/adr/ADR-004-index-limited-range-materialization.md) | Range 保留完整索引扫描以计算精确 count，只保存和物化前 limit 个可见 revision；墓碑在索引/历史选择阶段过滤，value 阶段只校验不变量 | 全量物化后裁剪、扫描 limit + 1 后停止、两次扫描、版本化聚合计数 |

已决定的数据契约与后续选型议题：
- Revision 使用 `i64`；当前支持的 Kubernetes MVCC 写事务最多产生一个 keyspace change，LeaseGrant 不修改 MVCC keyspace
- revision 记录直接保存完整 `KeyValue`：完整 key、`Option<Bytes>` value、create/mod revision、version；`Bytes` clone 为共享底层字节的轻量句柄，以重复句柄空间换取读取时不重建 key
- `value = None` 是可存储的 tombstone 和未来 Watch replay 事件载荷；普通 Get/Range 过滤墓碑，`keys_only` 使用 `Some(empty Bytes)`；删除 `PutResult` 继续为 `Applied(None)`
- 三种候选后端的最终选型——待真实 Kubernetes 读写、clone、split、snapshot、compaction 与 Watch replay 数据
- Range 对外保持 `State::range(key, range_end, cur_revision, option)`；Backend 默认入口在调用时使用借用型内部结构正规化，接受 Kubernetes 单资源语义子集并以断言拒绝跨资源、逆序、`[0]` 和非 registry 范围
- 读取上层保证 `cur_revision > 0`，并拒绝负 revision 与 FutureRev；State、Backend 和 effective revision 选择逻辑不重复断言 revision 合法性
- Range 的 limit 下推到索引或历史扫描：仍完整遍历以计算精确 count，但只保存和物化前 limit 个可见结果；墓碑在可见性判断阶段过滤，value 阶段不得静默过滤内部不一致

---

## 应然 vs 实然差异

> 实现完成后填写。当前已记录以下过程性偏差：

| 差异 | 应然（计划） | 实然（结果） | 原因 | 是否回溯更新应然文档 |
|------|------------|------------|------|-------------------|
| put 判空时机 | 对齐 etcd：先判空设 created，再变异 | 初版先变异后 `is_empty()`，created 恒为 0；评审发现后已由决策者修复 | 初版实现顺序笔误 | 是（以 etcd 源码为准修复） |
| MVCC 数据布局 | 三个候选后端统一使用完整 `KeyValue` revision 记录：Etcd/Prefix 双树的 revision store 保存完整外部 key，TripleMap 每个历史版本保存完整 `KeyValue`；普通读取过滤墓碑，keys-only 使用 `Some(empty Bytes)` | 已按应然契约迁移三个后端；`Bytes` 句柄共享底层字节，读取路径不再重建 key；完整墓碑记录保留给后续 Watch replay | 先锁定完整记录、字节共享与墓碑可见性契约，再迁移三个后端，避免实现先于数据布局决策 | 是（ADR-002 与新计划已记录） |
| Range 输入边界 | 初版按任意完整 key 半开区间实现，Prefix/TripleMap 对跨资源范围扫描多个资源并在收尾阶段重新过滤、排序 | 已按 ADR-003 收窄为 Kubernetes 单资源语义子集；Backend 默认 `range` 入口统一正规化并选择 effective revision，三个后端只处理 full 或 resource-local 视图；跨资源成功测试已改为拒绝测试 | 已验证的 Kubernetes v1.35.5 调用不需要跨资源或全 keyspace Range，保留通用能力只会增加分区后端复杂度和扫描成本 | 是（ADR-003、设计与实现计划均已更新） |
| Range limit 执行位置 | 初版先收集全部可见索引和完整 `KeyValue`，再由 `finish_range` 截断 | 已按 ADR-004 在索引或历史选择阶段完整计数、只保存和物化前 limit 个可见结果；DualTree 不再 clone candidate key，value 阶段删除墓碑过滤并断言可见索引不得指向墓碑；`finish_range` 不再处理 count-only 或截断 | limit 只作用于最终 Vec 无法约束主要内存和 value clone 开销，且 value 阶段重复过滤会掩盖索引与 revision store 不一致 | 是（ADR-004 已记录精确 count 与限量物化契约） |
| applied_index 归属 | KV-STATE-MACHINE-DESIGN §5/§7 要求发布对象包含 `applied_index`，每次 apply 推进并先发布快照再通知 waiter | 实现移除 `applied_index`：发布对象仅 `state + revision`，仅在 keyspace 变化时发布快照；删除 index 单调断言测试 | applied index 的唯一消费者是 Raft applied/proposal waiter，提前实现即无消费者的设计要素；其语义随 Raft 接入再设计 | 是（MODULE-LAYOUT §7 已更新；KV-STATE-MACHINE-DESIGN 保留为 Raft 时代目标设计） |

---

## 验证结果

| 检查项 | 状态 | 证据 |
|--------|------|------|
| KeyIndex 数据模型测试 | ✅ | 保留 `test_index_lifecycle`，新增 latest/historical/tombstone gap/recreate 验证（2026-09-01） |
| split_key 数据模型测试 | ✅ | 保留原算法、说明注释、`test_key_split` 名称与原有断言（2026-09-01） |
| Command、Service、MVCC 项目骨架 | ✅ | 已完成模块拆分；`cargo test -p server` 通过（2026-08-31） |
| API 子集 Command 与 proto 转换 | ✅ | `cargo test -p server`：25 passed；`cargo test -p server -- --list`：25 个测试均符合命名和领域子模块规范；LSP 对 `server/src/**/*.rs` 无诊断；Command 无 proto/tonic/`CommandError`；`convert_failure` 直接校验原始请求；用户最终审查通过（2026-08-31） |
| MVCC 三候选后端与 Range（变更前实现） | ✅ | 变更前 `cargo test -p server mvcc::`：15 passed；上层委派 `cur_revision`，请求历史点进入 `RangeOption.at_revision`；三后端曾统一覆盖跨资源范围；该超范围成功语义已按 ADR-003 删除并改为拒绝测试 |
| 无回归（变更前实现） | ✅ | 变更前 `cargo test -p server`：38 passed；`cargo test -p server -- --list`：38 tests；`cargo fmt --all -- --check` 通过；`cargo clippy -p server -- -D warnings` 通过；`git diff --check` 通过；LSP 对 `server/src/**/*.rs` 无诊断（2026-09-01）|
| MVCC 完整 `KeyValue` revision 迁移 | ✅ | `cargo test -p server mvcc::`：19 passed；覆盖双树真实删除墓碑、完整记录搬迁、删除后历史读取与重建，以及 TripleMap 真实删除墓碑 |
| 无回归（完整 `KeyValue` 迁移） | ✅ | `cargo test -p server`：42 passed；`cargo test -p server -- --list`：42 tests，0 benchmarks；`cargo fmt --all -- --check` 通过；`cargo clippy -p server -- -D warnings` 通过；`git diff --check` 通过；LSP 对 `server/src/**/*.rs` 无诊断（2026-09-01） |
| Range 正规化实现 | ✅ | TDD 先确认跨资源拒绝测试在旧实现下失败；实现后 `cargo test -p server mvcc::`：21 passed，覆盖五种 Kubernetes 构造、built-in/CRD、特殊单点、无尾 `/` 资源 LIST、跨资源及其他非法范围拒绝 |
| 无回归（ADR-003 Range 正规化） | ✅ | `cargo test -p server`：44 passed；`cargo test -p server -- --list`：44 tests，0 benchmarks；`cargo fmt --all -- --check`、`cargo clippy -p server -- -D warnings`、`git diff --check` 通过；LSP 对 `server/src/**/*.rs` 无诊断 |
| ADR-003 独立代码审查 | ✅ | code-reviewer 最终裁决 `APPROVE`，Critical、Required、Optional 均为空 |
| ADR-004 索引限量物化 | ✅ | TDD 先确认新 `KeyIndex::range(..., limit)` 契约在旧实现下因签名和返回类型不匹配而失败；实现后索引聚焦测试与三后端限量墓碑契约测试各 1 passed，`cargo test -p server mvcc::`：23 passed；覆盖 5 个可见对象 `limit = 2` 的精确 count、最新/历史墓碑、count-only、limit=0 和点查询 |
| 无回归（ADR-004） | ✅ | `cargo test -p server`：46 passed；`cargo test -p server -- --list`：46 tests，0 benchmarks；`cargo fmt --all -- --check`、`cargo clippy -p server -- -D warnings`、`git diff --check` 通过；LSP 对 `server/src/**/*.rs` 无诊断 |
| ADR-004 独立代码审查 | ✅ | code-reviewer 初审要求补强 count-only 大于 `limit + 1` 的精确计数测试并统一 checked count 转换；修正后复审裁决 `APPROVE`，无剩余 Required |
| MVCC 状态机与快照发布 | ✅ | `cargo test -p server`：51 passed；新增 5 个状态机测试覆盖创建、compare 失败不推进 revision 也不重新发布快照、删除、revision 连续性与旧快照隔离；`cargo clippy -p server --all-targets -- -D warnings` 与 `cargo fmt --all -- --check` 通过（2026-09-04） |

---

## 学习摘要

- **下次这样做**：以 etcd 源码为基准逐项演算语义（version 计算、判空时机），三后端差分测试持续作为语义漂移门禁；每个 ADR 先以失败测试锁定契约再实现。
- **下次别这样做**：不提前实现尚无消费者的设计要素（`applied_index` 加入后又移除）；客户端可见的错误契约（ErrCompacted/ErrFutureRev）应与读路径同阶段定义，不用 assert 兜底顶替。

---

## 关联

- **上一轮 Stage**: [001-project-deps](../001-project-deps/STAGE.md)
- **下一轮计划**: [003-fake-raft-facade](../003-fake-raft-facade/STAGE.md)：进程内 fake Raft facade 接入 Service 与 MVCC，对齐 etcd 错误契约
