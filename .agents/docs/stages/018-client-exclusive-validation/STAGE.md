# Stage 018：客户端独占校验闭环

**类型**：refactor
**日期**：2026-10-23 — 2026-10-23
**状态**：done
**决策者**：项目用户

## MISSION（本轮目标）

- 目标：完成 etcd→kubemeta 协同设计的校验闭环——Go Client 独占业务形状矩阵补齐资源形状正规化端口，服务端保持 wire 解码与状态门禁零改动，文档完成归类澄清。
- 用户：维护 client/go 兼容层与 server 数据面 codec 的工程师。
- 成功标准：Spec A01～A06 全部验收；ADR 与 Spec 经本轮新建 reviewer 明确 AGREE；服务端与 proto 零改动有 diff 证据。
- 约束：不改 proto、不删服务端任何校验、无新依赖、代码不新增注释、文档与提交信息中文、JJ 管理版本；不做注入/模拟/mock/冒烟测试。
- 不做：Watch/Lease/Compact 客户端矩阵（随各自实现轮次）；Scheduler 控制面校验迁移（ADR-066 D4 裁定不移动）；proto 收紧 `end_key`；服务端 wire/状态门禁的任何删除。
- 性质：refactor。合规调用面行为不变；不合规请求的拒绝点提前到客户端本地（原服务端 `UnrepresentableRange` 拒绝的仍为 InvalidArgument；原路由覆盖返回 FailedPrecondition 的越 Region 区间改为本地 InvalidArgument，既有断言迁移）。

## 应然文档（我们计划怎么做）

| 文档 | 来源技能 | 说明 |
|---|---|---|
| [Spec](spec/client-exclusive-validation.md) | spec-driven-development | R1：S1～S4、I1、A01～A06、V1 |

## ADR（实现前决策，必填）

| ADR | 状态 | 决策内容 | 适用任务／修订 |
|---|---|---|---|
| [ADR-066](docs/adr/ADR-066-client-exclusive-validation.md) | 已接受，R2 | 客户端独占校验边界的完成与归属裁定 | 全部 |

## 实现计划

| 文档 | 来源技能 | 说明 |
|---|---|---|
| [Plan](tasks/plan.md) | planning-and-task-breakdown | R1：TASK-001 委派实现 → TASK-002 主模型文档与证据；三道 reviewer 门禁 |
| [Todo](tasks/todo.md) | planning-and-task-breakdown | R1：2 任务 6 项 AC，映射 Spec A01～A06 |

## Task Contracts（委派执行边界）

| Task | Contract | 状态 | Deviation / Evidence |
|------|----------|------|----------------------|
| TASK-001 | [Contract](task-contract/TASK-001.md) | COMPLETED | 2026-10-23 主模型验收通过；V3 工作区总文件数受并行 TASK-002 编辑影响，按路径核对成立（其余 none）；证据见 Contract 验收回填 |

TASK-002 由主模型自执行（文档正本与证据归主模型，无语义选择），依委派规范不建 Contract。

## 实然文档（我们实际做成了什么样）

实现与证据已完成：Go 侧 `normalize_range.go`（新增）+ `NormalizeRangeRequest` 插入判定 + 16 行用例表测试 + `kv_test.go` 断言迁移（[Contract 验收回填](task-contract/TASK-001.md)）；文档侧 `interface.go` LeaseID 合同修正、`api-subset.md` 校验归属细化（[最终实现验证](verify/final-implementation.md)）；Rust 等价推演与覆盖清单（[rust-equivalence.md](verify/rust-equivalence.md)）。服务端与 proto 零改动。

## 应然 vs 实然差异


| 差异类型 | 原始基线 | 实际结果 | 原因 | 批准依据／当前有效来源 | 后续事项 |
|----------|----------|----------|------|----------------------|----------|
| 计划偏离 | Plan R2 批次 1/2 并行执行 | TASK-001（sub agent）与 TASK-002 文档部分并行，验收仍顺序完成 | 写集互斥，缩短墙钟 | 不适用 | 无 |
| 环境事实 | A03 预期 `cargo test -p server` 全绿 | 209 passed / 1 failed：`test_cleanup_failure_preserves_primary_and_cleanup_sources` 在 017 封版态即确定性失败（本轮零改动、失败集合与基线一致） | 017 终审只跑过滤子集，未含此测试 | 不适用 | 修复属新 debug 轮次，待用户决定 |

## 验证结果

| 检查项 | 状态 | 证据 |
|--------|------|------|
| ADR/Spec 经新建 reviewer 一致 | 通过 | [设计门禁审查记录](verify/review-adr-spec.md)：三轮往返，ADR-066 R2 + Spec R3 明确 AGREE，无开放阻断 |
| Spec A01/A02（TASK-001） | 通过 | [最终实现验证](verify/final-implementation.md)：用例表 16 行全过、拒绝先于 RPC、全量构建测试绿、四文件/未导出/零注释合规 |
| Spec A03～A06（TASK-002） | 通过（A03 基线一致） | [最终实现验证](verify/final-implementation.md)：零改动 diff、回归与基线一致（见差异表环境事实行）、LeaseID 合同一致、api-subset 澄清+链接检查、等价推演与覆盖清单 |
| Contract 门禁 + 集中终审 | 通过 | [Contract 审查](verify/review-task-contract.md) 两轮 AGREE；[集中终审](verify/final-review.md) AGREE（0.95，findings 无） |

## 学习摘要

- 下次这样做：跨语言端口类任务把"用例表为唯一正本 + 双侧覆盖清单如实分层"作为一等产物，三轮审查均因此快速收敛。
- 下次别这样做：终审证据只跑过滤测试子集就封版（017 教训，本轮因此以基线一致口径披露既有失败）。

## 关联

- 上一轮 Stage：[017](../017-server-scheduler-boundaries/STAGE.md)，只读参考，不修改历史。
- 下一轮计划：无。遗留：`cargo test -p server` 既有失败已登记[技术债台账](../tech-debt-tracker.md)（2026-10-23 行），用户裁定暂不开 debug 轮次。
