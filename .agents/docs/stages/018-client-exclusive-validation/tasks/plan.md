# Plan：客户端独占校验闭环

**修订号**：R2
**日期**：2026-10-23

R2 补充执行批次与检查点；任务划分、AC 与门禁不变。

## 依赖与顺序

唯一代码改动面是 `client/go`；服务端与 proto 零改动（Spec S2）。

```text
TASK-001（委派，Contract）Go 资源形状正规化端口 + 用例测试 + kv_test 断言迁移
  → TASK-002（主模型）文档澄清 + 等价证据 + 零改动/回归/链接验证
```

TASK-002 依赖 TASK-001 的最终测试形态（A06 覆盖清单要对齐实际测试）；TASK-001 不依赖 TASK-002。

## 门禁

1. 本阶段 ADR-066 R2 已接受、Spec R3 已批准（设计门禁 reviewer AGREE，见 verify/review-adr-spec.md）。
2. TASK-001 Contract 经本轮另一新建 reviewer 审查一致后置 READY 才分派实现。
3. TASK-001 完成验收后进入 TASK-002；全部完成后由新建 reviewer 做实现终审，再提请用户封版。

## 分工

- TASK-001：委派 task sub agent，写集限于 Contract Allowed。
- TASK-002：主模型自执行（文档正本与证据归主模型；无语义选择，依委派规范不需要 Contract）。
- 对抗性审查：每个门禁使用新建 reviewer，不复用既有审查者。

## 执行批次与检查点

### 批次 0：就绪确认（主模型，前置检查点）

- 核验输入版本仍有效：ADR-066 R2 已接受、Spec R3 已批准、todo R1、Contract TASK-001 READY；无上游语义变化（有则按 READY 失效规则退回）。
- 工作区干净（`jj st`），无未描述改动。

### 批次 1：TASK-001 委派实现（1 个 task sub agent）

- 分派信封：Spec 精确路径 + READY Contract 精确路径（要求编辑前完整读取）+ 最小实现上下文 + 停止条件提醒；不复制契约正文产生第二副本。
- 读取授权：`client/go/**` 与 `.agents/docs/stages/018/**` 只读；写集限于 Contract Allowed 的四个文件。
- 执行者按 V1～V3 自跑验证并返回 Required Evidence。

### 检查点 1：TASK-001 验收（主模型）

- 对照 Change Targets/Allowed 核实际修改文件与符号；P1～P3 逐项核证据。
- 主模型独立复核：重跑 `client/go` 下 `go build ./... && go test ./...`；核对 `jj diff --stat` 恰为四文件、四符号未导出、`go.mod/go.sum` 无变更。
- 通过后 Contract 置 COMPLETED、todo 勾选、STAGE 索引同步；任何不符按 Stop Condition/Ask First 处理，不放宽验收。

### 批次 2：TASK-002 主模型自执行

1. `kubernetes/interface.go` 的 `PutOptions.LeaseID` 既有合同注释一句修正（A04）。
2. `api-subset.md` 完成 S4 三处澄清（A05）。
3. `verify/rust-equivalence.md`：Rust 源码逐行推演记录 + 既有 Rust 测试覆盖清单，标注仅 Go 覆盖行（A06）。
4. 零改动与回归证据：`jj diff` 限定 `server/`、`protos/`、`crates/`、`scheduler/` 为空；`cargo test --locked -p server` 全绿（A03）。
5. 文档链接/索引检查并记录结果（A05）。

### 检查点 2：实现终审（新建 reviewer）与封版准备

- 新建 reviewer 对抗审查实际实现、测试结果与 verify/ 证据；AGREE 为通过。
- 主模型填实然文档、差异表（预期"无差异"或仅记录执行顺序偏离）、学习摘要；JJ 提交切分建议：TASK-001 一个 `feat:` 提交，TASK-002 文档与证据一个 `docs:` 提交。
- 提请用户确认封版为 `done` 并同步 INDEX。

## 风险与缓解

| 风险 | 影响 | 缓解 |
|---|---|---|
| 执行者发现 Spec 用例表与 Rust 源码冲突 | 高 | Contract Stop Condition 已定义：停止上报，走规范变更流程先批准再改，不迁就任一侧 |
| `kv_test.go` fixture 计数能力不足 | 中 | Contract 门禁已核实 `regionCalls/rangeCalls` 能力存在；仍失败则 Ask First |
| `cargo test -p server` 耗时 | 低 | 批次 2 独立执行，预留长超时；失败与零改动 diff 联合判读 |

## 待解决问题

- 无。
