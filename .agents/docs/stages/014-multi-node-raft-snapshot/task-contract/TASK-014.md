# Task Contract：多节点 devstart、端到端验收与实然收口

## Status

COMPLETED

已完成实现与契约验收，R3最终合并审查通过；Stage封版仍由用户另行授权。

## Task

- ID：TASK-014
- Source：[任务列表 TASK-014](../tasks/todo.md#task-014)，修订 1。
- Result：真实 1 Scheduler + N Server 冷启动、Range/CAS 通过，活文档与证据反映实际能力。

## Authority Sources

- Repository policy：`/home/zmy/work/k8s/KubeMeta/AGENTS.md`。
- ADR：[ADR-054](../docs/adr/ADR-054-multi-node-raft-network-snapshot.md) D01～D08。
- Spec：[Spec](../spec/multi-node-raft-snapshot.md) R10、AC19、AC20。
- Interfaces：[interfaces](../spec/interfaces.md) S8。
- Depends on：TASK-011（快照传输）、TASK-012（心跳/门禁）、TASK-013（NotLeader/Go）。
- Input Revisions：ADR-054 2026-10-18；Spec 修订 1；interfaces 修订 1；Plan 修订 1；Task 修订 1。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-014/AC-01 | C1 / P1 | V1 |
| TASK-014/AC-02 | C2 / P2 | V2 |
| TASK-014/AC-03 | C3 / P3 | V3 |
| TASK-014/AC-04 | C1～C3 / P4 | V4 |
| TASK-014/AC-05 | C4 / P5 | V5 |

## Change Targets

### C1：devstart 多节点编排

- File：`client/go/cmd/devstart/main.go`（修改）、`server/config/config.toml`（修改）。
- Type / Structure：devstart 配置生成/进程编排。
- Function / Method：`main`、配置渲染/端口分配/启动等待 helper。
- Current Behavior：只启动 1 Scheduler + 1 Server；固定单节点配置。
- Target Behavior：启动 1 Scheduler + N Server（默认 3）；每 Server 独立 client/peer 端口、data/snap 目录；仅一个 `bootstrap=true`；保留 N=1 默认/回归。
- Interface：I1。

### C2：readiness 与真实 Range/CAS

- File：`client/go/cmd/devstart/main.go`（修改）。
- Type / Structure：readiness 检查。
- Function / Method：启动等待/验证 helper。
- Current Behavior：等待单 server 的 region/数据路径。
- Target Behavior：等待 Scheduler GetRegion 出现 leader；通过 leader client_url 完成真实 Range/CAS；失败不标记 ready。
- Interface：I2。

### C3：进程监督与清理

- File：`client/go/cmd/devstart/main.go`（修改）。
- Type / Structure：子进程生命周期。
- Function / Method：启动/退出/清理 helper。
- Current Behavior：单 server 监督。
- Target Behavior：任一子进程失败整体失败；退出终止全部子进程并清理自身临时目录；不删除用户目录、不重用已有 Store 业务状态。
- Interface：I3。

### C4：实然文档与证据

- File：`.agents/docs/architecture/{overview,request-flow,api-subset,invariants,module-boundaries}.md`、`.agents/docs/conventions/error-handling.md`、`.agents/docs/domain/openraft.md`、`.agents/docs/stages/tech-debt-tracker.md`、`verify/implementation.md`（修改）。
- Type / Structure：不适用。
- Function / Method：不适用。
- Current Behavior：活文档仍以单节点/未实现快照/无 NotLeader 为主；无本轮实然记录。
- Target Behavior：按真实实现更新运行描述、请求流、API 子集、错误模式、依赖白名单和领域知识；TASK-001 已写的前置规则如与实际实现有差异，按批准语义修正；登记技术债；写实然/差异/验证/学习摘要。不得把未运行项写成通过。
- Interface：I4。

## Preconditions

- TASK-011/012已完成，TASK-013稳定源码、Rust365项与普通Go/race套件已通过；013/V5真实SDK验证需要本任务集群，作为同一次部署联合执行，未通过前013保持READY。
- devstart使用专用临时目录；默认节点数3，保留replicas=1。主agent预检发现2381已有监听，不终止占用进程；增加正常CLI base-port选项选择独立端口区间，默认端口基准保持原值。
- 本轮允许真实 localhost/多进程验收；不做故障注入/模拟集群。
- TASK-001 的规范正本已落盘；本任务只做真实实现后的收口。
- C1～C4由主agent作为当前单一CLI集成片亲自实现/运行并维护文档，同一R3Reviewer只读审查；不为这一小片另启writer，不允许其他sub agent编辑`.agents/docs/**`或版本状态。

## Postconditions

- P1：N=3 冷启动成功；配置/端口/目录隔离；一个 bootstrap。
- P2：readiness 通过 leader 完成真实 Range/CAS。
- P3：子进程失败/退出收束正确；不清理用户目录。
- P4：Rust/Go 命令全绿；无新增注释。
- P5：活文档/领域知识/技术债/实然证据一致；AC01～AC20 证据归集；未运行项明确。

## Owns

- C1～C4；devstart 配置/编排；本轮实然文档与验证记录；技术债登记。

## Does Not Own

- 生产代码语义（TASK-001～013）；OpenRaft 外部事实的重新裁定；旧阶段文档；用户目录/环境清理。
- 未批准的新功能/兼容/恢复路径。

## Invariants

- devstart 只用临时目录与自身端口；退出清理自身资源。
- readiness 必须经过真实 Scheduler/leader/数据路径，不以进程存活代替。
- 验证不做故障注入、模拟集群、mock 网络回声、重启恢复。
- 活文档唯一正本；不引用 stages 路径/Stage 编号/ADR 编号（领域知识按 domain 规则）。
- 不新增代码注释；未实现/未验证项不得写成通过。

## Interfaces

- Consumes：TASK-011/012/013 的真实能力；现有 devstart/Go client；活文档正本。
- Produces：多节点 devstart；真实 Range/CAS；实然/差异/验证/学习摘要；领域知识更新。
- I1 Changes：devstart 多 Server 配置/编排。
- I2 Changes：readiness 经 GetRegion leader + Range/CAS。
- I3 Changes：进程监督/清理。
- I4 Changes：活文档/领域知识/技术债/证据。
- Callers：用户/后续实施者；不改变生产 Server API。

## Allowed

- 修改 C1～C4；devstart 的端口分配、配置模板、等待循环、清理实现由执行者决定。
- 更新真实实现对应的活文档章节、技术债与验证记录。

## Ask First

- 需要改变生产配置/端口/启动语义、引入新依赖、修改旧阶段或范围外文档。
- 需要把某个 AC 标为不适用/未验证。

## Forbidden

- 故障注入、模拟集群、mock 网络回声、Store 恢复实验。
- 以进程存活/旧阶段证据代替真实 Range/CAS。
- 删除用户目录/端口占用进程；重用已有 Store 业务状态。
- 新增生产测试开关/注入钩子；把未运行项写成通过。
- 借本任务重写TASK-001～013的执行语义、输入版本或历史通过记录；主agent仍按各原Contract的验收职责追加本次真实证据并同步状态。

## Verification

- V1：C1 → `cargo build --workspace --bins`；`go run ./cmd/devstart`（N=3）启动日志、端口/目录隔离、唯一 bootstrap。
- V2：C2 → Scheduler GetRegion 出现 leader；leader client_url 的 Range/CAS 成功输出。
- V3：C3 → 子进程失败整体失败；正常退出清理；无用户目录删除。
- V4：C1～C3 → `cargo fmt --all -- --check`、`cargo test --workspace`、`cargo clippy --workspace --all-targets -- -D warnings`、`cd client/go && go test ./... && go test -race ./...`。
- V5：C4 → 活文档/领域知识/技术债/证据检查；链接/索引；AC01～AC20 映射；无新增注释。
- 证据记录：命令、退出状态、日志路径、多进程 PID/端口、Range/CAS 输出、清理结果。

## Required Evidence

- 修改：devstart的配置生成、端口分配、Scheduler/leader真实readiness、公开SDK Range/CAS/回读、退出总线与反向清理；七份活文档、技术债台账及本轮实然/差异/领域知识同步。C1～C4由main完成，原生产语义仍由001～013验收。
- V1/V2：真实N1和默认N3进程运行，后者CID1033141286924890097、Region4/leaderPeer6/store2，CAS revision2；端口、PID、独立目录与唯一bootstrap详见本轮verify/implementation.md。
- V3：N3向实际CLI发送SIGTERM后整体退出0；N1 Ctrl-C包装命令退出1但实际清理。两目录/全部六child PID实际不存在；默认2381既有监听保留，BindPeer冲突整体退出1并清自身临时目录。
- V4：bg_107（artifact://434）完整build/clippy/workspace366项/nightly fmt均退出0；Go普通及-race两轮退出0，真实N3 SDK -race live PASS 0.14s。watch借用死锁修复后原提前done真实单场景0.41s通过；bg_105挂起轮不计通过。
- V5：AC01～AC20逐项归集到verify/implementation.md；最终30文档/139相对链接、14契约全部COMPLETED且镜像一致，未勾选AC、路径/锚点/活文档违规均0，新增/改写手写注释0；Stage与INDEX保持in-progress。
- Deviation：013/live与014部署联合验收；base-port绕开既有监听；用户批准六个必要纯格式文件；测试构造归并、取消测试等待与watch借用修复均已记录本轮差异。上游错误假设none，无功能缩减或临时门禁例外。
- R3Reviewer最终统一结论correct（0.97），覆盖010～014及006剩余配置证据，无未关闭缺陷；逐项核对artifact://434与Go/live/CLI/清理证据，允许本Contract转COMPLETED。

## Stop Conditions

- 生产启动路径无法在无测试开关的情况下多节点运行。
- devstart 需要删除用户目录/占用端口进程或引入故障注入。
- 活文档与真实实现冲突且需要改变已批准语义。
- 任一 AC 未运行/失败却要求标记通过。
