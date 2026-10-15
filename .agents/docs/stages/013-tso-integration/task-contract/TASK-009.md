# Task Contract：全链路验收与实然文档收口

## 状态（Status）

COMPLETED

统一验收完成（2026-10-17）：全链路 e2e 8 场景通过（退出 0），AC01～AC15 证据归集于 [implementation.md](../verify/implementation.md)；C3 五份文档由编排者收口。deviation 见 implementation.md（e2e 调试误启动写 /tmp/kube-meta/scheduler，已核验登记）。

## 父任务（Task）

- ID：TASK-009。
- Source：[任务列表 TASK-009](../tasks/todo.md#task-009)，修订 1。
- Result：阶段全部行为与回归有本次真实证据，当前使用文档描述真实能力。

## 权威输入（Authority Sources）

阅读顺序：仓库规则 → [ADR-053](../docs/adr/ADR-053-tso-watermark-read-write.md) → [Spec](../spec/tso-integration.md) → [接口输入](../spec/interfaces.md) → 各前置 Contract Required Evidence → 实际受影响代码及文档。

输入版本：ADR-053 已接受 2026-10-17；Spec 修订 4；接口修订 2；Task 修订 1；Plan 修订 2；自包含设计摘要 `e51c6c1ad1db1f1f605aa26c0c332516bbb7e8a75a572b389b4c88053588ca1f`。运行验收前记录实际集成版本或内容摘要，不能拿当前未实现基线作为最终证据。

## 验收映射（Acceptance Mapping）

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-009/AC-01 | C1 / P1 | V1 |
| TASK-009/AC-02 | C1、C2 / P1、P2 | V2 |
| TASK-009/AC-03 | C3 / P3 | V3 |

## 变更对象（Change Targets）

### C1：本次真实正常路径验收

- Files：本契约同级上层 `verify/tso-e2e.go`、`verify/tso-e2e.sh`、`verify/implementation.md`，均拟新增；函数名由执行者内部决定，属于验收程序而非服务接口。
- 当前：本轮没有运行证据。
- 目标：使用真实 Scheduler/Server 与 Go 客户端/原生 RPC 执行隔离的正常路径验证，逐项归集设计 AC01～AC15，包括空库 C=1、有效空删除后空库 C>1、稀疏历史、固定分页、CAS 失败头 r、未来拒绝和现有路由门禁。算术极值、确定性状态机交错等由前置任务真实单元测试补齐，不强求全部通过公网端点制造。
- Interface：I1。脚本只管理本次创建的目录、进程和端口；保留报告，不删除用户数据；退出收束自身子进程。

### C2：集成检查与证据归集

- File：`verify/implementation.md`，拟新增；结构/函数不适用。
- 目标：记录命令、工作目录、退出状态、日志、每个 Task AC/阶段 AC 的证据位置及未执行项。运行一次集成检查，失败后只按原因修复并重跑受影响检查；不能全量高频轮询服务改变被测行为。
- Interface：I1。各实现文件不属于本任务写权限；发现缺陷交回对应 owner，不能越界修复后隐去责任。

### C3：当前行为文档

- Files：`.agents/docs/architecture/api-subset.md`、`request-flow.md`、`overview.md`，以及 `docs/api.md`、`docs/client.md`，修改对应 TSO、写/读路径、响应 revision、运行形态与使用语义章节。
- 当前：含 Tso UNIMPLEMENTED、本地自增/旧读屏障等切换前描述。
- 目标：按真实输出更新实现状态与路径，API 正本维护 wire 合同，request-flow 维护流程，overview 只概述并链接正本；保持分工和唯一事实，不复制整份设计。使用说明明确历史快照 R 与响应 C 的差别，Go 不取号，心跳仍为日志进度。
- Interface：I2。规则不变量/错误正本由 TASK-001 已迁移，若实现发现新的偏差先报告，不擅自改批准语义。

## 接口（Interfaces）

- I1：不修改生产签名或 proto。验收消费现有 `scheduler::start`、`server::start` 或真实二进制、现有 Go Client 与原生 Tso/Range/CAS。脚本路径为拟新增，代码不得新增注释或注入钩子。
- I2：文档路径保持不变；新增证据由集成负责人登记到任务与契约索引。本契约没有索引回链，也不授予任意编辑其他契约的权限。

## 前置与后置（Preconditions / Postconditions）

- 前置：TASK-002～008 的输出已集成，无签名断裂；TASK-001 规则已迁移；环境允许隔离运行真实进程。
- P1：全部阶段 AC 有本次明确结果；失败、未执行与通过分开记录。
- P2：各 Contract 的验证可从 C2 追溯，输出不是 mock 回声、源码字符串或历史日志。
- P3：C3 描述与实际一致，无提前宣布恢复、高可用或未来业务能力。

## 职责（Owns / Does Not Own）

Owns：C1/C2 三份验收产物和 C3 五份文档的定向收口。
Does Not Own：Rust/Go 生产逻辑、兄弟任务单元测试、旧阶段、运行环境配置、用户目录、Stage 封版和未经批准的规则改写。

## 不变量（Invariants）

真实端到端从干净 Store 启动；Scheduler 正常重开测试只验上界，不启动有业务数据的 Store；不开展故障注入、模拟集群或灾难恢复实验。验收失败不能通过降低断言、添加 fallback 或虚构通过记录解决。

## 权限（Allowed / Ask First / Forbidden）

- Allowed：仅 C1～C3；读取本项目全部相关实现/测试作为集成验收依据。
- Ask First：环境需要占用已有服务端口、改外部部署、修复生产实现、增加超出已批准范围的验证。
- Forbidden：删除用户目录、杀死非本次启动进程、修改旧阶段证据、手改生成物、将未执行记通过、替用户封版。

## 验证（Verification）

- V1：项目根 `cargo build --workspace --bins` 后，在隔离临时目录运行拟新增 `verify/tso-e2e.sh`；其 Go 驱动需在 client/go module 下编译/运行。报告实际端点、请求、revision、KV 版本、拒绝结果与清理结果，不只记录“服务启动”。前置测试负责难以经正常公网调用稳定触发的边界。
- V2：项目根执行 `cargo fmt --all -- --check`、`cargo test --workspace`、`cargo clippy --workspace --all-targets -- -D warnings`；client/go 执行 `go test ./...`、`go test -race ./...`。可按失败定位补跑包级命令，不用一次命令失败掩盖其他可执行检查。
- V3：核对 C3 正文、实际公开符号和错误语义；运行本轮相对链接/编号/索引检查。明确机械检查不能证明语义，保留人工核对结论。

## 必交证据（Required Evidence）

C1/C2 的可复现命令、完整日志与验收映射；各检查退出状态；修改文档章节；deviation/未执行原因或 none。由集成负责人据此回填各 Contract，全部有效 AC 通过后才能标记 COMPLETED。

### Required Evidence 回填（2026-10-17）

- C1：tso-e2e.sh/tso-e2e.go（含配套 go.mod）真实执行退出 0；场景实测见 implementation.md（空库头 1、删除后空库头 3、稀疏 4/5/6、CAS 失败头 7、R=4 历史值+头 8、R=13 分页固定、R=15 FutureRevision、越界拒绝）。
- C2：implementation.md（命令/退出状态/AC 映射/测试边界/deviation）。
- C3：api-subset.md、request-flow.md、overview.md、docs/api.md、docs/client.md 已按真实实现收口。
- Contract deviation：e2e 调试期一次误启动（登记于 implementation.md）；验收断言未降低。

## 停止条件（Stop Conditions）

实现输出未接通、来源接口漂移、运行环境无法隔离或执行会破坏用户资源，停止受影响动作并报告；不能把范围内未完成项改成后续计划。
