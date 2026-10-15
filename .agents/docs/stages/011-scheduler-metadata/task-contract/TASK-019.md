# Task Contract：纠正共享 Db 全 CF 无压缩打开

## Status

COMPLETED

2026-10-15 `SchedulerContractReviewer` 多轮复审最终 AGREE；前置裁定已满足。
2026-10-15 B1 主模型串行验收通过（V1～V4 证据见下）。

## Task

- ID：TASK-019
- Source：`.agents/docs/stages/011-scheduler-metadata/tasks/todo.md` 的“TASK-019：纠正共享 Db 全 CF 无压缩打开”
- Result：让共享 Db 以一次 descriptor 打开 default 与全部具名 CF，统一禁用压缩并支持重开。

## Authority Sources

- Repository policy：`AGENTS.md`；系统不变量与测试规范。
- ADR：ADR-051 D2/D3；用户明确要求所有 CF 不压缩且共享层不校验调用方 CF 常量。
- Spec：共享 crates/bootstrap Spec §6；Scheduler Spec §8 的 meta CF 前置。
- Depends on：现有共享 Db API 和 Server `meta`/`log` 消费者。
- Input Revisions：生产源码基线 jj commit `34074a7f2733`；reviewer 已确认当前 `DB::open_cf` 不满足全 CF 无压缩前置。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-019/AC-01 | C1 / P1 | V1、V2 |
| TASK-019/AC-02 | C1、C2 / P2 | V2、V3 |
| TASK-019/AC-03 | C2 / P3 | V3、V4 |

## Change Targets

### C1：Db::open descriptor 路径

- File：`crates/kubemeta-rocksdb/src/lib.rs`（修改）。
- Type / Structure：Db 结构字段保持不变；使用 `ColumnFamilyDescriptor` 与 `DEFAULT_COLUMN_FAMILY_NAME`。
- Function / Method：`Db::open`；拟新增私有 `no_compression_descriptors`、`no_compression_options`。
- Current Behavior：对 db_options 设置 None 后调用 `DB::open_cf`，rust-rocksdb 为各 CF 使用 `Options::default()` descriptor，不能保证无压缩。
- Target Behavior：DB options 只设置 create flags；构造 default 开头和全部调用方具名 CF的 descriptor，每个显式 `CompressionType::None`；一次调用 `DB::open_cf_descriptors`。不增加空/default/重复名称校验。
- Interface：见 Interfaces 的 C1。

### C2：真实重开测试

- File：`crates/kubemeta-rocksdb/tests/db.rs`（只读验收消费者；仅 C1 公共签名发生已授权机械变化时允许同步修改）。
- Type / Structure：现有真实临时目录 fixture。
- Function / Method：`test_declared_cfs`。
- Current Behavior：已经覆盖具名 CF 写入、Db drop、以相同 CF 集合重开和读回，以及 CF 隔离。
- Target Behavior：现有重开行为在 C1 修复后继续通过；保留未声明 handle fail-fast 测试，不为满足 Contract 制造无语义测试 diff。
- Interface：见 Interfaces 的 C2。

## Preconditions

- Server 现有生产调用只传 `meta`/`log` 并只使用具名 CF handle。
- 业务调用方不写 default CF；显式 default descriptor 仅是引擎打开合同。
- 本任务不改变公共方法签名、WriteOptions 或 key schema。

## Postconditions

- P1：default 和所有具名 CF 均由显式 None descriptor 打开，无 `DB::open_cf` 或 LZ4 死代码。
- P2：共享层仍信任调用方常量，公共 Db API 和同步写语义不变。
- P3：真实数据库关闭后可按相同 CF 集合重开并读回；Server LogStore 无行为变化。

## Owns

- 共享 Db 的 CF descriptor 构造和具名 CF 重开测试。

## Does Not Own

- Scheduler MetaStore、业务 CF 名称、Server key layout、压缩调参、名称校验或迁移工具。

## Invariants

- 所有 CF 显式 CompressionType::None；业务不使用 default。
- write_sync 保持 sync=true，真实错误原样返回。
- `AGENTS.md`：不得新增代码注释；现有注释不改写。

## Interfaces

- Consumes：rust-rocksdb 0.25 的 `DB::open_cf_descriptors`。
- Produces：签名不变的 `Db::open/column_family/write_sync/get/iterator`。
- C1 Changes：内部打开实现 clean cutover，无外部接口变化。
- C1 Callers：Server SharedStorage、未来 Scheduler MetaStore，无调用方源码迁移。
- C2 Changes：无；现有测试作为只读验收消费者，仅在 C1 造成已授权机械编译变化时同步修改。

## Allowed

- 修改 C1并增加不带注释的私有 options/descriptor helper；C2 默认只读，只有 C1 已授权接口产生机械编译调整时才可修改。

## Ask First

- rust-rocksdb descriptor API 无法同时显式打开 default 与具名 CF。
- 修复要求名称校验、公共 API、业务 schema 或调用方修改。

## Forbidden

- `DB::open`/`open_cf` 后逐个 create_cf；LZ4/Snappy；名称校验；default 业务写。
- 修改 Scheduler、Server key layout、添加 trait/fallback/注释。

## Verification

- V1：源码/API 审查确认 default+named descriptors 全部 None，旧 open_cf/LZ4 路径为零。
- V2：运行并记录现有共享 Db 首次打开、CF 隔离、关闭重开读回和未声明 handle 场景；不要求测试文件产生 diff。
- V3：Server LogStore 定向回归，公共签名和生产调用方无需修改。
- V4：范围检查无 Scheduler 业务、名称校验、key schema 或新增注释。

## Required Evidence

- 修改符号：仅 `crates/kubemeta-rocksdb/src/lib.rs`——`Db::open` 改为一次 `DB::open_cf_descriptors`；新增私有 `no_compression_descriptors`（default 在首位的 descriptor 列表）与 `no_compression_options`（`DBCompressionType::None`）；`tests/db.rs` 未改动（公共签名未变）。
- V1 通过：crate 内 `DB::open_cf(`／LZ4 残留为零，`open_cf_descriptors` 唯一调用点；`cargo build --workspace` EXIT=0。
- V2 通过：`cargo test -p kubemeta-rocksdb` 2 passed（具名 CF 写入、CF 隔离、关闭重开读回、未声明 handle fail-fast）。
- V3 通过：`cargo test --workspace` 90 passed／0 failed（Server LogStore 回归含于 server lib 48）；公共签名与调用方零修改。
- V4 通过：`jj diff --stat` 仅 `crates/kubemeta-rocksdb/src/lib.rs`；无名称校验、key schema 变更或新增注释。
- Contract deviation：none。
- 上游假设冲突：Contract／Spec／domain 文档写作 `CompressionType::None`，rust-rocksdb 0.25.0 实际导出符号为 `DBCompressionType::None`（同一语义）；相关文档措辞已由主模型同日修正。

## Stop Conditions

- descriptor 打开无法支持现有 fresh/reopen 路径。
- 需要改公共 API、调用方、业务 schema 或用户已关闭的验证策略。
