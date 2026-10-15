# Task Contract：服务端业务参数校验迁移

## Status

COMPLETED

## Task

- ID：TASK-005
- Source：`../tasks/todo.md` 的 TASK-005（服务端业务参数校验迁移）。
- Result：Rust 不再重复 Client 的业务参数校验，保留 wire 解码、数值可表示与 UnrepresentableRange 拒绝。

## Authority Sources

- Repository policy：`AGENTS.md`（代码不新增注释）；`.agents/docs/architecture/invariants.md` 与 `api-subset.md`（TASK-001 迁移后）的校验职责划分。
- ADR：`../docs/adr/ADR-052-cold-start-scheduler-integration.md` D5。
- Spec：`../spec/integration.md` 修订3「参数迁移与执行门禁」。
- Depends on：TASK-001。
- Input Revisions：Spec 修订3；scout 符号清单 2026-10-16（command/kv.rs:6-209、service/kv/convert.rs:13-61+、service.rs:15、router.rs:73）。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-005/AC-01 | C1, C2 / P1 | V1 |
| TASK-005/AC-02 | C2 / P2 | V2 |
| TASK-005/AC-03 | C3 / P3 | V3 |
| TASK-005/AC-04 | C3 / P3 | V4 |

## Change Targets

### C1：RangeError 与命令层收窄

- File：`server/src/command/kv.rs`（修改）
- Type / Structure：`RangeError`、`ValidatedRange`、`RangeCommand::new`
- Current Behavior：`RangeError { EmptyKey, NegativeRevision, InvalidBounds, UnsupportedRange }`；`RangeCommand::new` 检查空 key、负 revision；`ValidatedRange::new` 拒绝 `key >= range_end` 并做资源形状检查。
- Target Behavior：`RangeError` 仅余 `UnrepresentableRange`；`RangeCommand::new` 删除空 key/负 revision 检查；`ValidatedRange::new` 删除 `key >= range_end` 拒绝（wire 层已保证 end>start），保留资源前缀形状与单资源可表示检查，不能表达时返回 `UnrepresentableRange`；`resource()` 等读取方法不变。
- Interface：`RangeCommand::new`/`ValidatedRange::new` 签名不变（错误变体集收窄）。

### C2：转换层去重

- File：`server/src/service/kv/convert.rs`（修改）
- Type / Structure：两项 `TryFrom`（`native::RangeRequest → RangeCommand`、`native::CasRequest → TxnCommand`）
- Current Behavior：RangeRequest 检查 limit 非负、kind Point/Interval、end>start、key 非空，再由命令层查负 revision 与资源形状；CasRequest 检查 key 非空、condition/mutation/failure 组合与四模板矩阵。
- Target Behavior：删除空 key、负 revision、负 compare（ModRevision/Version 为 i64，无可表示性边界，属 Client 独占）、四模板组合矩阵等 Client 独占判断；保留 wire 拒绝：必需 oneof/字段缺失（kind、condition、mutation、failure 及其 union 变体存在性、未知 enum 值）、Interval `end <= start`、`usize::try_from(limit)` 的真实数值转换失败；随后交给命令层的 UnrepresentableRange。
- Interface：TryFrom 签名不变；`native::Error` 输出分类与现行 wire 拒绝一致。

### C3：单元测试迁移

- File：`server/tests/unit/command/`、`server/tests/unit/service/` 下相关镜像文件及 `server/tests/unit/service.rs`（修改）
- Current Behavior：覆盖空 key/负值/四模板矩阵等参数归属断言。
- Target Behavior：删除失效的原参数归属测试（含空 key、负 revision、负 compare、四模板矩阵断言，不移交、不重新固定）；保留并新增：缺必需 oneof/字段拒绝、未知 enum 拒绝、Interval end<=start 拒绝、limit 数值不可表示（i64→usize）拒绝、直接原生请求跨资源区间返回 UnrepresentableRange；保留的纯适配测试行为不变；同步迁移本目录镜像中对 `RegionMeta::interval` 三参与 `Config::new` 新签名、`config.node.cluster_id/member_id` 删除的消费（S1/S2 适配）。
- Interface：不适用。

## Preconditions

- TASK-001 完成（api-subset/invariants 已迁移校验职责）；Client 侧校验归 TASK-006，本任务不等待、不验证其实现。

## Postconditions

- P1：服务端不再含 Client 独占的业务参数判断（空 key、负 revision、负 compare、四模板矩阵、独立的负 limit 业务分支；i64→usize 表示转换及其拒绝保留）。
- P2：wire 拒绝（缺字段、end<=start、数值不可表示）与 UnrepresentableRange 完整保留。
- P3：直接原生请求回归用例就位；失效测试移除而非重固定。

## Owns

- command/kv.rs 与 service/kv/convert.rs 的校验收窄及其单元测试（含 `server/tests/unit/service.rs` 的 S1/S2 消费适配）。

## Does Not Own

- cluster/region/epoch/范围门禁（service.rs、router.rs、peer.rs，只读，不得修改）；Client 校验实现（TASK-006）；docs/client.md；`server/tests/server.rs`。

## Invariants

- invariants（迁移后）：执行时门禁（cluster/Region/epoch/范围/CAS compare/读屏障/FutureRevision/admission）不削弱。
- `AGENTS.md`：代码不新增注释。

## Interfaces

- Consumes：`native::RangeRequest`/`native::CasRequest` wire 结构（proto 不变）。
- Produces：收窄后的 `RangeError`；TryFrom 行为变化（拒绝集缩小）。
- C1/C2 Changes：无签名变化；错误变体集与拒绝行为变化如 Change Targets。
- C1/C2 Callers：`server/src/service/kv.rs` 等调用转换与命令构造处——拒绝集缩小为兼容方向，无需修改；测试调用点由 C3 同步。

## Allowed

- 修改 C1～C3 列出文件；错误文案与内部结构由执行者决定。

## Ask First

- 需要修改 service.rs/router.rs/peer.rs 的门禁；发现删除某项判断后存在可达 panic 或未定义写路径（报告具体路径）。

## Forbidden

- 删除或削弱 cluster/region/epoch/范围/CAS compare/读屏障门禁；把 Client 校验逻辑复制到 Rust；为直接原生请求新增业务形状兜底；新增注释；改 proto。

## Verification

- V1：AC-01 → grep：`RangeError` 仅 `UnrepresentableRange`；convert.rs 无 EmptyKey/四模板判断残留。
- V2：AC-02 → C3 测试：缺 oneof、未知 enum、end<=start、limit 数值不可表示均拒绝；负 compare 请求不再被 convert 层拒绝（由后续执行语义处理）。
- V3：AC-03 → C3 测试：跨资源区间（如 `/registry/pods` 到 `/registry/services`）经直接原生 Range 返回 UnrepresentableRange 对应错误；缺 header/context 拒绝不变。
- V4：AC-04 → diff 中删除的测试为原参数归属断言，无等价重固定新增。
- V5：范围 → `jj diff --summary` 仅限 C1～C3 文件。

## Required Evidence

- 修改文件与符号列表；删除测试清单
- 测试符号与覆盖点对照
- Contract deviation，或 `none`
- 与真实代码冲突的上游假设，或 `none`
（2026-10-16 验收：`RangeError` 仅 `UnrepresentableRange`、convert 层空 key/负值/四模板判断删除（V1 grep 无残留）、wire 拒绝与回归用例就位、失效测试移除清单核对无等价重固定。Deviation：C3 所列 `server/tests/unit/command/` 目录在仓库不存在（Contract 起草时的 scout 路径失准），命令层行为由 `tests/unit/service/kv/convert.rs` 与直接原生 service 用例覆盖。`UnrepresentableRange` 信封映射 `InvalidRequest{argument{field:"range"}}` 已转 TASK-007 对齐。删除判断的可达路径核查完成，无 panic/写损坏路径。cargo test 归集成波次。）

## Stop Conditions

- 删除判断后发现可达 panic/写损坏路径（报告具体符号与输入）。
- 必须修改 cluster/epoch/范围门禁才能满足要求。
- scout 符号清单与真实代码不符。
