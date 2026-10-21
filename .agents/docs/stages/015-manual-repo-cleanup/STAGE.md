# Stage 015：手工清理代码仓库（用户主刀，LLM 辅助）

**类型**：refactor
**日期**：2026-10-19 — 2026-10-21
**状态**：done
**决策者**：项目用户

**前序授权**：用户于 2026-10-19 要求创建 Stage 骨架。本轮清理由用户手工执行（古法），LLM 仅做辅助：修复连锁报错、执行验证、同步文档，不代刀实现。

**范围修订（2026-10-19）**：用户将 native 通告地址合同从 URL 收敛为规范地址的重构纳入本轮；仍延续用户主刀模式，LLM 提供缺陷证据与手术单（`./design/url-to-address.md`），不代刀。

**范围修订（2026-10-21）**：用户将 Raft 私有 wire 契约与快照头部归属收口纳入本轮；目标行为、任务分解与验收见 [Spec](./spec/raft-wire-snapshot-ownership.md)，决策见 [ADR-059](./docs/adr/ADR-059-raft-wire-and-snapshot-format-ownership.md)。

**范围修订（2026-10-21）**：用户将 Scheduler 架构审查修复纳入本轮，范围限定 `scheduler/`（裁定记录见 [ADR-060](./docs/adr/ADR-060-scheduler-lifecycle-termination-and-domain-ownership.md)）。本批次由用户指令授权 agent 实施（区别于本轮其余"用户主刀"模式）：生命周期终止信号、拓扑规则归属、无收益状态删除；目标行为与验收见 [Spec](./spec/scheduler-lifecycle-and-domain-cleanup.md)。server 侧功能性更改已实施又按同一裁定撤销，遗留缺口登记于该 Spec §7。

**记录模式**：本轮 Stage 由用户而非 agent 完成并主导，因此采用先改后记录模式——代码变更先行落地，ADR 与 Stage 文档事后补记已发生的决策及其理由；ADR-055 即该模式下的补记产物。

## MISSION（本轮目标）

- 目标：按[对抗性架构审查报告](../../../../architecture-review-2026-10-19.md)清除死码与虚假抽象，收敛 lint 抑制；并将 native 通告地址合同从 URL 形态收敛为规范地址（`host:port`），仅在拨号点合成 `http://` 前缀，依据见[URL→规范地址手术单](./design/url-to-address.md)。
- 用户：代码库维护者（主刀）；LLM 为辅助执行方。
- 成功标准：`cargo clippy --workspace --all-targets -- -D warnings` 全绿；`allow(dead_code)` / `allow(unused_imports)` 清零或收敛为经用户批准的条目；Rust 全量测试通过；etcd 兼容面（api-subset）合同不变；native 通告地址合同完成 URL→规范地址迁移，持久化记录与 Raft snapshot 内嵌格式同步更换。
- 约束：用户手工编辑，LLM 只修复连锁报错、验证、审查与文档同步；代码不新增注释；迁移代码原样保留已有注释。
- 不做：新功能与 api-subset（etcd 兼容面）变更；URL→地址重构已由用户修订纳入，边界以手术单为准；靶点 5（Bootstrap 校验下沉）与靶点 6（错误构造器收敛）等行为性重构，除非用户修订纳入。

## 应然文档（我们计划怎么做）

| 文档 | 来源技能 | 说明 |
|---|---|---|
| [对抗性架构审查报告](../../../../architecture-review-2026-10-19.md) | grilling | 靶点清单、证据与手术优先级（P0/P1/P2） |
| [URL→规范地址手术单](./design/url-to-address.md) | grilling | URL 形态缺陷证据、目标地址合同与分层修改建议（用户主刀依据） |
| [Spec：Raft wire 与快照头部归属](./spec/raft-wire-snapshot-ownership.md) | spec-driven-development | 问题 2、3 的目标行为、任务分解与验收 |
| [Spec：Scheduler 生命周期与领域归属清理](./spec/scheduler-lifecycle-and-domain-cleanup.md) | spec-driven-development | 审查修复批次的目标行为、文件级变更与验收（已实施） |

## ADR（实现前决策，必填）

| ADR | 状态 | 决策内容 | 适用任务／修订 |
|---|---|---|---|
| [ADR-055](./docs/adr/ADR-055-mvcc-state-layer-collapse.md) | 已接受（用户主刀实施后补记） | MVCC 执行层直持后端、删除 State 透传层与 MvccSnapshotView、契约测试与断言清理；三后端候选保留待 benchmark 裁定 | 全部任务 |
| [ADR-056](./docs/adr/ADR-056-advertise-address-contract.md) | 已接受（用户主刀实施后补记） | 通告地址合同从 URL 收敛为 IPv4 规范地址 `CanonicalAddress(SocketAddrV4)`；删除 url crate 与 `UrlError` 噪音变体；`http://` 仅在拨号点合成；持久化格式更换、旧数据 fail-fast；域名/IPv6 阶段性出局 | 全部任务 |
| [ADR-057](./docs/adr/ADR-057-log-store-boundary-and-layout.md) | 已接受（用户主刀实施后补记） | 删除 LogStore 防御性键边界助手（u64::MAX 哨兵交由 fail-fast）、模块布局重排、truncate/purge 闭包展开、退役 log-store 白盒单测与 `#[path]` include | 全部任务 |
| [ADR-058](./docs/adr/ADR-058-snapshot-store-lifecycle-and-validation.md) | 已接受（用户主刀实施后补记） | 快照拆分 format/file/store/builder；SnapshotManager per-Region 注册表并由 Node 注入；persist/commit 收拢持久化与接纳；补齐启动惰性恢复；payload CRC32 + fs-err；get_snapshot_builder 同步物化；LogStore 解码尾随字节改断言 | 全部任务 |
| [ADR-059](./docs/adr/ADR-059-raft-wire-and-snapshot-format-ownership.md) | 已接受（2026-10-21，实施前） | Raft 数据面 payload 归 `raft::wire`（typed functions、私有 codec、`WireError`）；快照头部读取归 `snapshot::format`；不改协议、文件格式或错误语义 | T2.1、T2.2、T3.1–T3.3（已实施：工作副本含 `raft/wire.rs`、`tests/unit/raft/wire.rs` 与 `format::read_meta`） |
| [ADR-060](./docs/adr/ADR-060-scheduler-lifecycle-termination-and-domain-ownership.md) | 已接受（2026-10-21，实施后补记） | 单一终止信号（`close()` 复用 FatalState watch，正常关闭与 fatal 均收束长流，硬提交不取消）；`reserve()` 设 SO_REUSEADDR；bootstrap 拓扑规则唯一归属 `topology.rs` 并证明绑定 `IssuedPeer`；删 ID 窗口/无消费者运行态/`PersistedBootstrapV1`/文件级 `allow(dead_code)`；范围限定 scheduler（用户裁定） | 审查修复批次（已实施） |

## 实现计划

| 文档 | 来源技能 | 说明 |
|---|---|---|
| [Plan（Spec §5 任务分解）](./spec/raft-wire-snapshot-ownership.md#5-任务分解) | planning-and-task-breakdown | 本轮 T2/T3 执行安排；未单独落盘 `./tasks/plan.md` |
| Task（TODO，待落盘 `./tasks/todo.md`） | planning-and-task-breakdown | 任务列表 |

## Task Contracts（委派执行边界）

| Task | Contract | 状态 | Deviation / Evidence |
|---|---|---|---|

本轮用户主刀、无 sub agent 委派计划；如后续出现委派再补契约行。

## 实然文档（我们实际做成了什么样）

| 文档 | 来源技能 | 说明 |
|---|---|---|
| [ADR-055～058](./docs/adr/)（补记） | documentation-and-adrs | MVCC 层坍缩、通告地址合同迁移、LogStore 边界与布局、快照模块拆分与生命周期收口——四项用户主刀重构的决策与后果 |
| [ADR-059](./docs/adr/ADR-059-raft-wire-and-snapshot-format-ownership.md) | documentation-and-adrs | Raft wire 与快照头部契约归属（已实施） |
| [ADR-060](./docs/adr/ADR-060-scheduler-lifecycle-termination-and-domain-ownership.md)（补记） | documentation-and-adrs | Scheduler 终止信号、拓扑归属、无收益状态删除与范围裁定（agent 实施批次） |
| [Spec：Scheduler 生命周期与领域归属清理](./spec/scheduler-lifecycle-and-domain-cleanup.md) | spec-driven-development | 审查修复批次的目标行为、验收与真实证据（AC01–AC07 全通过） |
| [Spec：Raft wire 与快照头部归属](./spec/raft-wire-snapshot-ownership.md) | spec-driven-development | wire/快照契约归属的目标行为与验收（已实施） |
| [review/ 审查与基线文档](./review/)（4 篇） | grilling / 统计 | cloc 基线、客户端-服务端架构审计与 Raft 模块评审输入 |

## 应然 vs 实然差异

| 差异类型 | 原始基线 | 实际结果 | 原因 | 批准依据／当前有效来源 | 后续事项 |
|---|---|---|---|---|---|
| 临时例外（记录模式） | MISSION 约束"LLM 只辅助不代刀" | Scheduler 审查修复批次由 agent 实施，并按用户裁定撤销 server 侧越界部分 | 用户 2026-10-21 显式指令实施，随后裁定范围限 scheduler | 本文件 2026-10-21 范围修订段；[ADR-060](./docs/adr/ADR-060-scheduler-lifecycle-termination-and-domain-ownership.md) | 无（例外随批次结束终止） |
| 计划偏离（封版连锁修复） | clippy 门禁未跑，死码/lint 残留 4 处 | 删除 `server/src/scheduler.rs` 未使用 `get_store` 及其仅存测试断言、`snapshot/store.rs` 两处 clippy 机械修复、`scheduler/tests` 遗留 `config_with_port` helper | 封版门禁要求 clippy 全绿，残留项均属本 Stage 死码清理使命 | 用户授权封版（2026-10-21）＋MISSION 成功标准 | 无 |
| 遗留（范围外） | 审查 P1#2：Store 保留目录重启遭 `AddressOccupied` 砖死；reviewer 两项 server 侧发现 | 保持现状并登记 | 用户裁定本轮限 scheduler | [Spec §7](./spec/scheduler-lifecycle-and-domain-cleanup.md) | server 侧后续批次修复（identity 阶段区分、peer 端点稳定） |
| 文档残留 | Stage 引用 `architecture-review-2026-10-19.md`、`design/url-to-address.md` 共 4 条链接 | 链接失效，维持登记 | 目标文件未在仓库落盘 | 本表（2026-10-21 静态检查） | 用户决定补盘或改引用 |

## 验证结果

| 检查项 | 状态 | 证据 |
|---|---|---|
| clippy `-D warnings` 全绿 | 通过（2026-10-21） | `cargo clippy --workspace --all-targets -- -D warnings` 零输出；为达门禁删除 `get_store` 死码及残留 lint（见差异表） |
| 全量测试通过 | 通过（2026-10-21） | `cargo test --locked --workspace` 全绿：scheduler 151 unit＋18 集成、server 168 unit＋11 集成、其余 crate 通过 |
| 对外合同不变 | 通过（2026-10-21） | `protos/` 无 diff；信封错误编码与 gRPC 状态映射保持；etcd 兼容面（api-subset）未触碰 |
| native 通告地址合同迁移（URL→规范地址） | 通过 | 用户主刀实施（ADR-056）；本轮以全量测试与 clippy 通过作为回归证据，持久化格式更换的逐项断言见既有测试 |
| 文档链接与索引检查（ADR-059/060、两份 Spec） | 新增链接全部有效；Stage 原有 4 条失效链接维持登记（见差异表） | 2026-10-21 静态检查 |

## 学习摘要

- 下次这样做：范围收缩裁定发生后，先同步计划文档与 ADR/SPEC 再动代码，避免实施-撤销-补记的长往返；封版前先跑 clippy 门禁再填验证表。
- 下次别这样做：不要在审计报告范围之外自行扩大修复到相邻模块，即便技术上同根——范围由用户裁定并留痕。

## 关联

- 上一轮 Stage：[014-multi-node-raft-snapshot](../014-multi-node-raft-snapshot/STAGE.md)
- 下一轮计划：待定
