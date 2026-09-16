# Task Contract：adr027-integration

## Status

COMPLETED

## Task

- ID：adr027-integration
- Result：统一验收 ADR-027 全部实现，更新当前 Stage 文档与证据，清理临时产物。

## Authority Sources

- Repository policy：仓库 AGENTS 测试、文档、分工规范。
- ADR：`../docs/adr/ADR-027-error-mvcc-boundary-convergence.md`。
- Spec：`../spec/error-mvcc-boundary-convergence.md` 全文。
- Depends on：前五个 ADR-027 Task 均 COMPLETED。

## Preconditions

- 所有实现 Task 已提交 Required Evidence，deviation/冲突明确。
- 共享接口按依赖顺序落盘，无并发编辑。
- 本任务开始前不接受仅凭“测试通过”宣称架构合规。

## Postconditions

- Spec 成功标准逐条有行为与架构证据。
- fmt/check/server tests/strict clippy/真实进程 smoke 全部通过。
- ADR/Spec/Plan/Todo/Contract/Stage/Verify 状态一致；临时目录/脚本清理。
- 未实现 snapshot/network/multi-region/recovery 不被误报为完成。

## Owns

- `.agents/docs/stages/004-openraft-integration/STAGE.md`
- `../tasks/plan.md`、`../tasks/todo.md`
- 六份 ADR-027 Contract 的状态/Evidence
- 当前 Spec/ADR 的实现状态补记
- `../verify/` 下 ADR-027 验收记录（若创建，中文命名内容、英文文件名）
- 统一验证和真实 smoke；不拥有新的业务实现

## Does Not Own

- 实现文件的新增功能或架构修复；proto；已封版 Stage；提交创建。

## Invariants

- Contract 状态只有证据齐全后才由 READY→COMPLETED。
- deviation 同步 Contract 与 Stage 差异表；历史验收不改写为新证据。
- 测试数量不是验收目标，行为与依赖方向同时满足才完成。

## Interfaces

- Consumes：五个实现 Task 的 Required Evidence 与最终工作区。
- Produces：统一验证结果、状态同步、清理完成的可审阅工作区。

## Allowed

- 修复纯集成编译错误、import/format 和文档状态；若涉及行为或所有权必须回到原 Task Contract。
- 运行 Spec 全部门禁和独立临时 cwd 的真实二进制 smoke。

## Ask First

- 任一实现 Task 需要非 none deviation；验证暴露新架构问题；需要改 proto/依赖/磁盘格式/公开行为。

## Forbidden

- 用缩小测试范围掩盖失败；把历史命令结果写成本次证据；改已封版 Stage。
- 自动提交；保留 throwaway 脚本/临时目录；把未实现能力标记完成。

## Verification

```sh
cargo fmt --all -- --check
cargo check --workspace --all-targets
cargo test -p server
cargo clippy -p server --all-targets -- -D warnings
```

- smoke：临时 cwd/config、端口 0、TCP、真实 Txn/Range、SIGINT 0、RocksDB 产物、空 snapshot。
- 错误 smoke：端口占用无副作用；路径重叠拒绝；请求结果确定性映射。
- 架构检查：raft 无 State/Backend；node 无 RocksDb/rust_rocksdb；领域签名无 anyhow；请求签名无 ServerError。

- 统一门禁（2026-09-16，工作区实测）：`cargo fmt --all -- --check` 通过（stable 对既有 nightly-only 配置项仍告警，与历次验收一致）；`cargo check --workspace --all-targets` 通过；`cargo test -p server` 53 单元 + 5 集成通过；`cargo clippy -p server --all-targets -- -D warnings` 通过。
- 真实二进制 smoke：临时 cwd + `server/config/config.toml`、端口 0 → 监听 127.0.0.1:59253、TCP 连接成功、SIGINT 退出 0；data 目录含 `000004.log CURRENT IDENTITY LOCK LOG MANIFEST-000005 OPTIONS-000007`，snapshots 目录为空。Txn/Range 真实共识路径由集成测试 `test_server_txn_range` 等 5 项覆盖（真实 gRPC + Raft）。
- 错误 smoke：端口占用 → exit 101、data/snap 不存在、诊断 `io failure: bind server listener: Address already in use`；路径重叠 → exit 101、data 不存在、诊断 `invalid argument: data directory and snapshot directory must not overlap`；缺配置 → exit 101、anyhow 链保留 io 原始错误。
- 架构检查（grep 全量复核）：raft 无 State/Backend/LATEST_REVISION 引用；node/raft 根/service/peer/router/tests 无 RocksDb/rust_rocksdb；anyhow 仅 bin/node/server；请求签名无 ServerError；mvcc 只导出 MvccStateMachine/MvccView；ServerError 无 Peer 变体；MVCC 无 ArcSwap。
- 修改文件汇总：`server/src/{lib,mvcc,mvcc/view,mvcc/state_machine,raft,raft/rocksdb,raft/log_store,raft/state_machine,peer,router,node,server,bin/server,service,service/kv}.rs`、`server/Cargo.toml`、`server/tests/server.rs`、`Cargo.lock`（依赖解析）。
- 文档状态：六份 Contract COMPLETED；ADR-027 置为已实现；ADR-014/016/021/023/026 状态节补记取代关系；STAGE/todo/verify 同步；[验收记录](../verify/error-boundary-convergence.md)。
- deviation 或 none：见各实现 Contract（mvcc 泛型默认参数、write_entries 测试可达性、RwLock 中毒语义、ConfigError pub）。
- 上游冲突或 none：bincode 2.0.1 错误类型形状（见 shared-storage-boundary）。
- 清理结果：无临时脚本/目录残留（smoke 临时目录已删除；无新增 throwaway 文件）。

## Stop Conditions

- 任一前置 Task 未完成；测试失败需要行为变更；架构检查不满足；发现新数据一致性或错误确定性缺陷。
