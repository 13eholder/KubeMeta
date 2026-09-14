# Task Contract：Peer actor 化与 Router 邮箱管道

## Status

COMPLETED

## Task

- ID：actor-pipeline
- Result：Peer 改为 actor（run 循环 + 邮箱 + oneshot 回执）；Router 改为 `RwLock<HashMap<u64, PeerState>>` + Proposal 投递并承载生命周期；NodeStorage 收敛为 GlobalCtx + Router；Service 接入 CommandMeta 并全线 async。

## Authority Sources

- Spec：`.agents/docs/stages/004-openraft-integration/spec/peer-actor-pipeline.md`（冻结接口、语义不变量、测试要求）。
- ADR-016：邮箱模型、锁纪律、消息分级、生命周期映射；ADR-014（矫正后）：生命周期归 Router；ADR-013 §3：Peer 校验本组归属。

## Preconditions

- 并行任务 command-meta 在 `command.rs`/`convert.rs` 提供冻结符号：`CommandMeta`、`PeerCommand`、`PeerOutcome`、`EXPLICIT_ROUTING_METADATA`、`command_meta`、`txn_command_meta`（签名见 spec）。允许依签名编写，禁止编译验证。
- 现有 `Peer`：`Mutex<Option<MvccStateMachine>>` + `MvccReader`；`txn` 锁内 `apply_txn`，`range` 经 reader 快照 + FutureRevision 检查。
- `server/tests/server.rs`、`server/tests/config.rs` 不属于本任务且必须零改动通过。

## Postconditions

- spec「冻结接口」中 node.rs/peer.rs 的形状逐字一致；`PeerError` 新增 `RegionMismatch`，kv.rs `peer_status` 将其映射 `Status::internal`。
- Router 承载生命周期：begin_shutdown 摘除全部 PeerState、drop cmd_sender、`outbound_rx.close()`；shutdown await 全部 JoinHandle（JoinError → Unavailable）；重复 shutdown 返回 Ok。
- Peer::run 串行消费 Proposal；执行前校验 `route.region_id == 自身 region_id`（不等 → RegionMismatch）；回执发送失败静默丢弃；退出时显式 drop ctx。
- kv.rs 处理器：`command_meta`/`txn_command_meta` → 转换 → `node.*(meta, command).await`；`EXPLICIT_ROUTING_METADATA` 与两个 reject 函数从 kv.rs 删除。
- server.rs：`node.shutdown().await`；其测试适配 async 与 `CommandMeta::default()`。

## Owns

- `server/src/peer.rs`、`server/src/router.rs`、`server/src/node.rs`、`server/src/server.rs`、`server/src/service/kv.rs`

## Does Not Own

- `command.rs`、`convert.rs`（command-meta 任务）；`mvcc/`；proto；`server/tests/**`；`Cargo.*`；`server/config/**`；文档。

## Invariants

- 锁纪律：peers map 锁内只查表 + clone sender，放锁后再 send/await；锁中毒 fail-closed 映射 Unavailable（begin_shutdown 按现状恢复后继续排空）。
- `PeerMessage` 为无变体枚举（当前不存在 Peer 间消息）；Router 持 `outbound_rx`（begin_shutdown 时 close），不 spawn dispatch 任务。
- `PROPOSAL_MAILBOX_CAPACITY = 128` 常量集中在 router.rs。
- NodeStorage::new 创建出站 channel → `Arc<GlobalCtx>` → `Router::new(outbound_rx, ctx)`，Router 创建唯一 Peer（region_id 0）并 spawn run；NodeStorage 不再持有 Arc<Peer>。
- 死代码纪律：若 GlobalCtx 相关字段触发 dead_code，仅允许字段级 `#[allow(dead_code)]` 并注明「首个消费者随 raft 轮次落地」；优先用真实读写消除（如 run 退出 drop ctx、begin_shutdown close outbound_rx）。

## Interfaces

- Consumes：command-meta 冻结符号；mvcc 的 `MvccStateMachine`/`MvccReader`；tokio mpsc/oneshot、std RwLock/Mutex。
- Produces：spec 冻结的 node.rs/peer.rs 公共形状；KvStore 对外行为不变。

## Allowed

- 完整重写 Owns 五个文件的内部实现与各自单元测试，遵守 spec 测试要求：router.rs 新增 proposal 往返/关闭拒绝/关闭排空/并发 proposals 四个 `#[tokio::test]`；peer.rs 保留执行核心同步测试（CAS 冲突等）并新增 region 不匹配用例；kv.rs/server.rs 测试仅做 async 适配。
- 测试命名 `test_<场景>_<行为>`。

## Ask First

- 认为需要改动 tests/、command.rs/convert.rs、proto 或依赖清单；冻结签名无法覆盖真实需求。

## Forbidden

- 运行构建、测试、lint、格式化、代码生成命令。
- 编辑 Owns 之外的文件；改动 KV/Txn 业务语义、revision 行为、错误消息文本；新增依赖。
- 引入 raft、dispatch 循环、多 Region、超时机制或任何占位业务行为。

## Verification

- Main 统一执行 fmt --check、build --all-targets、test --workspace、clippy -D warnings 与真实二进制 smoke。
- Main 核对 tests/server.rs 与 tests/config.rs 零改动；NodeStorage 不再持有 Peer；锁内无 send/await。

## Required Evidence

- 修改文件列表：`server/src/peer.rs`、`server/src/router.rs`、`server/src/node.rs`、`server/src/server.rs`、`server/src/service/kv.rs`。
- 测试映射：旧并发写/关闭/排空用例迁移到 router 层四个 tokio 测试，CAS 核心保留为 peer 同步测试，Mutex 中毒用例删除（actor 无真实触发手段，fail-closed 由 shutdown 覆盖）。
- Contract deviation：PeerError 保持 `pub`（spec 片段误写 pub(crate)），公开 ServerError::PeerUnavailable 的 #[source] 需要；Main 采纳并修正规格。
- 与真实代码冲突的上游假设：none。
- Main 统一验收：fmt/build/test（52 项）/clippy 全过；真实二进制 smoke 监听 127.0.0.1:2379、TCP 成功、SIGINT 退出 0；tests/server.rs 与 tests/config.rs 零改动。

## Stop Conditions

- command-meta 冻结签名与真实需求冲突；现有测试需要行为级改动才能通过；需要编辑 Owns 之外文件。
