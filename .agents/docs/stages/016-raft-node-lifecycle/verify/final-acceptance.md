# Stage 16 最终验收记录

**日期**：2026-10-22  
**范围**：TASK-001～TASK-006、Spec AC01～AC10、五份活文档、统一实现审查与最终工作区门禁。  
**结论**：六份 Task Contract 均 COMPLETED；统一 reviewer 最终 AGREE（0.97）；V01～V05 通过。用户已于 2026-10-22 确认 Stage 016 封版。

## V01：残留与架构检索

| 检查 | 结果 |
|---|---|
| `server/**` 检索 `create_peer`、`add_peer`、`GlobalCtx/global_ctx`、`bootstrap::start`、`crate::start`、`Server::serve`、`Server::new` | 零残留 |
| `server/**` 检索 `.raft()`、`fn raft(`、`.raft_group(`、`raft_groups` | 生产零残留；raw 能力仅 `RaftGroup::raft_for_test()`，且经 `NodeStorage::registered_raft_group_for_test → Peer::raft_group_for_test` 的 `cfg(test)` 访问链 |
| `server/src/peer.rs` 与 `server/src/peer/` | 无 `crate::node` 依赖 |
| `server/src` 与 `server/Cargo.toml` | 无 anyhow 直接引用；`Cargo.lock` 已删除 server→anyhow 边（第三方 proto/prost 构建传递边不属于 server 直接依赖） |
| `server/src/lib.rs` | 仅导出 `Config`、`CONFIG_FILE`、`ConfigLoadError`、`Server`、`BindError`、`RunError` |
| `server/src/peer/execution.rs` | 无裸 `tokio::spawn`；四类数据任务经 TaskSet |

## V02：行为回归

最终 `cargo test --locked -p server`：204 passed / 0 failed（4 suites）。关键覆盖包括：

- context 描述校验、PeerNode serde、心跳 DTO；
- TaskSet 空集唤醒、单消费者、父子登记、稳定归零、panic 恢复；
- Router stage/register、PlanMismatch、启动失败留驻 stage、stop/finish_stop；
- Peer Initialize/Join、stop 豁免 Stopped、close 接纳线性化、已 admission 工作真实结清；
- Server bind 冲突、动态端口、正常 shutdown、启动失败统一收尾、PeerServer transport/cancel、TaskSet监督、心跳健康；
- 真实复制、快照传输/恢复、断点续传、多节点并发 run；
- 同一持久目录重启：Initialize 首启、Join 重启、恢复 watermark 与旧数据后继续写入。

## V03：工作区门禁

2026-10-22 在最终代码上执行：

```text
cargo +nightly fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked -p server
cargo test --locked --workspace
```

结果：

- fmt：通过；
- clippy：通过，0 warnings；
- server：204 passed / 0 failed；
- workspace：375 passed / 0 failed（13 suites）。

scheduler 格式收口仅包含 rustfmt 差异；对比格式化前后非空白 token 多重集一致，scheduler 151 项测试通过。

## V04：活文档与索引
本轮变更集（Stage 16 全部 Markdown、五份活文档与 `stages/INDEX.md`，共 22 个文件）相对链接与代码块平衡检查通过；历史 Stage 中由 ignore 规则/既缺文件造成的旧链接缺口不属于本轮变更，未修改。

已同步并核查：

- `architecture/overview.md`
- `architecture/module-boundaries.md`
- `architecture/request-flow.md`
- `conventions/error-handling.md`
- `domain/openraft.md`

核查结果：

- 五份文档与 ADR-061/Spec/不变量无冲突叙述；
- 无 `stages/`、Stage 编号、ADR 编号或 TASK 编号引用；
- 本轮变更集相对链接与代码块平衡检查通过；历史 Stage 的既有缺口不在本轮处理范围。
- `stages/INDEX.md` 与 Stage 016 状态一致；
- 恢复语义统一为“同一 Store 保留 data_dir/snap_dir 时恢复持久 Raft 状态与快照；节点重入/滚动升级不在范围”。

## V05：Spec AC 覆盖

| AC | 证据 |
|---|---|
| AC01 NodeContext 边界 | `server/src/context.rs` 拥有 NodeContext/StoreMeta/RegionMeta/PeerNode与校验；`context.rs` 测试通过；peer 生产代码无 node 依赖 |
| AC02 Router 单表 | `node/router.rs` 唯一 `PeerState { peer, ready }`；`node.rs` 无 raft_groups/create_peer/add_peer；router 与 node 测试覆盖 stage/register/epoch/重复登记 |
| AC03 Server 与 bootstrap | `Server::bind/run`、`bootstrap::assemble/bootstrap_node`、`region_has_state` 启动计划；bind、动态端口、Initialize/Join 与持久重启测试通过 |
| AC04 NodeStorage start/stop | `NodeStorage::{start,stop,finish_stop}`；PlanMismatch、部分启动失败、stop 后 Unavailable、finish_stop 后未登记测试通过 |
| AC05 Peer 生命周期 | `Peer::{new,start(mode,deadline),close,stop}`；mode 参数化、停止原因、close/admission 测试通过；PeerStartMode 不是长期字段 |
| AC06 身份门禁 | 构造/stage/register 三阶段测试覆盖静态描述、本地身份、Store归属与实际完整 membership |
| AC07 执行与任务语义 | TaskSet 单测覆盖空集唤醒、单消费者、父子登记、归零、panic；Peer close 门禁测试覆盖 Waiting→Admitting 与 RevisionReject 重入；既有读写/取消/RevisionReject回归通过 |
| AC08 停止、健康与错误 | `finalize_stop` 顺序测试、PeerServer transport/cancel、RunError Cleanup primary/cleanup 来源链、心跳组健康与统一停止测试通过；库内无 anyhow |
| AC09 能力出口 | crate 根六符号；生产 raw getter 删除；server::raft 经 NodeStorage 复制入口；测试 raw 仅 cfg(test) 链 |
| AC10 范围与最终验证 | V01～V03 通过；无新增依赖/兼容 shim/生产测试钩子/注释；未做注入、mock、模拟集群或冒烟 |

## 审查链

- Contract 批次 A：AGREE（0.98）
- Contract 批次 B：AGREE（0.97）
- 统一实现初审：REQUEST_CHANGES（0.99）
- 修复后复审：REQUEST_CHANGES（0.96）
- 最终统一复核：AGREE（0.97）

记录见 [统一实现审查](./review-unified-implementation.md)。
