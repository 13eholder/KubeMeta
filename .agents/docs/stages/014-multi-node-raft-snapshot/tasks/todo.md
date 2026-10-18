# 多节点 Raft 与快照任务

**版本**：修订 1
**状态**：ADR/Spec/Contract 均已通过审查；全部任务未执行，等待用户批准实施。实施任务由主 agent 分派 `task` sub agent，文档更改只由主 agent 执行。

阶段 AC01～AC20 的完整定义保留在 [Spec](../spec/multi-node-raft-snapshot.md)。以下 TASK-NNN/AC-NN 是任务内稳定编号，跨文档使用稳定引用。Task 目标与验收在此维护，精确变更对象、签名和写权限由对应 Task Contract 维护。

## TASK-001

**目标**：在实现前迁移已批准的不变量、依赖白名单与错误模式正本，使后续代码任务有一致的规范依据。

**验收条件**：
- [ ] AC-01：`invariants.md` 写明 N Store/N voter、单全范围 Region、peer listener listen 先于 Raft 实例创建/入站登记、Raft 实例先于 `Peer::start` 入站、快照与 NotLeader 的目标语义；保留 fresh-start 与无节点重入约束。
- [ ] AC-02：`module-boundaries.md` 新增并限定 `raft → proto/tonic` 数据面边与 `server → raft` 入站边；禁止清单同步改写，raft 不依赖 SchedulerClient/node/service。
- [ ] AC-03：`error-handling.md` 区分 NotLeader、PayloadTooLarge、Fatal 远端错误、快照安装失败与普通不可用；不把未知写误归 NotApplied。
- [ ] AC-04：三份活文档自包含，不引用 stages 路径/Stage 编号/ADR 编号；相对链接存在。

**依赖**：ADR-054、Spec 与接口输入经 reviewer 审查并获用户批准。
**验证/Contract**：Contract READY；阶段映射 AC20。
**可能涉及的文件**：`.agents/docs/architecture/invariants.md`、`.agents/docs/architecture/module-boundaries.md`、`.agents/docs/conventions/error-handling.md`。
**估算范围**：S。

## TASK-002

**目标**：把 Scheduler Bootstrap 持久化从单 peer 改为带 peer 列表的 V2，并保持恢复/硬状态语义。

**验收条件**：
- [ ] AC-01：新增 `PersistedBootstrapV2` 与独立 key；旧 V1 key 被明确识别为不兼容并拒绝启动，不静默忽略或猜成 V2。
- [ ] AC-02：N peer 记录可编码/解码并由 `MetaStore::open` 完整恢复；校验 peer_id/store_id 唯一、已注册、有效 ID `< issued_end`（等值拒绝）、范围/epoch 固定值。`Metadata::open` 的端到端恢复验收在 TASK-003 完成后随 Scheduler 集成批次执行。
- [ ] AC-03：`commit_bootstrap` 只写 V2；N=1/N=3 往返与损坏/重复/越界用例通过。
- [ ] AC-04：数据库 I/O/Join 失败保留来源并进入既有 fatal 收束；不新增普通耗尽错误或状态回滚。

**依赖**：TASK-001。
**验证/Contract**：Contract READY；阶段映射 AC03、AC18。
**可能涉及的文件**：`scheduler/src/meta_store.rs`、`scheduler/src/model.rs`、`scheduler/tests/unit/meta_store.rs`、`scheduler/tests/unit/metadata.rs`。
**估算范围**：M。

## TASK-003

**目标**：让 Scheduler 的 Bootstrap/GetRegion/RegionHeartbeat 服务路径支持完整 N peer，并保持既有 13 个 RPC（11 unary + 2 streaming）与 ID allocator 行为。

**验收条件**：
- [ ] AC-01：`decode_bootstrap` 接受 1..=N peers，按 peer_id 升序规范化；调用方 store 在 peers 内；对每个 peer 调用 `Allocator::require_issued`（有效 ID `< issued_end`）。
- [ ] AC-02：`plan_bootstrap` 只消费 proof 并检查 claim（不直接读取 Allocator）；`publish_bootstrap` 一次 claim region 与全部 peer；重复 Bootstrap 不覆盖。
- [ ] AC-03：`Metadata::open` 完整恢复 N peer 记录；`GetRegion`/`GetRegionById` 返回完整 peers；`AlreadyBootstrapped` 后客户端可经 GetRegion 恢复；响应 envelope 保持。
- [ ] AC-04：`region_heartbeat` 对 peers 做集合/规范化比较，校验 leader 在 peers、progress 属于 peers、term/watermark 合法。
- [ ] AC-05：PutStore/AllocId/StoreHeartbeat/其他 RPC 行为不变；Scheduler 集成批次（TASK-002 + TASK-003）统一验收，`cargo test -p scheduler` 全绿。

**依赖**：TASK-002。
**验证/Contract**：Contract READY；阶段映射 AC01、AC02、AC18。
**可能涉及的文件**：`scheduler/src/metadata.rs`、`scheduler/src/service.rs`、`scheduler/tests/unit/service.rs`、`scheduler/tests/scheduler.rs`。
**估算范围**：M。

## TASK-004

**目标**：新增 peer listener 与集群拓扑配置，在任何 Scheduler 副作用前 bind client/peer 两个 socket，并正确通告 peer_url。

**验收条件**：
- [ ] AC-01：`NetworkConfig` 新增 `peer_listen_address`；`Config` 新增 `ClusterConfig { replicas, bootstrap }`；保留 `Config::new` 单节点签名，新增多节点构造入口并迁移需要的测试/生产装配。
- [ ] AC-02：client 与 peer socket 在 Scheduler 发现/分配/PutStore 前 bind；peer_url 端口 0 按实际绑定端口推导，非法组合具名拒绝。
- [ ] AC-03：`BootstrapError` 新增 BindPeer/ListenPeer/Topology 等具名变体并保留来源；peer server 运行期错误由 Server 监督收束。
- [ ] AC-04：单节点 `replicas=1` 配置与现有测试装配回归；不提前 listen。
- [ ] AC-05：`network_violation` 保留 http scheme/URL 检查，移除对 peer_url 端口 0 的一律拒绝。

**依赖**：TASK-001。
**验证/Contract**：Contract READY；阶段映射 AC04、AC01。
**可能涉及的文件**：`server/src/config.rs`、`server/src/bootstrap.rs`、`server/tests/unit/config.rs`、`server/tests/unit/bootstrap.rs`、`server/config/config.toml`。
**估算范围**：S。

## TASK-005

**目标**：完成 Scheduler 拓扑发现、N peer Bootstrap 与 StoreMeta 成员装配，使每个节点得到一致的 PeerNode 映射。

**验收条件**：
- [ ] AC-01：bootstrap 节点等待恰好 N 个 Store；缺少/超出具名失败；一次分配 1 region + N peer；按 store_id 升序配对；Bootstrap peers 按 peer_id 升序。
- [ ] AC-02：非 bootstrap 节点轮询 GetRegion 找到本地 peer，并用 GetAllStores 构造完整 PeerNode 映射；找不到自己即失败。
- [ ] AC-03：`AlreadyBootstrapped` 时用 GetRegion 校验 store 集合与 range/epoch；匹配则采纳既有 peer 映射，不匹配具名失败且不覆盖。
- [ ] AC-04：在 `server/src/raft.rs` 定义 `pub struct PeerNode` 并在 `server/src/lib.rs` re-export；`RegionMeta` 保存完整 peers；`StoreMeta::add_region` 校验本地 peer、peer_id/store_id 唯一；单 peer 测试仍可用。
- [ ] AC-05：bootstrap 与 join 节点构造的 `StoreMeta`/PeerNode 映射一致；Scheduler 记录与本地描述一致。
- [ ] AC-06：`PeerNode` 可 serde 往返且字段保持 `pub(crate)`；不引入 node→scheduler DTO 依赖。

**依赖**：TASK-003、TASK-004。
**验证/Contract**：Contract READY；阶段映射 AC01、AC02、AC06。
**可能涉及的文件**：`server/src/raft.rs`（仅 PeerNode 定义）、`server/src/lib.rs`、`server/src/bootstrap.rs`、`server/src/scheduler.rs`、`server/src/node/global_ctx.rs`、`server/src/node.rs`、`server/tests/unit/bootstrap.rs`。
**估算范围**：M。

## TASK-006

**目标**：新增 `kubemeta.Raft` wire 与出站网络适配，冻结 PeerNode/TypeConfig/错误映射。

**验收条件**：
- [ ] AC-01：新增 `protos/kubemeta/raft.proto`，生成 Rust Raft 服务/客户端；Go 生成列表不加入。
- [ ] AC-02：`PeerNode { store_id, peer_url }` 成为 `TypeConfig::Node`；`NetworkFactory` 携带 cluster/region/self；`create_raft` 签名迁移全部调用方。
- [ ] AC-03：vote/append 响应编码 `Fatal<u64>` 并在客户端重建 `RaftError::Fatal`；install_snapshot 编码完整 `RaftError<InstallSnapshotError>`。
- [ ] AC-04：Unreachable/Timeout/Network/PayloadTooLarge 映射正确；append 超限带 entries hint；每次 RPC 使用 hard TTL。
- [ ] AC-05：出站 client 显式设置 tonic 消息上限；快照 chunk 1 MiB、`max_payload_entries = 64`、16 MiB 消息上限、`install_snapshot_timeout = 30 s` 生效；超限检查含 prost 信封开销。
- [ ] AC-06：真实 tonic 往返测试覆盖三个 RPC 与远端错误。

**依赖**：TASK-005。
**验证/Contract**：Contract READY；阶段映射 AC06、AC07、AC08。
**可能涉及的文件**：`protos/kubemeta/raft.proto`、`crates/kubemeta-proto/build.rs`、`server/src/raft.rs`、`server/src/raft/net.rs`、`server/tests/unit/raft.rs`。
**估算范围**：M。

## TASK-007

**目标**：在 peer listener 上提供入站 Raft 服务，并把 Raft 实例在 `Peer::start` 前放入独立注册表。

**验收条件**：
- [ ] AC-01：`RaftService` 校验 cluster/region/to_peer；按 region 从注册表取 group；未知 region 返回可重试状态，不自动创建副本。
- [ ] AC-02：`NodeStorage` 新增 Raft 实例注册表；`create_peer` 在 start 前登记，`add_peer` 仍只登记 Router；提供只读出口。
- [ ] AC-03：peer listener 先 listen 并启动受监督服务，再创建/登记 Raft 实例；`Peer::start` 前监听与注册表均已就绪；异常退出终止节点，shutdown 收束。
- [ ] AC-04：learner 在等待期可接收 append/snapshot；数据面 Router 在 start 前不可路由。
- [ ] AC-05：入站/出站真实收发用例与 shutdown 用例通过。
- [ ] AC-06：生产入站 `RaftServer` 显式设置 max encoding/decoding message size 为 16 MiB，生产配置检查通过。

**依赖**：TASK-006。
**验证/Contract**：Contract READY；阶段映射 AC09、AC04、AC08。
**可能涉及的文件**：`server/src/server.rs`、`server/src/server/raft.rs`（拟新增）、`server/src/node.rs`、`server/src/bootstrap/node.rs`、`server/src/lib.rs`。
**估算范围**：M。

## TASK-008

**目标**：实现 bootstrap 单 voter → learner → voter 与 join 等待的成形路径，并保持有界 readiness。

**验收条件**：
- [ ] AC-01：bootstrap 节点用只含自身真实 `PeerNode` 的 `BTreeMap` 调用 `initialize`（不得用 `BTreeSet<NodeId>`，避免 `PeerNode::default()` 丢 store/url），等自己成为 leader；逐个 add_learner；等待 matched ≥ leader last_log_index；一次 ReplaceAllVoters；等待最终成员。
- [ ] AC-02：join 节点不 initialize，等待 leader + 最终 voter 集合 + applied；等待期收到 append 不报错。
- [ ] AC-03：超时/成员错配/peer 不可达返回具名 `RaftStartError`；不无限等待；新变体使用 `#[source]` 与显式 `map_err`，不产生重复 `From`。
- [ ] AC-04：N=1 行为与现有单 voter 兼容；角色由 `config.cluster.bootstrap` 决定；最终 membership 的完整 peer_id→`PeerNode` 映射与 `RegionMeta.peers` 一致，不只比较 voter ID。
- [ ] AC-05：leader 成形后 `ensure_linearizable`；join 节点不调用；身份校验保持。

**依赖**：TASK-005、TASK-006、TASK-007。
**验证/Contract**：Contract READY；阶段映射 AC05、AC04。
**可能涉及的文件**：`server/src/raft.rs`、`server/src/peer.rs`、`server/src/bootstrap/region.rs`、`server/src/node.rs`、`server/tests/unit/peer.rs`。
**估算范围**：M。

## TASK-009

**目标**：为 MVCC 增加逻辑快照记录导出与恢复，并通过 opaque view 保持内部状态隐藏。

**验收条件**：
- [ ] AC-01：mvcc 根导出 `MvccSnapshotView`/`MvccSnapshot` 与 `snapshot_view/restore`；raft 不接触 `State`/`KeyIndex`。
- [ ] AC-02：records 覆盖全部 revision（含墓碑），按全局 mod_revision 升序；跨 resource 合并排序。
- [ ] AC-03：restore 重建 RevisionValueStore/KeyIndex；最新读、历史读、count/range、版本/世代与恢复前一致。
- [ ] AC-04：PrefixBackend 生产路径与 Etcd/TripleMap 测试后端契约一致；内部类型可见性收紧。
- [ ] AC-05：不启用 imbl serde、不给内部 State 增加网络/Raft 依赖；MVCC 测试全绿。

**依赖**：TASK-001。
**验证/Contract**：Contract READY；阶段映射 AC10。
**可能涉及的文件**：`server/src/mvcc.rs`、`server/src/mvcc/state.rs`、`server/src/mvcc/state_machine.rs`、`server/src/mvcc/backend.rs`、`server/src/mvcc/backend/*.rs`、`server/tests/unit/mvcc/state.rs`。
**估算范围**：M。

## TASK-010

**目标**：实现 SnapshotFile、状态机快照方法、快照策略与目录生命周期。

**验收条件**：
- [ ] AC-01：`SnapshotFile` 实现 AsyncRead/AsyncWrite/AsyncSeek/Unpin；临时文件 Drop 删除，current 句柄不删除；install rename 后清零。
- [ ] AC-02：目录 `<snap_dir>/<region_id>/`；snapshot_id `{term}-{last_log_index}-{counter}`；`SnapshotStore::new` 对非空 region snap_dir 返回具名错误并由 `create_raft` 传播。
- [ ] AC-03：`StateMachine::new(SnapshotStore)`；`create_raft` 增加 snap_dir 并构造 store；build 克隆 opaque view/watermark/applied/membership；current 只在 last_log_id 更新时替换。
- [ ] AC-04：install 顺序 decode/校验 → 内存重建 → rename+sync → 原子替换/发布；失败无部分状态；applied_state 返回 meta。
- [ ] AC-05：`SnapshotPolicy::LogsSinceLast` 触发构建与 purge；配置项生效；构建/安装/文件生命周期测试通过。

**依赖**：TASK-004、TASK-008、TASK-009。
**验证/Contract**：Contract READY；阶段映射 AC11、AC12、AC13。
**可能涉及的文件**：`server/src/raft/snapshot.rs`、`server/src/raft/state_machine.rs`、`server/src/raft.rs`、`server/tests/unit/raft/state_machine.rs`。
**估算范围**：M。

## TASK-011

**目标**：联调快照分块传输与 learner 安装，证明日志 purge 后可通过快照追赶。

**验收条件**：
- [ ] AC-01：出站 install_snapshot 与入站 handler 联通；SnapshotFile 分块接收/seek/安装正常。
- [ ] AC-02：真实 localhost socket，leader 预写日志、构建快照并 purge，再 add_learner；learner 安装快照后数据/水位一致。
- [ ] AC-03：offset/done/snapshot_id 不匹配可重试/重置；安装失败不发布部分状态。
- [ ] AC-04：安装后 applied/membership 使后续 append 正常继续；与仅日志复制场景区分。
- [ ] AC-05：无 mock 网络/故障注入；测试使用真实 tonic listener。

**依赖**：TASK-007、TASK-010。
**验证/Contract**：Contract READY；阶段映射 AC14。
**可能涉及的文件**：`server/src/raft/net.rs`、`server/src/server/raft.rs`、`server/tests/` 新集成用例。
**估算范围**：M。

## TASK-012

**目标**：把 RegionHeartbeat 改为 leader-only，上报完整成员/progress 与真实水位，并分层 client listener 门禁。

**验收条件**：
- [ ] AC-01：`HeartbeatSnapshot` 使用 node 侧协议无关的 `HeartbeatPeer`/`HeartbeatProgress`，不直接引用 Scheduler DTO；含完整 peers、leader store、progress；watermark 使用 `AppliedView::watermark()`。
- [ ] AC-02：heartbeat loop 发送前校验 `current_leader == Some(self)`；follower 不发送；leader/term 变化立即上报。
- [ ] AC-03：`RegionHeartbeatInput` peers 按 peer_id 升序；progress 只来自 leader replication 目标（不含自身）；Scheduler 校验通过。
- [ ] AC-04：leader 等首次 ACK 后 listen client；follower 成员收敛后 listen；leader 在 ACK 前失势按 follower 路径 listen。
- [ ] AC-05：leader/follower/切换/水位测试通过；follower 不覆盖 Scheduler。

**依赖**：TASK-003、TASK-008、TASK-010（`node.rs` 写集顺序）。
**验证/Contract**：Contract READY；阶段映射 AC15、AC16、AC18。
**可能涉及的文件**：`server/src/node.rs`、`server/src/server.rs`、`server/src/scheduler.rs`、`server/tests/unit/server.rs`、`server/tests/unit/scheduler.rs`。
**估算范围**：M。

## TASK-013

**目标**：新增类型化 NotLeader 错误、gRPC 信封与 Go client 路由修正，避免 follower 请求与陈旧路由。

**验收条件**：
- [ ] AC-01：`PeerError::NotLeader { leader_peer_id, leader_store_id }`；写/读屏障的 ForwardToLeader 映射；leader store 从 membership 解析。
- [ ] AC-02：`error.proto` 新增 NotLeader oneof；服务端编码与 Rust 测试覆盖；现有错误优先级不变。
- [ ] AC-03：Go compat 分类 RefreshMetadata + NotApplied；client 用 leader_store_id 更新 route 或 invalidate 重取；沿用现有 route sequence/当前路由比对，避免迟到 hint 覆盖更新路由；不重放未知写。
- [ ] AC-04：NotAdmitted/OutcomeUnknown/FutureRevision/参数校验语义保持；生成物只含目标变更。
- [ ] AC-05：真实 follower 拒绝后 leader 成功；Go test 与 -race 通过。

**依赖**：TASK-008；TASK-012（`peer.rs` 写集顺序）。
**验证/Contract**：Contract READY；阶段映射 AC17。
**可能涉及的文件**：`server/src/peer.rs`、`server/src/peer/execution.rs`、`server/src/service.rs`、`protos/kubemeta/error.proto`、`client/go/internal/compat/errors.go`、`client/go/client/v3/runtime.go`、`client/go/client/v3/kv.go`、`client/go/client/v3/txn.go`。
**估算范围**：M。

## TASK-014

**目标**：扩展 devstart 到 1 Scheduler + N Server，完成真实多节点 Range/CAS 验收并收口活文档与证据。

**验收条件**：
- [ ] AC-01：devstart 拉起 N=3（可配）Server，独立 client/peer 端口、data/snap 目录；仅一个 bootstrap=true。
- [ ] AC-02：readiness 等 Scheduler GetRegion 出现 leader，并通过 leader client_url 完成真实 Range/CAS。
- [ ] AC-03：任一子进程失败整体失败；退出终止全部子进程并清理自身临时目录。
- [ ] AC-04：`cargo build/fmt/test/clippy` 与 Go `test`/`-race` 通过；无新增注释。
- [ ] AC-05：活文档反映真实多节点/网络/快照/NotLeader 行为；`.agents/docs/domain/openraft.md` 沉淀本轮核实的初始化、成员错误、快照传输与 `Infallible` serde 事实；链接/索引检查通过；AC01～AC20 证据归集。

**依赖**：TASK-011、TASK-012、TASK-013。
**验证/Contract**：Contract READY；阶段映射 AC19、AC20。
**可能涉及的文件**：`client/go/cmd/devstart/main.go`、`server/config/config.toml`、`.agents/docs/architecture/*`、`.agents/docs/domain/openraft.md`、`.agents/docs/stages/tech-debt-tracker.md`、`verify/`。
**估算范围**：M。

## 阶段验收归属

| 阶段 AC | 主要责任 | 最终证据归集 |
|---|---|---|
| AC01～AC02 | TASK-003、TASK-005 | TASK-014/AC-05 |
| AC03 | TASK-002、TASK-003 | TASK-014/AC-05 |
| AC04 | TASK-004、TASK-007、TASK-008 | TASK-014/AC-05 |
| AC05 | TASK-008 | TASK-014/AC-05 |
| AC06～AC08 | TASK-006、TASK-007（入站限额） | TASK-014/AC-05 |
| AC09 | TASK-007 | TASK-014/AC-05 |
| AC10 | TASK-009 | TASK-014/AC-05 |
| AC11～AC13 | TASK-010 | TASK-014/AC-05 |
| AC14 | TASK-011 | TASK-014/AC-05 |
| AC15～AC16 | TASK-012 | TASK-014/AC-05 |
| AC17 | TASK-013 | TASK-014/AC-05 |
| AC18 | TASK-002、TASK-003、TASK-012 | TASK-014/AC-05 |
| AC19～AC20 | TASK-014 | TASK-014/AC-05 |

当前所有复选框保持未完成。全部 Contract READY；用户批准前不得据此分派实现。
