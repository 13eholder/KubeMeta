# ADR-054：多节点 Raft 网络、快照与启动成形

## 状态

已接受（2026-10-18；StageSpecReviewer 多轮审查一致，用户已批准实施）。D09 为实施前发现的配置传递缺口，已由用户在同日选择“直接传入 RaftConfig”接受；其他决定不变。

## 日期

2026-10-18

## 决策者

项目用户。

## 背景

当前系统是 fresh-start 的单 Store、单 voter、单全范围 Region：`server/src/raft/net.rs` 的 vote/append/install_snapshot 全部返回不可达，`server/src/raft/snapshot.rs` 与 `server/src/raft/state_machine.rs` 的快照方法未实现，`SnapshotPolicy` 为 `Never`，`Peer::start` 固定初始化单 voter。Scheduler 的 Bootstrap 仅接受单 peer，RegionHeartbeat 只上报本 peer，`peer_url` 只登记不监听。系统因此无法形成多副本 Raft 组，也无法在日志清理后让落后节点追赶。

本轮要在 fresh-start 前提下实现：N 个 Store（默认 3）承载同一个全范围 Region，形成 N voter；打通 Raft 数据面；实现快照构建、持久化、分块传输、安装与日志 purge；多节点进程可启动、选举、读写；非 leader 请求可被类型化拒绝并重新路由。

完整执行语义与任务拆分已在[多节点 Raft 网络与快照设计计划](../../../../design/raft-network-snapshot-multinode-plan.md)中形成；本 ADR 固化其中不可由实现者重新裁定的架构决定。

## 决定

### D01：范围与 fresh-start

本轮实现 N Store、单全范围 Region、N voter 的 Raft 组；数据面只覆盖 Kubernetes 实际使用的 Txn/Range 子集。继续 fresh-start：Scheduler、各 Store 的数据目录和快照目录必须为空；不承诺重启恢复、节点重入、旧数据迁移或滚动升级。

不做 Scheduler 副本检查、CreateReplica、过期副本自毁、Split、多 Region、Watch/Lease/Compact、TLS/鉴权、跨节点快照压缩。

依据：用户 2026-10-18 对 D1/D2 的裁定；项目当前 beta 与 fresh-start 不变量。

### D02：身份、拓扑与 Scheduler Bootstrap V2

每个 Store 在任何 Scheduler 副作用前 bind client 与 peer 两个 socket；取 cluster_id、分配 store_id、`PutStore(client_url, peer_url)`。`bootstrap = true` 的节点等待 `GetAllStores` 恰好 `replicas` 个 Store，一次 `AllocId(1 + replicas)` 取得 region_id 与全部 peer_id，按 store_id 升序配对，写入含完整 N peer 列表的 Bootstrap 记录。其他节点轮询 `GetRegion` 找到自己的 peer_id，并用 `GetAllStores` 构造完整 `PeerNode` 映射。

Scheduler 持久化布局升级为携带 peer 列表的 V2；旧单 peer 布局必须被明确识别为不兼容并拒绝启动，不能静默忽略或猜测迁移。Bootstrap 与心跳的 peer 列表按 peer_id 升序规范化；运行期 `decode_bootstrap` 对每个 peer_id 调用 `Allocator::require_issued`（有效 ID 满足 `id < issued_end`，`id >= issued_end` 拒绝），`plan_bootstrap` 只消费 proof 并检查 claim；恢复路径按 `< issued_end` 校验，运行期与恢复路径对称。重复 Bootstrap 返回 `AlreadyBootstrapped` 时，客户端用 `GetRegion` 校验既有记录的 store 集合与 range/epoch；匹配则采纳既有 peer 映射，不要求 peer_id 等于本次新分配；不匹配则具名失败。

依据：用户 D6 裁定；Scheduler 现有硬状态与分配器语义。

### D03：单 voter → learner → voter 的启动成形

bootstrap 节点用只含自身真实 `PeerNode` 的 `BTreeMap<peer_id, PeerNode>` 调用 `initialize`，等待自己成为 leader；不能用 `BTreeSet<NodeId>`，否则 OpenRaft 会以 `PeerNode::default()` 填充自身，丢失 store_id/peer_url。随后对每个其他目标 peer 以 `add_learner(blocking=false)` 加入，读取 `metrics.replication` 等待 matched 追上 leader last_log_index；再 `change_membership(ReplaceAllVoters(全部 peer), false)`，等待最终成员生效，并校验最终 membership 的完整节点映射，而不只是 voter ID 集合。其他节点不调用 `initialize`，以未初始化 Learner 等待 leader、最终成员与 applied。

不使用“所有节点用同一 membership 同时 initialize”：晚启动 voter 会先参选，可能打断已有 leader。`replication_lag_threshold` 只服务 OpenRaft `blocking=true` 的等待，不作为快照触发阈值。

启动顺序是硬约束：bind client+peer → Scheduler 注册/拓扑 → 打开 DB/构造 NodeStorage → peer listener listen → Raft 实例进入入站注册表 → `Peer::start` 成形 → 心跳 → client listener。Raft 实例必须先于 `Peer::start` 可入站，数据面 Router 仍在 start 成功后登记。

依据：用户 D1 裁定；OpenRaft 0.9.25 cluster-formation 文档与 `metrics.replication` 语义。

### D04：Raft 数据面与 PeerNode

新增 `kubemeta.Raft` gRPC 服务，包含 unary Vote、AppendEntries、InstallSnapshot。信封携带 `cluster_id`、`region_id`、`from_peer_id`、`to_peer_id`；请求 payload 用 bincode 编码 OpenRaft 请求。响应按 RPC 区分：

- Vote/AppendEntries 编码 `Result<Response, Fatal<u64>>`。这是线格式收窄选择：`openraft::error::Infallible` 在 serde feature 下可序列化，但 `APIError(Infallible)` 不可构造；服务端用 `into_fatal().unwrap()` 只投影真实可能发生的 Fatal，客户端重建 `RaftError::Fatal` 后包进 `RPCError::RemoteError`。
- InstallSnapshot 直接编码 `Result<InstallSnapshotResponse<u64>, RaftError<u64, InstallSnapshotError>>`。

`TypeConfig::Node` 改为 `PeerNode { store_id, peer_url }`，同时服务成员映射、路由与心跳 progress。连接失败/reset/Unavailable 映射 `Unreachable`，deadline 映射 `Timeout`，解码/错投映射 `Network`，编码后的 append 超限映射 `PayloadTooLarge` 并携带 entries hint。服务端与客户端双侧显式设置 tonic 消息上限；快照 chunk 1 MiB；`install_snapshot_timeout` 提升到 30 s。

依据：用户 D4 裁定；OpenRaft 0.9.25 `RaftError`、`Fatal`、`PayloadTooLarge` 与 snapshot transport 源码。

### D05：快照内容、文件与安装

`TypeConfig::SnapshotData` 改为 `SnapshotFile { file, path, remove_on_drop }`，实现 `AsyncRead + AsyncWrite + AsyncSeek + Unpin`。快照内容是逻辑 MVCC 记录：全部 revision 的 `KeyValue`（含墓碑），按全局 mod_revision 升序；跨 resource 必须合并排序。MVCC 根只导出 opaque `MvccSnapshotView`/`MvccSnapshot` 与 `snapshot_view/restore`，raft 不接触 `State`/`KeyIndex`。

快照布局为 `<snap_dir>/<region_id>/`；`snapshot_id` 采用 `{term}-{last_log_index}-{本地单调 counter}`。`begin_receiving_snapshot` 的临时文件必须在 Drop 时删除；`get_current_snapshot` 的正式句柄不得删除 current。`install_snapshot` 顺序为：decode/校验 → 内存重建 State → rename + `sync_all` → 原子替换 MVCC/watermark/applied/membership 并发布完整 `AppliedView`；任何失败不得留下部分发布状态。

`get_snapshot_builder` 克隆 opaque view、watermark、applied、membership；独立任务编码到临时文件；只有 last_log_id 更新时才替换 current。`SnapshotPolicy::LogsSinceLast` 触发构建，OpenRaft 随后调用现有 `RaftLogStore::purge`。启动不加载快照；`SnapshotStore::new`（由 `create_raft` 装配）发现 region snap 目录非空时返回具名 `RaftStartError`，`StateMachine::new` 不承担目录检查、不 panic。

依据：用户 D3 裁定；OpenRaft 0.9.25 `RaftStateMachine`/`RaftSnapshotBuilder` 契约；module-boundaries 对 MVCC 内部隐藏的要求。

### D06：心跳、水位与 NotLeader

RegionHeartbeat 只由当前 leader 发送；follower 不发送，避免用本地 last_log_index/空 progress 覆盖 Scheduler 的 leader 视图。心跳携带完整 peer 列表、leader peer/store、progress（leader 的 replication 目标，不含自身）与真实 `AppliedView.watermark()`；leader/term 变化立即触发。

client listener 门禁分层：leader 等首次 RegionHeartbeat ACK；follower 在成员收敛后 listen；leader 在 ACK 前失去 leadership 时按 follower 路径 listen。非 leader 的写/读屏障返回类型化 `NotLeader { leader_store_id, leader_peer_id }`；`ForwardToLeader` 在追加前或冲突截断后都未提交，可安全分类为 NotApplied。Go client 优先用 leader_store_id 更新本地 route 并重试；缺失时 invalidate 后向 Scheduler 重取。

依据：用户 D5 裁定；Scheduler v2 设计 §9.3 明确心跳发送方为 Region leader。

### D07：模块边界与依赖

显式新增两条数据面边：`raft → kubemeta-proto/tonic`（仅 Raft 传输，不依赖 SchedulerClient、node 或 service）与 `server → raft`（仅入站适配；若经 node 根导出窄句柄则可省）。同步改写 `module-boundaries.md` 的白名单与禁止清单，禁止把该例外扩大为 raft 内控制面发现。

依据：现有 `raft/net.rs` 即传输适配位置；trait-object/泛型注入会为热路径引入额外抽象，收益不足。

### D08：验证与证据边界

验证使用确定性单元测试、真实 localhost socket 的多 Raft 组集成测试和真实多进程 devstart；不做事先故障注入、模拟集群、mock 网络回声或重启恢复验收。快照追赶用例由 leader 预写日志、构建快照并 purge，再启动/加入 learner，证明 install_snapshot 而非仅日志复制。所有 AC 必须映射到本次命令、退出状态与可观察结果；未运行项不得记为通过。

依据：项目“允许 fail-fast、不做注入/模拟/冒烟测试”的约束；用户 D1-D6 裁定。

### D09：Raft 配置显式传入

实施前核对发现，配置 schema 已包含 Raft 参数，但 create_raft 的冻结签名没有输入路径；仅使用默认值会使 TOML 覆盖失效。用户于 2026-10-18 选择直接传入 RaftConfig：create_raft 接收共享 Config 内 RaftConfig 的只读借用，由 raft 层映射 OpenRaft 配置；新增 raft → config 只读配置边，不重新解析文件、不缓存 Config 副本、不新增镜像配置类型。

TASK-006 同步所有 create_raft 调用方，TASK-010 在此基础上添加快照目录；两任务在分派前消费修订接口。验收以非默认 transport/快照配置实际生效为准，不测字段复制或默认值清单。

拒绝替代方案：另建 Raft 自有配置结构会增加重复字段与转换维护；现有 Config 横向模块可直接提供只读输入，新增类型无运行语义收益。

依据：用户对“Raft 配置如何传入 create_raft”的明确裁定。

### D10：单条日志大小由负载保证

R2 审查发现不可拆分的单条超限请求返回 entries hint=1 会重复发送相同日志。用户对该边界明确裁定“负载保证不会超出16MiB”：单条完整编码请求（含信封）不超限为受信前提；不新增 fail-fast 或 Unreachable 退避分支，不验证违反前提的单条超限行为。多条日志的实际编码超限拆分、双侧消息上限和全部其他错误分类保留。

依据：用户对单条编码后超限处置问题的明确回复。



## 考虑的替代方案

| 方案 | 拒绝原因 |
|---|---|
| 所有节点同 membership 同时 initialize | 晚启动 voter 先参选，可能打断已有 leader；快照追赶场景更脆弱 |
| Scheduler 驱动动态成员（副本检查 + CreateReplica） | 范围显著扩大，需要 catalog、动态装配与过期副本自毁；本轮只需要启动成形 |
| 静态配置 peer 列表，不经 Scheduler | 违反动态身份与 Scheduler 作为拓扑权威的既有设计 |
| protobuf 镜像 OpenRaft 消息 | 需要跟随 OpenRaft 版本维护两套结构；bincode 信封保持单一版本 |
| 直接 serde 内部 MVCC State | 快照格式绑定 imbl 内部布局，后续改 MVCC 代价高 |
| BasicNode + peer_id→store_id 旁表 | 成员、路由、心跳都要旁表；PeerNode 直接携带 store_id/url |
| 所有节点发送 RegionHeartbeat | follower 会覆盖 leader 的 last_log_index/progress |
| 仅靠日志追赶 | 日志被 purge 后落后节点无法追赶；快照是必需能力 |
| 持久化身份允许节点重入 | 本轮明确 fresh-start；引入身份恢复会扩大范围并修改不变量 |

## 后果

- 3 节点可容忍 1 节点宕机，但不会自动补副本或自愈；节点进程重启会重新分配身份，不能回到既有成员。
- 正常启动成形发生在客户端流量之前；快照路径由真实 socket 的 leader+learner 集成用例与延迟启动场景验收。
- 心跳只由 leader 上报；leader 切换后路由依赖新 leader 首报与 NotLeader 兜底，Scheduler 可能在一个检查周期内保留旧 leader。
- Scheduler Bootstrap V2 不兼容旧单 peer 记录；本轮要求 Scheduler 数据目录冷启动。
- Raft wire 与快照格式随二进制版本走，不承诺跨版本兼容。
- 模块边界白名单与禁止清单必须同步更新；未更新时实现不得开始。
- 快照安装先 rename+sync 再发布；崩溃窗口不会留下部分发布状态，但 fresh-start 不加载旧快照。

## 验证

实现前：本 ADR、Spec 与接口输入经 reviewer 对抗审查并达成一致，用户审阅通过。

实现后：由 Spec 的 AC01～AC20 与各 Task Contract 的 Verification 映射证明；快照追赶、leader-only 心跳、NotLeader 路由、Scheduler V2 恢复、多进程 devstart 均需本次真实证据。
