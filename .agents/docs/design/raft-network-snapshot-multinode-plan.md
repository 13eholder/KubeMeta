# 多节点 Raft 网络与快照设计计划

**状态**：已裁决（2026-10-18），经 reviewer 对抗性审查后达成一致，待按 `stage` 技能立项。
**审查结论**：经两轮对抗审查后同意。成形初始化改为携带真实 `PeerNode` 的 `BTreeMap`，避免 `PeerNode::default()` 丢失 store/url；vote/append 的 `Fatal<u64>` 投影是线格式收窄选择（`openraft::error::Infallible` 实际可 serde，且 `APIError(Infallible)` 不可构造），不是编译限制；其余建议已并入对应 TASK。
**裁决**：D1 单 voter → learner → voter；D2 不支持节点重入；D3 逻辑 MVCC 记录；D4 gRPC 信封 + bincode payload；D5 实现 NotLeader + 客户端路由修正；D6 Scheduler Bootstrap V2 冷启动不迁移。
**前提**：fresh-start；Scheduler、各 Store 的数据目录与快照目录为空；不承诺重启恢复。
**目标**：N 个 Store（默认/验收 3）承载同一个全范围 Region，形成 N voter 的 Raft 组；打通 vote / append_entries / install_snapshot；实现快照构建、持久化、分块传输与安装；多节点进程可启动、选举、读写；非 leader 请求可被类型化拒绝并重新路由。

## 1. 现状与缺口

| 能力 | 现状 | 位置 | 缺口 |
|---|---|---|---|
| Raft 出站网络 | 三个 RPC 一律返回 `NetworkError` | `server/src/raft/net.rs` | 无 vote / append / snapshot 传输 |
| Raft 入站网络 | 无 peer listener；`peer_url` 仅登记 | `server/src/bootstrap.rs`、`server/src/server.rs` | 无 gRPC 服务、无按 region_id 分发 |
| 快照构建 | `build_snapshot` unimplemented；`SnapshotPolicy::Never` | `server/src/raft/snapshot.rs`、`server/src/raft.rs` | 无快照数据、无文件、无策略 |
| 快照接收/安装 | 三个方法 unimplemented | `server/src/raft/state_machine.rs` | 无接收文件、无状态替换、无发布 |
| 日志清理 | `purge` 已实现 | `server/src/raft/log_store.rs` | 仅在快照可用后才会被 OpenRaft 触发 |
| 成员与启动 | 每节点单 voter；每节点各自 Bootstrap 单 peer | `server/src/bootstrap.rs`、`server/src/peer.rs` | 无 N peer 拓扑、无 learner 追赶、无 readiness |
| Scheduler Bootstrap | 只接受 1 个 peer；持久化只有 1 个 peer | `scheduler/src/metadata.rs`、`scheduler/src/meta_store.rs` | 无 N peer 记录与恢复 |
| 心跳 | 只上报本 peer；progress 只有自己 | `server/src/server.rs`、`server/src/scheduler.rs` | 无完整成员、无 leader store、无真实 progress |
| 非 leader 错误 | 无 | `server/src/peer.rs`、`protos/kubemeta/error.proto` | 客户端无法区分“换 leader”与普通不可用 |
| 多节点启动 | devstart 只拉起 1 Scheduler + 1 Server | `client/go/cmd/devstart/main.go` | 无 N 节点编排与 readiness |

已有设计依据：

- 目标架构与补副本/快照边界：`multiple-raft-scheduler-v2.md` §5.1、§5.4、§7、§8.3、§9.2、§11。
- OpenRaft 事实：`domain/openraft.md` K5（存储回调）、K6（启动读取持久状态）、K7（快照策略）、K9（SnapshotData 约束）、K10（关闭边界）。
- 当前 Stage 013 明确不做快照、多节点 Raft；本轮从该边界继续。

## 2. 目标架构

### 2.1 身份、拓扑与 Scheduler

配置新增：

```toml
[network]
client_listen_address = "127.0.0.1:2379"
client_url = "http://127.0.0.1:2379"
peer_listen_address = "127.0.0.1:2381"
peer_url = "http://127.0.0.1:2381"

[cluster]
replicas = 3
bootstrap = true   # 全集群恰好一个节点为 true
```

启动身份流程：

1. 每个 Store 先 `bind` client 与 peer 两个 socket（不 listen），再执行任何 Scheduler 副作用。
2. `GetMembers` 取 cluster_id；`AllocId(1)` 取 store_id；`PutStore(client_url, peer_url)`。
3. `bootstrap = true` 的节点等待 `GetAllStores` 返回恰好 `replicas` 个 Store（有界等待），然后：
   - `AllocId(1 + replicas)` 一次取得 region_id 与全部 peer_id；
   - 按 store_id 升序把 Store 与 peer_id 一一配对；
   - 调用 `Bootstrap`，Region 的 `peers` 为完整 N 元组；
   - 随后走与普通节点相同的 `GetRegion + GetAllStores` 只读路径构造本地描述。
4. 其他节点轮询 `GetRegion`（用 `/registry/` 作为探测 key）直到 Bootstrap 记录出现，按自己的 store_id 找到 peer_id，再用 `GetAllStores` 取每个 store 的 `peer_url`；找不到自己 → 具名启动失败。
5. Scheduler 的 Bootstrap 记录是**目标拓扑**，不是运行时成员状态；运行时成员由 Raft 自己收敛。

Scheduler 侧改动：

- `BootstrapRequest.region.peers` 接受 1..=N；Bootstrap 请求与 RegionHeartbeat 的 peer 列表都按 peer_id 升序规范化（Scheduler 用 Vec 相等校验，顺序必须稳定）；
- `PersistedBootstrapV1` 改为带 `peers: Vec<PersistedPeer>` 的 V2 布局；恢复时校验每个 peer_id/store_id 唯一、已注册、未被其他对象 claim；
- `BootstrapRecord` 保存完整 peer 列表；`publish_bootstrap` claim 全部 peer_id；
- `RegionHeartbeat` 继续要求上报 peers 与静态记录完全一致；因此心跳必须等 Raft 成员收敛后再开始；
- 不做 V1 → V2 迁移：本轮要求 Scheduler 数据目录冷启动。

### 2.2 启动顺序

```mermaid
sequenceDiagram
    participant B as bootstrap Store
    participant S as Scheduler
    participant N as 其他 Store
    B->>B: bind client + peer（不 listen）
    B->>S: GetMembers / AllocId(store) / PutStore
    N->>N: bind client + peer（不 listen）
    N->>S: GetMembers / AllocId(store) / PutStore
    B->>S: GetAllStores（等待 N 个）
    B->>S: AllocId(1+N) + Bootstrap(全部 peer)
    N->>S: GetRegion 轮询 + GetAllStores
    B->>B: 打开 DB、构造 NodeStorage、listen peer、注册 Raft 实例
    N->>N: 打开 DB、构造 NodeStorage、listen peer、注册 Raft 实例
    B->>B: initialize({self: PeerNode}) → 等待自己成为 leader
    B->>N: add_learner（全部其他 peer）
    N-->>B: 日志复制 / 快照安装
    B->>B: 等待全部 learner matched
    B->>B: change_membership(ReplaceAllVoters(全部 peer))
    N->>N: 等待 leader + 最终成员 + applied
    B->>S: 首次 RegionHeartbeat（仅 leader）
    B->>B: 首次 ACK 后 listen client
    N->>N: 成员收敛后 listen client（不发送 RegionHeartbeat）
    Note over B,N: leader 切换后由新 leader 建立/重建 RegionHeartbeat 流
```

关键顺序约束：

- **peer listener 必须先于任何 `initialize` / 等待**。leader 的单 voter 选举本身不依赖入站流量；但 listener 晚起会让 add_learner 的复制持续退避、matched 等待有界超时后启动失败。顺序仍是硬约束，不是循环等待死锁。
- **Raft 实例必须先于 `Peer::start` 进入入站注册表**。learner 在 `start` 内部等待 leader/快照，期间必须能接收 append/snapshot；数据面 Router 仍在 `start` 成功后登记，二者分离。
- 心跳在成员收敛后启动；否则 Scheduler 的静态 peer 列表与 Raft metrics 成员不一致，会拒绝心跳。
- **RegionHeartbeat 只由当前 leader 发送**。follower 不发送心跳，避免用本地 last_log_index/空 progress 覆盖 Scheduler 的 leader 视图。leader 在首次 RegionHeartbeat ACK 后 listen client；follower 在成员收敛后直接 listen client，靠 `NotLeader` 引导客户端换路由。leader 切换后由新 leader 重新建立心跳流。

### 2.3 成员成形

推荐按目标设计的“单 voter → learner → voter”路径：

- bootstrap 节点：`initialize(BTreeMap{self: 真实 PeerNode})` → 等自己成为 leader → 对每个其他目标 peer 调用 `add_learner(peer_id, PeerNode, false)` → 等待全部 learner 的 matched index 追上 leader last_log_index（有界）→ `change_membership(ChangeMembers::ReplaceAllVoters(全部 peer_id), false)` → 等待最终成员生效。不能用 `BTreeSet<NodeId>` 初始化，否则 OpenRaft 会用 `PeerNode::default()` 填充自身，丢失 store_id/peer_url；最终成员必须校验完整节点映射，而不只是 voter ID 集合。
- 其他节点：不调用 `initialize`；`Raft::new` 自身处于 Learner 状态，等待 `current_leader.is_some()`、`last_applied.is_some()`、membership 的 voter 集合等于目标集合。若在等待期间先收到 append，后续 `initialize` 不参与。
- 目标 peer 的 `PeerNode { store_id, peer_url }` 全部来自 Scheduler 的 Region + GetAllStores；所有节点得到相同的成员映射，错配在启动处 fail-fast。
- 该路径不实现 Scheduler 驱动的 AddLearner/ChangeVoters 调度指令，也不实现 `CreateReplica`；成员变更只发生在启动成形阶段。
- `add_learner` 使用 `blocking=false`，追上判定由本层手动读取 `metrics.replication` 的 matched 完成；`replication_lag_threshold` 只服务 `blocking=true` 内部等待，不作为快照触发阈值。

### 2.4 Raft 网络

新增 `protos/kubemeta/raft.proto`：

```proto
service Raft {
  rpc Vote(RaftVoteRequest) returns (RaftVoteResponse);
  rpc AppendEntries(RaftAppendEntriesRequest) returns (RaftAppendEntriesResponse);
  rpc InstallSnapshot(RaftInstallSnapshotRequest) returns (RaftInstallSnapshotResponse);
}

message RaftEnvelope {
  uint64 cluster_id = 1;
  uint64 region_id = 2;
  uint64 from_peer_id = 3;
  uint64 to_peer_id = 4;
}

message RaftVoteRequest { RaftEnvelope envelope = 1; bytes payload = 2; }
// AppendEntries / InstallSnapshot 同形；响应也是 envelope + bytes payload。
```

- 请求 payload 用 bincode 编码 OpenRaft 请求。响应 payload 按 RPC 区分：
  - Vote / AppendEntries：`Result<Response, Fatal<u64>>`。这是线格式收窄选择：OpenRaft 的 `error::Infallible` 在启用 serde 时可序列化，但 `APIError(Infallible)` 不可构造；服务端用 `into_fatal().unwrap()` 只投影真实可能发生的 Fatal，客户端把 `Fatal` 重建成 `RaftError::Fatal` 后包进 `RPCError::RemoteError`。
  - InstallSnapshot：直接编码 `Result<InstallSnapshotResponse<u64>, RaftError<u64, InstallSnapshotError>>`，`InstallSnapshotError` 是 serde 类型。
- `RaftNetworkFactory::new_client(target, node: &PeerNode)` 用 `peer_url` 建 lazy `Channel`；`PeerNode { store_id, peer_url }` 作为 `TypeConfig::Node`，同时服务成员映射与心跳 progress。
- 错误映射：
  - 连接拒绝 / reset / `Unavailable` → `RPCError::Unreachable`（OpenRaft 退避）；
  - 请求超时 / `DeadlineExceeded` → `RPCError::Timeout`；
  - 协议解码失败、to_peer_id 不匹配 → `RPCError::Network`；
  - 编码后的 append payload 超过上限 → `RPCError::PayloadTooLarge`（带 entries hint），让 OpenRaft 立即拆小重发；不能只依赖 `max_payload_entries`，单个 entry 仍可能接近上限；
  - 对端返回的 `Fatal`（vote/append）或 `RaftError<InstallSnapshotError>`（snapshot）→ `RPCError::RemoteError`。
- 入站服务在 `server` 模块（`server/raft.rs`）：校验 cluster_id、region_id、to_peer_id，按 region_id 从 node 的 Raft 实例注册表取 `RaftGroup`，调用 `raft.vote/append_entries/install_snapshot`。未知 region 返回 `Status::unavailable`（可重试），不猜测创建副本。
- 限额：快照 chunk 1 MiB；gRPC 单条消息上限 16 MiB；`max_payload_entries` 降到 64 左右；客户端在发送前按实际编码长度检查并返回 `PayloadTooLarge`。`install_snapshot_timeout` 从默认 200 ms 提升到 30 s。
- 模块边界：本计划显式申请新增 `raft → proto/tonic`（仅数据面 Raft 传输）与 `server → raft`（仅入站适配）；`raft` 仍不依赖 Scheduler 客户端或 node 装配，地址由 `PeerNode` 注入。替代方案是新增独立 `transport` 模块并以注入 factory 保持 raft 无网络依赖，代价是 `TypeConfig` 的 concrete factory 需要 trait-object/泛型改造；计划采用直接扩展白名单，并在 TASK-005/010 同步活文档。
- 配置输入采用用户实施前补充裁定：create_raft 显式接收共享 Config 的 `&RaftConfig`，允许 raft → config 的只读配置边，由 raft 映射 OpenRaft 参数；不重新解析文件、不维护镜像配置结构。TASK-006 先迁移全部调用方，快照任务随后在同一签名基础上增加 snap_dir。

### 2.5 快照

`TypeConfig::SnapshotData` 从 `tokio::fs::File` 改为 `SnapshotFile`：

```text
SnapshotFile {
  file: tokio::fs::File,
  path: PathBuf,
  remove_on_drop: bool,
}
```

实现 `AsyncRead + AsyncWrite + AsyncSeek + Unpin`，使快照目录、临时文件、rename 与清理可控。`begin_receiving_snapshot` 返回的临时句柄 `remove_on_drop = true`，传输失败被 Drop 时删除临时文件；`get_current_snapshot` 返回的正式句柄 `remove_on_drop = false`，不能因读取方 Drop 而删除当前快照。`install_snapshot` 在 rename 成功后把标志清零。

布局：

```text
<snap_dir>/<region_id>/
  incoming-<snapshot_id>.snap
  <snapshot_id>.snap
```

- `begin_receiving_snapshot`：在 region 目录创建临时文件，返回 `Box<SnapshotFile>`。
- `install_snapshot`：seek(0) → 解码并校验 → 在内存重建 MVCC State → rename 临时文件为正式快照并 `sync_all` → 原子替换 MVCC/watermark/applied/membership 并发布完整 `AppliedView`。任何失败不得留下部分发布状态。
- `build_snapshot`：`get_snapshot_builder` 克隆 MVCC 的 opaque snapshot view（imbl O(1) clone，不暴露 `State`）、watermark、applied、membership；builder 在独立任务中把逻辑记录编码到临时文件，`sync_all` 后 rename；只有 last_log_id 更新时才替换 current。
- `snapshot_id` 采用 `{term}-{last_log_index}-{本地单调 counter}`，保证跨 leader 唯一且文件名安全；`incoming-<id>.snap` 与正式文件共用该 id。
- `get_current_snapshot`：返回 current 的 `SnapshotFile` 新句柄；没有快照返回 None。
- 快照 payload（bincode，版本化）：

```text
SnapshotPayload {
  format_version: u32,
  region_id: u64,
  watermark: i64,
  records: Vec<KeyValue>,   // 全部 revision，含墓碑，按 mod_revision 升序
}
```

- MVCC 根只导出 opaque 的 `MvccSnapshotView`（内部持有 imbl `State` 克隆）与 `MvccSnapshot`/records 接口；`raft` 不接触 `State`/`KeyIndex`。`MvccStateMachine` 增加 `snapshot_view()` 与 `restore(records)`，内部 `State`/`Backend` 增加 records/restore；恢复时按全局 revision 升序重建 `RevisionValueStore` 与 `KeyIndex`（含 tombstone 世代）。`PrefixBackend` 按 resource 遍历后必须按 `mod_revision` 合并排序，不能假设 resource 遍历顺序即全局 revision 顺序。这样快照格式不绑定 imbl 内部布局。
- 快照策略：`SnapshotPolicy::LogsSinceLast(snapshot_logs)`；OpenRaft 在快照成功后按 `max_in_snapshot_log_to_keep` 触发 `purge`，复用现有 `RaftLogStore::purge`。
- 不新增启动恢复：fresh-start 前提保持不变；快照文件在启动时**不加载**，空数据目录/空快照目录才受支持。快照只服务运行期复制与 learner 追赶。
- 快照 `SnapshotMeta` 是 applied/membership 的唯一来源；payload 不重复保存这两个字段，避免双源。

### 2.6 心跳与路由

- `HeartbeatSnapshot` 扩展为：完整 peer 列表（peer_id、store_id、voter/learner）、leader peer_id 与 store_id、watermark、leader last_log_index、progress。`progress` 只由 leader 的 `metrics.replication` 生成，覆盖 leader 的 replication 目标（不含自身）；follower 不发送 RegionHeartbeat，因此不会覆盖该视图。
- `RegionHeartbeatInput` 由当前 leader 发送，携带完整 `Region.peers`、正确 `leader`、`progress`；Scheduler 现有的“peers 必须与静态记录一致”校验保留。发送前校验 `metrics.current_leader == Some(self_peer_id)`，否则跳过；leader 切换后由新 leader 建立/重建流并立即上报。
- `watermark` 改为 `AppliedView.watermark()`（业务 F），不再用 last_applied index 代替。
- leader/term 变化时立即触发一次 Region 心跳；间隔内用 1 秒 tick 检查变化，避免 60 秒陈旧路由。
- 新增类型化 `NotLeader { leader_store_id, leader_peer_id }`：
  - `PeerExecution` 把 `ClientWriteError::ForwardToLeader` 映射为 `PeerError::NotLeader`；读路径的 `Advance` 回执同样映射。
  - `error.proto` 增加 `NotLeader` oneof；Go `compat` 分类为 `RefreshMetadata` + `NotApplied`（ForwardToLeader 在追加前或冲突截断后都未提交，可安全重试）。
  - Go client 收到 NotLeader 时优先用 `leader_store_id` 更新本地 route 并立即重试；缺失时 invalidate 后向 Scheduler 重取。
- 非 leader 的写不会进入 admission 后的未知态；写失败仍区分 `NotAdmitted` 与 `OutcomeUnknown`。

## 3. 任务分解

### 阶段 A：Scheduler 多 peer 拓扑

#### TASK-001：Bootstrap 记录 V2 与恢复校验

**描述**：把 Scheduler 的 Bootstrap 持久化从单 peer 改为 peer 列表，更新恢复与硬状态校验。

**验收条件**：
- AC-01：N peer 的 Bootstrap 记录可落盘并在 `Metadata::open` 后完整恢复。
- AC-02：peer_id/store_id 重复、未注册 store、ID 非法、范围/epoch 非固定值均在提交前拒绝。
- AC-03：使用新 key 或带版本字节的 V2 记录；旧单 peer key 不被静默忽略，冷启动下返回明确损坏/不兼容错误（不允许把 V1 猜成 V2）。

**验证**：`cargo test -p scheduler` 中 meta_store/metadata 用例；新增 N=3 往返用例。

**依赖项**：无。

**可能涉及的文件**：`scheduler/src/meta_store.rs`、`scheduler/src/model.rs`、`scheduler/src/metadata.rs`、`scheduler/tests/unit/meta_store.rs`、`scheduler/tests/unit/metadata.rs`。

**估算范围**：M（3–5 文件）。

#### TASK-002：Bootstrap / RegionHeartbeat 的 N peer 服务路径

**描述**：让 `decode_bootstrap`、`plan_bootstrap`、`publish_bootstrap`、`encode_bootstrap_error` 与 Region 心跳校验支持完整 peer 列表。

**验收条件**：
- AC-01：`BootstrapRequest.region.peers` 为 N 个已注册 store 的 peer 时成功；调用方 store 必须属于 peers。
- AC-02：`GetRegion` 返回完整 peers；Bootstrap 与 RegionHeartbeat 的 peers 按 peer_id 升序规范化，RegionHeartbeat 的 peers/progress/leader 校验通过。
- AC-03：重复 Bootstrap 仍返回 `AlreadyBootstrapped`，不覆盖已有记录。
- AC-04：运行期由 `decode_bootstrap` 对每个 peer_id 调用 `Allocator::require_issued`（有效 ID 满足 `id < issued_end`，`id >= issued_end` 拒绝）；`plan_bootstrap` 只消费 proof 并检查 claim，不直接读取 Allocator；恢复路径按 `< issued_end` 校验，与运行期对称。Scheduler 的 peers 比较按集合或显式规范化排序，避免 Vec 顺序回归。

**验证**：`cargo test -p scheduler`；N=1 与 N=3 两条路径。

**依赖项**：TASK-001。

**可能涉及的文件**：`scheduler/src/service.rs`、`scheduler/src/metadata.rs`、`scheduler/tests/unit/service.rs`、`scheduler/tests/scheduler.rs`。

**估算范围**：M。

### 阶段 B：传输与装配

#### TASK-003A：双 socket 配置与通告

**描述**：新增 `peer_listen_address` 与 `[cluster] replicas/bootstrap`；在 Scheduler 副作用前 bind client/peer 两个 socket，端口 0 时按实际绑定端口生成通告 URL。

**验收条件**：
- AC-01：client/peer 两个 socket 在任何 Scheduler 副作用前 bind；bind 失败保留字段与来源。
- AC-02：peer_url 端口 0 且 peer_listen 端口 0 时，用实际端口替换；peer_url 端口 0 但 peer_listen 非 0 时具名拒绝。
- AC-03：`replicas >= 1` 且 `bootstrap` 为 bool；单节点配置可显式 `replicas = 1`。

**验证**：`cargo test -p server` 配置/bind 用例。

**依赖项**：TASK-002。

**可能涉及的文件**：`server/src/config.rs`、`server/src/bootstrap.rs`、`server/tests/unit/config.rs`、`server/tests/unit/bootstrap.rs`、`server/config/config.toml`。

**估算范围**：S。

#### TASK-003B：拓扑发现与 StoreMeta 成员

**描述**：实现 bootstrap 等待 N 个 Store、AllocId(1+N)、Bootstrap、GetRegion/GetAllStores 发现；`RegionMeta` 保存本地 peer 与完整成员。

**验收条件**：
- AC-01：bootstrap 节点等待恰好 N 个 Store，超出或缺少均具名失败；一次分配 1 个 region_id 与 N 个 peer_id，按 store_id 升序配对并输出按 peer_id 升序的 peer 列表。
- AC-02：非 bootstrap 节点从 GetRegion 找到自己的 peer_id，并用 GetAllStores 构造完整 `PeerNode` 映射；找不到自己即失败。
- AC-03：`StoreMeta::add_region` 校验本地 peer 在成员内、peer_id/store_id 唯一；单 peer 测试装配仍可用。
- AC-04：cluster 拓扑不满足时返回具名启动错误，不进入 Raft。
- AC-05：Bootstrap 返回 `AlreadyBootstrapped`（例如响应丢失后重试）时，用 GetRegion 校验已存在记录的 store 集合与 range/epoch；匹配则按 store_id 采纳既有 peer 映射（不要求 peer_id 等于本次新分配），不匹配则具名失败，不覆盖记录。

**验证**：`cargo test -p server`；bootstrap 单测覆盖 N=1/N=3、缺 store、重复 store、peer 缺失。

**依赖项**：TASK-003A。

**可能涉及的文件**：`server/src/bootstrap.rs`、`server/src/scheduler.rs`、`server/src/node/global_ctx.rs`、`server/src/node.rs`、`server/tests/unit/bootstrap.rs`。

**估算范围**：M。

#### TASK-004：Raft wire proto 与出站网络

**描述**：新增 `kubemeta/raft.proto`，实现 `raft/net.rs` 的 vote/append/install_snapshot 客户端与 `PeerNode`；同步 `module-boundaries.md` 中 raft → proto/tonic 的数据面例外及禁止清单改写。

**验收条件**：
- AC-01：`PeerNode` 作为 `TypeConfig::Node` 可 serde 往返并携带 store_id/url。
- AC-02：三个 RPC 在真实 tonic 服务上往返；vote/append 的远端 `Fatal` 重建为 `RaftError::Fatal` 并包进 `RemoteError`，install_snapshot 的 `RaftError<InstallSnapshotError>` 直接往返。
- AC-03：连接失败、超时、解码失败、`PayloadTooLarge` 映射到正确 `RPCError` 变体；append 超限时带 entries hint 返回；服务端与客户端双侧显式设置 tonic `max_decoding_message_size`/`max_encoding_message_size`（默认 4 MiB 不是 16 MiB），快照 chunk 与消息上限实际生效。

**验证**：`cargo test -p server` 网络用例；`cargo clippy`。

**依赖项**：TASK-003B（需要 cluster/region 身份注入）。

**可能涉及的文件**：`protos/kubemeta/raft.proto`、`crates/kubemeta-proto/build.rs`、`server/src/raft.rs`、`server/src/raft/net.rs`、`server/tests/unit/raft.rs`。

**估算范围**：M。

#### TASK-005：入站 Raft 服务与 Raft 实例注册表

**描述**：在 peer listener 上注册 `Raft` gRPC 服务；`NodeStorage` 增加独立于 Router 的 Raft 实例注册表，`create_peer` 立即登记，`add_peer` 仍只负责数据面；同步 `module-boundaries.md` 的 server → raft 入站边（若最终经 node 根导出句柄则可省）。

**验收条件**：
- AC-01：peer listener 在 `bootstrap_region` 前 listen；未知 region 返回可重试状态。
- AC-02：learner 在 `Peer::start` 等待期间可接收 append/snapshot。
- AC-03：envelope 的 cluster/region/to_peer_id 校验拒绝错投；数据面 Router 在 start 前仍不可路由。
- AC-04：peer listener 任务由 Server 监督；异常退出触发节点终止，正常 shutdown 与 client listener 一并收束。

**验证**：`cargo test -p server`；真实 3 组 Raft 收发用例。

**依赖项**：TASK-004。

**可能涉及的文件**：`server/src/server.rs`、`server/src/server/raft.rs`（新增）、`server/src/node.rs`、`server/src/bootstrap/node.rs`、`server/src/lib.rs`。

**估算范围**：M。

### 阶段 C：多节点成形

#### TASK-006：单 voter → learner → voter 启动路径

**描述**：`Peer::start` 按角色执行 bootstrap 成形或 join 等待；实现 add_learner、matched 等待、ReplaceAllVoters、最终成员 readiness；同步 `invariants.md` 的多 voter/peer listener/启动顺序条款。

**验收条件**：
- AC-01：bootstrap 节点单 voter 选出 leader 后添加全部 learner，matched 追上后一次成员变更提升为 N voter。
- AC-02：join 节点不 initialize，等待 leader + 最终成员 + applied；期间收到 append 不报错。
- AC-03：超时/成员错配/peer 不可达返回 `RaftStartError`，启动失败传播；不无限等待。
- AC-04：单 peer 配置行为与现有单 voter 验收兼容。

**验证**：`cargo test -p server` 三组真实 Raft 用例；N=1 回归。

**依赖项**：TASK-005。

**可能涉及的文件**：`server/src/peer.rs`、`server/src/raft.rs`、`server/src/bootstrap/region.rs`、`server/src/node.rs`、`server/tests/unit/peer.rs`。

**估算范围**：M。

#### 检查点：3 节点成形
- 三个 Store 进程完成 Bootstrap、选举、成员收敛。
- leader 可写读；follower 的基础拒绝路径可用，`NotLeader` 细节由 TASK-009B 完成。
- 无 Scheduler 心跳成员不一致。

### 阶段 D：快照

#### TASK-007A：MVCC 快照记录与恢复

**描述**：为 mvcc 根增加 opaque `MvccSnapshotView`/`MvccSnapshot` 与 `MvccStateMachine::snapshot_view/restore`；内部 `State`/`Backend` 实现逻辑记录导出与按全局 revision 顺序恢复，覆盖 tombstone 与世代重建。raft 层不接触 `State`/`KeyIndex`。

**验收条件**：
- AC-01：`records()` 返回全部 revision 的 KeyValue（含墓碑），按 mod_revision 升序；跨 resource 必须合并排序。
- AC-02：`restore(records)` 后最新读、历史读、count/range、版本与世代与恢复前一致。
- AC-03：PrefixBackend 生产路径与 Etcd/TripleMap 测试后端使用同一契约；mvcc 根之外不可见 `State`/`KeyIndex`。

**验证**：`cargo test -p server` MVCC 快照往返参数化用例。

**依赖项**：TASK-003B。

**可能涉及的文件**：`server/src/mvcc/state.rs`、`server/src/mvcc/backend.rs`、`server/src/mvcc/backend/*.rs`、`server/src/mvcc/key_index.rs`、`server/tests/unit/mvcc/state.rs`。

**估算范围**：M。

#### TASK-007B：快照文件、状态机方法与策略

**描述**：实现 `SnapshotFile`、快照目录管理、StateMachine 的 build/receive/install/get_current、快照策略与配置。

**验收条件**：
- AC-01：构建快照后 `get_current_snapshot` 返回可读文件；`SnapshotMeta.last_log_id/last_membership` 与构建点一致。
- AC-02：安装快照后 MVCC 历史读、水位、applied、membership 与快照点一致；发布视图先于 apply 返回。
- AC-03：`SnapshotPolicy::LogsSinceLast` 触发构建，随后 OpenRaft 能 purge；旧快照文件被清理。
- AC-04：快照 payload 校验 region_id/format_version；损坏或错 region 不发布部分状态。
- AC-05：接收失败的临时文件被删除；current 快照句柄 Drop 不删除正式文件；install 成功后临时文件 rename 为正式文件。
- AC-06：`SnapshotStore::new`（由 `create_raft` 装配）发现 region snap 目录非空时返回具名 `RaftStartError`；`StateMachine::new` 不承担目录检查、不 panic（fresh-start 不允许静默把旧快照当空状态）。

**验证**：`cargo test -p server` 状态机快照构建/安装用例（不做进程重启恢复）。

**依赖项**：TASK-007A。

**可能涉及的文件**：`server/src/raft/snapshot.rs`、`server/src/raft/state_machine.rs`、`server/src/raft.rs`、`server/src/config.rs`、`server/tests/unit/raft/state_machine.rs`。

**估算范围**：M。

#### TASK-008：快照传输与 learner 追赶

**描述**：联调出站 `install_snapshot`、入站服务、`SnapshotFile` 分块接收与安装；验证日志已 purge 的 learner 通过快照追赶。

**验收条件**：
- AC-01：真实 socket 下 2 组 Raft，leader 先写日志、构建快照并 purge，再 add_learner；learner 安装快照后数据/水位一致。
- AC-02：快照分块 offset/done/snapshot_id 不匹配时可重试或重置；安装失败不发布部分状态。
- AC-03：安装完成后 learner 的 applied/membership 使后续 append 正常继续。

**验证**：`cargo test -p server` 快照传输集成用例（真实 localhost listener，不使用 mock 网络）。

**依赖项**：TASK-006、TASK-007B。

**可能涉及的文件**：`server/src/raft/net.rs`、`server/src/server/raft.rs`、`server/src/raft/state_machine.rs`、`server/tests/` 新集成用例。

**估算范围**：M。

#### 检查点：快照追赶
- leader purge 后新 learner 能通过快照追平。
- purge 后 follower 的日志状态与快照 meta 一致。
- 无部分安装导致的视图不一致。

### 阶段 E：心跳与路由

#### TASK-009A：完整心跳、水位与变化触发

**描述**：仅当前 leader 上报 RegionHeartbeat，携带完整 peers/progress/leader store；watermark 改用业务 F；leader/term 变化立即心跳；同步 `request-flow.md` 的心跳/路由与 client listener 门禁条款。

**验收条件**：
- AC-01：RegionHeartbeat 的 peers 与 Scheduler 静态记录一致；progress 属于记录成员且只来自 leader 的 replication 目标；leader store 正确。
- AC-02：leader/term 变化在一个检查周期内上报；watermark 等于 AppliedView F。
- AC-03：非 leader 不发送 RegionHeartbeat，不用本地 last_log_index/空 progress 覆盖 Scheduler；leader 切换后新 leader 立即建立/重建流并上报。
- AC-04：client listener 门禁分层：leader 等首次 RegionHeartbeat ACK；follower 在成员收敛后 listen，不等待本地心跳；leader 在 ACK 前失去 leadership 时按 follower 路径 listen，不得死等。

**验证**：`cargo test -p server`、`cargo test -p scheduler` 心跳用例。

**依赖项**：TASK-006。

**可能涉及的文件**：`server/src/node.rs`、`server/src/server.rs`、`server/src/scheduler.rs`、`server/tests/unit/server.rs`、`server/tests/unit/scheduler.rs`。

**估算范围**：M。

#### TASK-009B：NotLeader 错误与客户端路由修正

**描述**：新增 `NotLeader` 错误、Peer 写/读屏障映射、gRPC 信封与 Go client 路由修正。可选优化：写路径在 TSO 取号前用 `metrics.state == Leader` 预检，提前返回 NotLeader，避免 follower 白烧 revision；不设为阻断条件。

**验收条件**：
- AC-01：非 leader 的写/读屏障返回 `NotLeader`，携带可得 leader_store_id/leader_peer_id。
- AC-02：Go client 用 leader_store_id 更新 route 并重试成功；缺失时 invalidate 后重取；不重放未知写。
- AC-03：`compat.ClassifyError` 对 NotLeader 给出 RefreshMetadata + NotApplied；现有 NotAdmitted/OutcomeUnknown 语义不变。
- AC-04：`generate.sh` 重新生成 Go 绑定且不改动非目标生成物。

**验证**：`cargo test -p server`；`cd client/go && go test ./... && go test -race ./...`。

**依赖项**：TASK-009A。

**可能涉及的文件**：`server/src/peer.rs`、`server/src/peer/execution.rs`、`server/src/service.rs`、`protos/kubemeta/error.proto`、`client/go/internal/compat/errors.go`、`client/go/client/v3/runtime.go`。

**估算范围**：M。

### 阶段 F：多节点运行与验收

#### TASK-010：devstart 多节点编排与端到端运行

**描述**：扩展 devstart 拉起 1 Scheduler + N Server，生成独立配置；readiness 等待 Scheduler 路由出现 leader，并通过 leader 的 client_url 完成一次真实 Range/CAS。

**验收条件**：
- AC-01：N=3 冷启动成功；三个 Store 的日志/快照目录隔离；`bootstrap=true` 仅一个。
- AC-02：Scheduler 的 GetRegion 返回完整 peers 与 leader；数据面读写成功。
- AC-03：退出时终止全部子进程并清理目录；任一子进程失败则整体失败。
- AC-04：`cargo fmt/test/clippy`、Go test 全绿；各行为引入 TASK 已在当轮回写对应活文档（invariants/module-boundaries/request-flow/api-subset），TASK-010 只做最终一致性检查与技术债登记。

**验证**：构建 `target/debug/{scheduler,server}`，运行 `go run ./cmd/devstart`（N=3），记录 GetRegion/读写证据。

**依赖项**：TASK-008、TASK-009B。

**可能涉及的文件**：`client/go/cmd/devstart/main.go`、`server/config/config.toml`、`.agents/docs/architecture/*`、`.agents/docs/stages/tech-debt-tracker.md`。

**估算范围**：M。

## 4. 验证命令

```bash
cargo fmt --all -- --check
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cd client/go && go test ./... && go test -race ./...
```

端到端：构建两个 Rust 二进制后运行多节点 devstart；以 Scheduler GetRegion、leader 的 Range、CAS 和 follower 的 NotLeader 作为证据。快照验收以真实 socket 的 leader+learner 集成用例为准，不做故障注入。

## 5. 风险与非目标

| 风险 | 影响 | 缓解 |
|---|---|---|
| peer listener 晚于 initialize | learner 复制持续退避，matched 等待超时，启动失败 | 启动顺序固定：bind → listen peer → create/start regions；有界等待返回具名错误 |
| learner 等待期间不可入站 | 无法追赶 | Raft 实例注册表先于 `Peer::start`，Router 后登记 |
| Scheduler 静态 peers 与 Raft 成员不一致 | 心跳被拒 | 心跳延迟到成员收敛；成形失败则启动失败 |
| 快照构建阻塞 SM worker | apply 停顿 | 克隆 imbl State 后独立任务 + spawn_blocking 编码 |
| gRPC 消息过大 | append/snapshot 失败 | chunk 1 MiB、消息上限 16 MiB、max_payload_entries 64 |
| `install_snapshot_timeout` 默认 200 ms | 快照传输超时 | 配置提升到 30 s |
| fresh-start 无节点重入 | 节点重启后无法回组 | 本轮明确不支持；需要时另立身份持久化阶段 |
| 无 Scheduler 驱动补副本 | 节点永久丢失后无自愈 | 本轮只做启动成形；补副本另立阶段 |

非目标：Scheduler 副本检查与调度指令、CreateReplica、过期副本自毁、Split、多 Region、Compact/Watch/Lease、重启恢复、TLS/鉴权、跨节点快照压缩。

## 6. 裁决记录（2026-10-18）

| ID | 问题 | 裁定 |
|---|---|---|
| D1 | 集群成形：单 voter → learner → voter，还是所有节点同 membership initialize，还是 Scheduler 驱动动态成员 | 单 voter → learner → voter |
| D2 | 节点重启/重入：本轮不做，还是持久化身份允许清空数据后重入 | 本轮不做，仅整套集群冷启动 |
| D3 | 快照内容：逻辑 MVCC 记录，还是直接 serde 内部 State | 逻辑 MVCC 记录 |
| D4 | Raft wire：bincode payload 的 gRPC 信封，还是 protobuf 镜像 OpenRaft 消息 | gRPC 信封 + bincode payload |
| D5 | 非 leader/切换：是否同步实现 NotLeader + client 路由修正 + 立即心跳 | 实现 |
| D6 | Scheduler 状态：Bootstrap V2 不迁移，还是兼容 V1 旧记录 | V2 冷启动、不迁移 |

后续实施按 `stage` 技能立项；本文件不是 Stage、Spec 或 ADR，不替代 Stage 门禁。
