# OpenRaft v0.9.25 接入设计（kimi-design）

**日期**：2026-09-10
**状态**：应然设计，待评审
**所属 Stage**：[004-openraft-integration](./STAGE.md)
**上游基准**：openraft v0.9.25（tag `v0.9.25`，VCS `8815cdba`）、rust-rocksdb 0.25.0（bundled RocksDB C++ v11.8.1）、etcd v3.6.5、Kubernetes v1.35.5

## 1. 目标与边界

用真实 Raft 共识路径替换 Stage 003 的进程内直通 Peer，在单节点上跑通完整 Raft 流程：选举、proposal、commit、apply、线性一致读、快照、日志清理、崩溃重启恢复。

**已确认的决策前提**（用户裁定，2026-09-10）：

1. 状态机数据留在内存（imbl），RocksDB 只承载 Raft 日志、vote/committed 水位与快照；重启靠 snapshot + 日志重放重建状态机；
2. 命令信封按全量设计：本阶段只实现 `Txn` 的 raft 化，Watch/Lease/Compact 的命令形态与 raft 化路径在设计层定型，不实现；
3. 单 Region 起步，但 Region/Peer 元数据、路由表与 RocksDB key 编码全部按 multi-raft 设计；
4. RocksDB 单实例多 ColumnFamily，Region 间用 key 前缀隔离。

**不做**：

- 多节点部署、网络复制的真实实现（网络层给最小空实现，见 §9）；
- Watch 事件流、Lease 生命周期、Compact 水位与物理压缩的实现（沿用 Stage 003 的范围外裁定）；
- 多 Region 分裂/合并/调度；
- MVCC 数据落盘（状态机持久化引擎替换是独立 Stage）。

## 2. 现状与接入点

当前调用链（Stage 003 实然）：

```text
KV Service → Router → Peer(Mutex<Option<MvccStateMachine>>) → MvccStateMachine
                                          └─ MvccReader ─→ ArcSwap<AppliedState{state, revision}>
```

接入点收敛在 Peer 一层：

- `Peer::txn(TxnCommand)` 由「锁内直接 apply」改为「`Raft::client_write` → 等待 apply 响应」；
- `Peer::range(RangeCommand)` 由「直接读快照」改为「`Raft::ensure_linearizable` → 读快照」；
- `MvccStateMachine` 的所有权从 Peer 的 Mutex 移入 openraft 状态机 worker（openraft 的 `RaftStateMachine` 实现体），Peer 不再持有可变状态；
- `MvccReader`/`MvccSnapshot` 与 ArcSwap 发布机制不变，继续服务读路径；
- Service、Command 转换、错误契约、proto 映射全部不动。

Stage 002/003 已固定的、本设计必须遵守的不变量：

- apply 顺序：执行命令 → 推进 revision 与 applied index → **先 ArcSwap 发布快照，再完成 proposal/read waiter**（[KV-STATE-MACHINE-DESIGN §10](../002-project-skeleton-data-model/KV-STATE-MACHINE-DESIGN.md)）；每次 apply 包括无 keyspace change 的 apply 都必须推进 applied index 并重新发布——当前 `apply_txn` 只在 keyspace 变化时发布，需要改造（§6.2）；
- Command 不依赖 proto/tonic，是 raft log 的稳定载荷；
- revision 由状态机在确定的 apply 顺序中分配，不由 RPC 层分配；
- 每个写事务最多一个 keyspace change，revision 为 `i64`。

## 3. 依赖与工具链决策

| 决策 | 选择 | 依据 |
|------|------|------|
| openraft 版本 | `=0.9.25` 精确钉版 | 1.0 前 API 不稳定，升级需显式评审；官方声明 API 可能变化 |
| openraft features | `["storage-v2", "serde"]` | v2 存储 trait（`RaftLogStorage`+`RaftStateMachine`）继承私有 `Sealed`，只有 `storage-v2` 允许第三方直接实现；`serde` 为 `D`/`R`/`Entry`/`LogId`/`Vote` 等提供序列化 bound。注意 `storage-v2` 在 0.9 仍标注 temporary/unstable，接受版本线内 API 变化风险 |
| rust-rocksdb 版本 | `rocksdb = "0.25"`（MSRV 1.88，bundled C++ v11.8.1） | 当前工具链 rustc 1.96.1 满足 MSRV；edition 2024 消费 edition 2021 依赖无兼容问题（上游 PR #1018 已处理 `unsafe_op_in_unsafe_fn`） |
| C++ 构建环境 | g++ 11.4 或 clang 20（本机均具备） | RocksDB v11.8.1 要求 C++20；若 g++ 构建失败，以 `CXX=clang++` 兜底 |
| 日志/快照编码 | serde + bincode 2（`bincode::serde`），2 字节格式版本前缀 | 官方 rocksstore 示例用 serde_json，但 Kubernetes value 可达 MiB 级，JSON 对字节数组走 base64，体积 +33% 且慢；bincode 对 `Bytes`（serde feature）走 `serialize_bytes`，紧凑且快。版本前缀为格式演进留口 |
| 运行时 | 沿用 `TokioRuntime`（`declare_raft_types!` 默认值） | openraft 依赖 tokio ^1.22，与现有 `tokio = "1"` 兼容 |

**未采用**：prost 编码 command（命令类型不是 proto 消息，引入第二套 derive 体系）；serde_json（体积与速度）；rocksdb `TransactionDB`（跨 CF 原子写用普通 `WriteBatch` + 共享 WAL 即可，事务的冲突检测/锁对本场景是多余开销）。

## 4. 总体结构

```text
KV/Lease/Watch/Maintenance Service
        │  (proto ⇄ Command 转换、错误映射，不改动)
        ▼
Router ── ArcSwap<RouteTable>（key range → RegionId）
        │
        ▼
Peer（每个 Region 一个）
  ├── Arc<Raft<RegionTypeConfig>>      // openraft 实例
  ├── MvccReader                        // 读快照
  └── RegionMeta                        // 元数据缓存
        │
        ▼
openraft RaftCore
  ├── RaftLogStorage ──→ RocksDB（单实例多 CF，region 前缀隔离）
  └── RaftStateMachine ──→ RegionStateMachine
         ├── MvccStateMachine（唯一 writer，锁消失：worker 独占 &mut）
         ├── applied LogId / StoredMembership
         └── ArcSwap 发布（含 applied_index）──→ MvccReader
```

模块布局（`模块名.rs + 模块名/`，沿用现有约定）：

```text
server/src/
├── raft.rs
├── raft/
│   ├── types.rs          // RegionTypeConfig、RaftCommand/RaftResponse 信封、RegionId
│   ├── log_store.rs      // RaftLogStorage + RaftLogReader 实现
│   ├── state_machine.rs  // RaftStateMachine + RaftSnapshotBuilder 实现
│   ├── network.rs        // 单节点最小 RaftNetworkFactory/RaftNetwork
│   └── snapshot.rs       // 快照文件读写、meta 持久化、tmp+rename
├── store.rs              // RocksDB 打开、CF 描述符、key 编码/解码
├── region.rs             // RegionMeta、PeerMeta、RegionEpoch、RouteTable
└── peer.rs               // 改造：client_write/ensure_linearizable 驱动
```

`region.rs` 独立成文件而不是塞进 `raft/`：Region 元数据属于路由与存储布局层，multi-raft 时 Router、Peer、存储都消费它，不只 raft 实现。

## 5. 类型配置与命令信封

### 5.1 RegionTypeConfig

```rust
openraft::declare_raft_types!(
    pub RegionTypeConfig:
        D            = RaftCommand,
        R            = RaftResponse,
        NodeId       = u64,
        Node         = openraft::BasicNode,
        Entry        = openraft::Entry<RegionTypeConfig>,
        SnapshotData = std::io::Cursor<Vec<u8>>,
        Responder    = openraft::impls::OneshotResponder<RegionTypeConfig>,
        AsyncRuntime = openraft::TokioRuntime,
);
```

事实依据（v0.9.25 源码核实）：

- 0.9 关联类型名是 `D`/`R`（bound 分别为空 trait `AppData`/`AppDataResponse`，serde feature 下追加 `Serialize + for<'a> Deserialize<'a>`）；
- 默认 `SnapshotData = Cursor<Vec<u8>>`，满足 `AsyncRead+AsyncWrite+AsyncSeek+Unpin`；快照先在内存拼完整字节（当前规模可接受，见 §13 风险）；
- 默认 `LeaderId { term, node_id }` 为全序（不开 `single-term-leader`），`LogId` 持久化形状因此固定；
- 网络层即使单节点也必须提供实现（`Raft::new` 的 where-clause 无条件要求）。

### 5.2 命令信封（全量设计，本阶段只实现 Txn）

按 Stage 003 facade 设计的作用域拆分定型（[FACADE-STORAGE-SEMANTICS-DESIGN §3.1](../003-fake-raft-facade/FACADE-STORAGE-SEMANTICS-DESIGN.md)）：

```rust
/// Raft log 载荷。serde 编码，bincode，带格式版本前缀。
pub(crate) enum RaftCommand {
    /// 数据 Region 命令：按 key 路由到目标 Region 的 raft group。
    Region(RegionCommand),
    /// 全局系统命令：路由到 system raft group（RegionId = 0，保留）。
    /// 本阶段无生产者；多 Region 落地前 system 命令可临时并入数据 group。
    System(SystemCommand),
}

pub(crate) enum RegionCommand {
    Txn(TxnCommand),                              // 本阶段实现
    LeaseAttach { key: Bytes, lease_id: i64 },    // 保留：Lease 立项时落地
    LeaseDetach { key: Bytes },                   // 保留
    LeaseRevokeKeys { lease_id: i64, keys: Vec<Bytes> }, // 保留
}

pub(crate) enum SystemCommand {
    LeaseGrant(LeaseGrantCommand),           // 保留
    LeaseRevoke { lease_id: i64 },           // 保留
    SetCompactRevision { revision: i64 },    // 保留
}

pub(crate) enum RaftResponse {
    Region(RegionApplyResult),   // 本阶段只有 Txn(TxnOutcome)
    System(SystemApplyResult),   // 保留
}
```

约束：

- `LocalMaintenance::CompactBatch` **永不进入信封**：物理压缩是节点本地行为，与 RaftApply 平级进入唯一 State owner，复制它会破坏各副本物理进度独立的语义；
- 信封内不携带 `region_id` 路由字段：写入路径由 Router 选择 group，信封抵达状态机时所属 Region 已由存储/状态机实例确定。log key 的 region 前缀（§7）承担磁盘上的归属标识；
- Watch 不产生 raft 命令：`WatchCreate/Cancel/Progress` 是流注册行为，不属于复制状态；Watch 的事件源是 apply 后的 `AppliedEvent` 通道（Stage 003 设计保留），本阶段不实现；
- 信封加 serde derive 的位置是 `command/` 模块——`command` 不依赖 proto/tonic 的约束保持成立，serde 是编码库不是协议依赖。

### 5.3 Lease/Watch/Compact 的 raft 化路径（设计定型，不实现）

- `LeaseGrant`：RPC 层对 id=0 的请求由未来 LeaseCoordinator 分配正 ID，再以具体 ID 作 `SystemCommand` 进 system group；不推进 MVCC revision；
- `SetCompactRevision`：逻辑水位经 system group 复制后向各 Region 安装；物理压缩 `CompactBatch` 节点本地执行；
- `LeaseAttach/Detach/RevokeKeys`：随写路径进数据 Region group，与 Txn 共序；
- Watch：不 raft 化；多 Region 后由各 Region apply 点向 WatchDispatcher 发 `AppliedEvent`，resolved revision 由调度层推进。

## 6. 状态机实现（RaftStateMachine）

### 6.1 结构

```rust
pub(crate) struct RegionStateMachine {
    mvcc: MvccStateMachine,          // 唯一 writer；openraft SM worker 独占 &mut 驱动
    applied: Option<LogId<u64>>,     // 最后 apply 的 log id
    membership: StoredMembership<u64, BasicNode>,
    snapshot_store: SnapshotStore,   // 快照文件 + meta 读写
}
```

`MvccStateMachine` 的所有权从 `Peer` 的 `Mutex<Option<..>>` 迁到这里。锁消失的依据：openraft 对单一 `RaftStateMachine` 实例的 `apply` 调用是串行的（SM worker 单任务驱动），「唯一 writer」由 openraft 的调用契约保证，不再需要 Mutex 表达。`MvccReader` 在构造时照常从 `MvccStateMachine` 派生并交给 Peer。

### 6.2 apply 与发布顺序改造

`MvccStateMachine` 增加 raft 入口（保留现有 `apply_txn` 语义，包一层水位）：

```rust
pub(crate) fn apply_at(&mut self, index: u64, txn: TxnCommand) -> TxnOutcome {
    debug_assert!(index > self.current.applied_index);
    let outcome = self.apply_txn_inner(txn);   // 现有逻辑：compare/分支/revision
    self.current.applied_index = index;
    self.published.store(Arc::new(self.current.clone()));  // 无条件重新发布
    outcome
}
```

与现状的两处差异：

1. `AppliedState` 增加 `applied_index: u64`，与 `state`、`revision` 在同一 `Arc` 中原子发布——禁止分开发布形成跨版本组合（Stage 002 §5）；
2. **无条件发布**：当前只在 keyspace 变化时发布，接入 raft 后无 keyspace change 的 apply（compare 失败、空删除、blank entry）也必须推进 applied index 并发布，否则线性一致读的 `applied_index >= read_index` 检查可能永远等不到水位（Stage 002 §10 已预见）。

发布先于 waiter 完成：openraft 的 `client_write` 在 SM `apply` 返回响应后才完成 `OneshotResponder`，而发布发生在 `apply_at` 内部——顺序天然满足「先发布、后通知」。

`apply(entries)` 对 entry 类型的处理：

| EntryPayload | 行为 |
|---|---|
| `Blank` | 不碰 MVCC；推进 applied index 并发布 |
| `Normal(RaftCommand::Region(RegionCommand::Txn))` | `apply_at`，产出 `RaftResponse::Region(Txn(..))` |
| `Normal(System(..))` 及保留变体 | 本阶段无生产者；实现体返回确定性错误或 no-op，禁止 panic |
| `Membership(m)` | 更新 `membership = StoredMembership::new(Some(log_id), m)`；推进 applied index |

`applied_state()` 返回 `(self.applied, self.membership.clone())`，供 openraft 启动时确定重放起点。

### 6.3 快照（build / install / get_current）

`get_snapshot_builder()` 返回持有当前 `AppliedState` 克隆的 builder——imbl 持久化数据结构克隆是 O(1) 结构共享，序列化（可能 MiB 级）发生在 builder 内、离开 apply 热路径。

快照 payload（bincode，版本前缀）：

```rust
struct SnapshotPayload {
    format_version: u16,
    revision: i64,
    state: State,        // imbl 树整体 serde；需给 State/KeyIndex 等内部类型加 derive
}
```

`SnapshotMeta { last_log_id, last_membership, snapshot_id }` 由 openraft 类型承载；`snapshot_id` 用 `{term}-{index}-{unix_nanos}` 保证唯一。

持久化（见 §7 CF 布局）：

1. payload 写入 `data/snapshots/<snapshot_id>.bin.tmp`，fsync 后 rename 为正式名（原子发布）；
2. `SnapshotMeta` bincode 写入 `raft_meta` CF 的 `snap_meta` key（marker 后写，崩溃时留下孤儿文件，启动时清理）；
3. 删除更旧的快照文件与 meta。

`get_current_snapshot()` 读 meta、打开文件返回 `Cursor`；`install_snapshot()`（多节点才触发，本阶段完整实现）：解码 payload → `MvccStateMachine::from_snapshot(state, revision, applied_index)` 重建并原子替换发布点 → 更新 `applied`/`membership` → 清理旧快照。`begin_receiving_snapshot()` 返回 `Cursor<Vec<u8>>`。

### 6.4 快照策略与日志清理

`Config`：`snapshot_policy = SnapshotPolicy::LogsSinceLast(N)`（默认 N=5000 沿用 openraft 默认，做成配置项），`max_in_snapshot_log_to_keep = 1000`。openraft 在快照完成后自动 purge `<= snapshot_last_log_id - keep` 的日志，经 `RaftLogStorage::purge` 落到 §7 的 marker + delete_range。手动维护口：`raft.trigger().snapshot()` / `raft.trigger().purge_log(upto)`。

## 7. RocksDB 存储布局（单实例多 CF）

### 7.1 CF 划分

| CF | 内容 | key 编码 |
|---|---|---|
| `default` | 不用（open 时自动存在） | — |
| `raft_log` | raft 日志条目 | `[region_id: BE u64][log_index: BE u64]` → bincode(`Entry`) |
| `raft_meta` | raft 运行元数据 | `[region_id: BE u64][tag: u8]`：`0x01` vote、`0x02` committed、`0x03` last_purged_log_id、`0x04` snapshot meta |
| `node_meta` | 节点与 Region 元数据 | 见 §10.3 |

共用一个 WAL——这是跨 CF `WriteBatch` 原子写与一致恢复成立的基础。BE 编码使数字序与 RocksDB 默认 bytewise comparator 字典序一致，日志天然按 index 有序。

### 7.2 RaftLogStorage 实现要点

- `append(entries, callback)`：一个 `WriteBatch` 内逐条 `put_cf(raft_log, key, bincode(entry))`，`write_opt(WriteOptions{sync:true})` 成功后立即 `callback.log_io_completed(Ok(()))` 再返回。依据：openraft RaftCore `append(...).await?` 后等待 callback oneshot；callback 成功必须等价于已落盘（官方 rocksstore-v2 示例即 put + `flush_wal(true)` + callback）。选择 `WriteOptions::sync` 而非 `flush_wal`：一条写路径一次 fsync，语义直接。**已知取舍**：fsync 阻塞 RaftCore 写循环，单节点可接受；group commit（append 写内存→独立 flusher 批量 `flush_wal`→统一完成 callback）列为性能优化，不在本阶段；
- `try_get_log_entries(range)`：`ReadOptions::set_iterate_upper_bound(region||end)` + `IteratorMode::From(region||start, Forward)`，解码至越界即停。`From` 的 seek 语义是 `>= target`；范围允许少返回（空洞不存在，由写入路径保证）；
- `truncate(log_id)`：`delete_range_cf(raft_log, region||index, (region+1)||0)`，删除 `[index, +∞)`，用下一 region 前缀作开上界，回避 `u64::MAX` 哨兵不包含端点的问题；
- `purge(log_id)`：**先写** `raft_meta` 的 `last_purged` marker（sync），**再** `delete_range_cf(raft_log, region||0, region||(index+1))`。崩溃只留可忽略的旧日志，openraft 忽略 `last_purged_log_id` 及以前的条目（官方示例同款顺序）；`index+1` 溢出只在 `u64::MAX`，debug_assert 防护；
- `save_vote(vote)`：`put_cf(raft_meta, region||0x01, bincode(vote))`，`sync:true` 落盘后返回——vote 是选举正确性前提，不允许异步；
- `read_vote` / `get_log_state`（`last_purged` + 日志 CF 反向 seek 末条）照编码直读；
- `save_committed`/`read_committed`：**实现**（有默认 no-op，但本设计 apply 返回时不持久化状态机，持久化 committed id 让重启重放有精确上界，见 §8.4）。

Region 前缀的所有范围操作都以 `[region||0, (region+1)||0)` 为界——多 Region 共存时互不越界；删除整个 Region 时 `raft_log`/`raft_meta` 两个 CF 的 `delete_range` 放进**同一个** `WriteBatch` 获得跨 CF 原子性（`WriteBatchWithTransaction<true>` 不支持 DeleteRange，必须普通 batch）。

### 7.3 RocksDB 选项

- 显式 `set_compression_type(LZ4)`（wrapper 与 C++ header 对默认值的注释不一致，显式固定磁盘格式）；WAL compression 不开（wrapper 只支持 None/Zstd）；
- `create_if_missing(true)` + `create_missing_column_families(true)`；打开已有 DB 必须列出全部 CF；
- `raft_log` CF：`write_buffer_size` 默认 64 MiB 起步，日志为顺序写+范围删负载，不关闭 auto compaction（DeleteRange 依赖 compaction 回收）；
- 不开 row cache（与 range tombstone 不兼容，配置即 `NotSupported`）；`max_open_files = -1`（DeleteRange 官方建议）；
- **不启用** `manual_wal_flush`（raft 路径要求写入即受 WAL 保护）；
- rust-rocksdb 是同步 API，openraft 回调在 core/SM worker 任务内执行：接受阻塞（单节点规模）；不做 `spawn_blocking` 包装，避免无序化写入语义，性能立项时再评估。

## 8. 单节点 Raft 全流程

### 8.1 启动引导

```text
Server::bind(config)
  → 打开 RocksDB（4 CF）
  → 读 node_meta：NodeMeta/RegionMeta 表
  → 构造 log_store / state_machine（快照恢复，见 8.4）
  → Raft::new(node_id, config, network_factory, log_store, state_machine)
  → pristine 判定：read_vote() 为 None 且 get_log_state() 全空且无快照
      → raft.initialize(btreeset![node_id])
      → 非 pristine：跳过（重复 initialize 拒绝 split-brain 风险源）
  → 等待 metrics watch 出现 ServerState::Leader
  → 注册 tonic service，开始服务
```

事实依据：`initialize` 内部 `engine.elect()`，单 voter 立即自投票成为 leader 并提交 blank entry，无需手动 `trigger().elect()`，与 `enable_tick`/`enable_elect` 无关（v0.9.25 `engine_impl.rs` 与官方单节点测试核实）。`initialize` 要求 pristine（无日志且 vote 为 default），重复调用报错，因此 pristine 判定必须先做。

### 8.2 写路径（Txn）

```text
Txn RPC → TxnCommand（转换层校验不变）
  → Router::txn(key) → RouteTable 定位 Region → Peer
  → raft.client_write(RaftCommand::Region(RegionCommand::Txn(cmd))).await
      = append(sync 落盘 + LogFlushed) → commit → SM apply_at → OneshotResponder
  → ClientWriteResponse.data = RaftResponse::Region(Txn(TxnOutcome))
  → txn_response(outcome, kind, failure)（现有逻辑不变）
```

Put/DeleteRange 仍在转换层收敛为 `TxnCommand`，无新增 RPC 路径。`client_write`（等待 apply 的阻塞形式）而非 `client_write_ff`：facade 语义是「返回即已应用」，ff 形式把等待责任推给调用方，没有收益。

### 8.3 读路径（Range，线性一致）

```text
Range RPC → RangeCommand
  → Router::range → Peer
  → raft.ensure_linearizable().await → read_log_id
  → snapshot = MvccReader::load()
  → 防御检查 snapshot.applied_index >= read_log_id.index（不满足 → Unavailable）
  → FutureRev 判定（snapshot.revision，现有逻辑不变）→ range 读取
```

`ensure_linearizable` 一步完成 leader 确认 + 等待本地 apply 到 read id（0.9 推荐；`is_leader` 已 deprecated，`get_read_log_id` 还需自行等 apply）。单节点下它走 quorum 自确认，开销是一次 core 往返。Kubernetes 不用 `serializable=true`，全部读走线性一致路径；serializable 旁路（直接 load）留作已知优化点。

### 8.4 崩溃重启恢复

```text
打开 RocksDB → 加载最新快照（若存在）：重建 MvccStateMachine，applied = meta.last_log_id
→ Raft::new：applied_state() 返回 (快照 applied, 快照 membership)
→ openraft 以 applied 为起点重放 [applied+1, committed] 日志
   committed 上界来源：read_committed() 持久值；单节点重启重选 leader 后
   blank entry 提交也会把 commit index 推进到日志尾，双保险
→ 恢复完成，重新 initialize 判定为否，正常服务
```

**已确认的语义边界**：崩溃前 append 成功但 client_write 未响应的条目，重启后会被新 term 的 blank entry 连带提交并 apply——客户端对已收到错误的写可能观察到生效。这是 Raft at-least-once 的标准语义（etcd 相同），客户端重试去重由上层（Kubernetes retry + create/mod revision compare）保证，本系统不引入 request 去重表。

### 8.5 关闭

`raft.shutdown()`（等 RaftCore 与 tick 退出）→ flush WAL → 关闭 DB。`StorageError` 会被 openraft 转为 `Fatal` 并停止 raft：Peer 监听 `metrics().running_state`，Fatal 后拒绝新写（`PeerError::Unavailable` → gRPC `Unavailable`），维持 Stage 003 的 fail-closed 语义。锁中毒路径随 Mutex 删除而消失，fail-closed 职责转移到 Fatal 监听。

### 8.6 错误映射

| openraft 错误 | 条件 | PeerError | gRPC |
|---|---|---|---|
| `ClientWriteError::ForwardToLeader` | 单节点不应出现（出现即拓扑错误） | `Unavailable` | Unavailable |
| `CheckIsLeaderError::QuorumNotEnough` / 超时 | 失去 quorum | `Unavailable` | Unavailable |
| `Fatal(StorageError/Panicked/Stopped)` | 存储故障/关闭 | `Unavailable` | Unavailable |
| apply 内 `RevisionError::FutureRev` 等领域错误 | 现有语义 | 现有映射不变 | OutOfRange 等，消息文本不变 |

`ForwardToLeader` 在 0.9.25 仍存在（未删除），映射保留。etcd 对内部不可用的文本是 `etcdserver: request timed out` 等，本阶段沿用 `peer is unavailable`，不在本 Stage 对齐该文本。

## 9. 网络层（单节点最小实现）

`Raft::new` 无条件要求 `RaftNetworkFactory`，因此提供：

```rust
struct SingleNodeNetworkFactory;
struct UnreachableNetwork;   // append_entries/vote/install_snapshot 全部返回
                             // RPCError::Network(NetworkError)，不 panic
```

依据（v0.9.25 核实）：严格单 voter 时 openraft 对自身的 vote/heartbeat quorum 跳过网络调用，空实现不会被调用；但**一旦误加 learner/voter 或触发 snapshot 复制，返回错误的网络会让复制失败而不是 panic**——这是刻意的 fail-closed 选择。`new_client` 按契约不建立连接。多节点立项时以真实 gRPC transport 替换，同时需要实现 `full_snapshot`（或启用 `generic-snapshot-data` 自实现）——届时另行设计。

## 10. Multi-Raft 元数据规划

### 10.1 元数据类型

```rust
pub(crate) type RegionId = u64;        // 0 保留给未来 system group，数据 Region 从 1 开始
pub(crate) type NodeId = u64;          // 与 raft NodeId 同型

pub(crate) struct RegionEpoch { version: u64, conf_ver: u64 }
//   version:  分裂/合并时 +1（key range 变化 fencing）
//   conf_ver: 成员变更时 +1（副本集变化 fencing）

pub(crate) struct PeerMeta { node_id: NodeId, peer_id: u64 }

pub(crate) struct RegionMeta {
    id: RegionId,
    epoch: RegionEpoch,
    start_key: Bytes,                 // [start, end) 半开区间
    end_key: Bytes,                   // 空 = 无上界
    peers: Vec<PeerMeta>,
    state: RegionState,               // Running / Tombstone（分裂合并时墓碑）
}

pub(crate) struct NodeMeta { node_id: NodeId, advertise_addr: String, cluster_name: String }
```

本阶段实例化恰好一个 `RegionMeta { id: 1, epoch: {0, 0}, range: ["", ∞), peers: [self], state: Running }`。

### 10.2 路由表

```text
RouteTable = 按 start_key 有序的 RegionMeta 列表（ArcSwap 发布）
route(key) = 最后一个 start_key <= key 且 key < end_key 的 Region
```

Router 持有 `ArcSwap<RouteTable>`，每次请求一次原子加载；Region 分裂时整表替换（与 MVCC 发布同款机制，不引入第二套并发结构）。Peer 按 `RegionId` 组织：`HashMap<RegionId, Arc<Peer>>` 存于 Router。单 Region 时表长为 1，路由常数时间，不引入特例分支——**路由代码从第一天就走范围查找**，避免单 Region 快路径成为多 Region 时的死角。

### 10.3 `node_meta` CF 布局

| key | value |
|---|---|
| `node/info` | bincode(NodeMeta) |
| `regions/<region_id: BE u64>` | bincode(RegionMeta)，随 epoch 变化整写 |

Region 表同时是 RocksDB 数据归属的权威：`raft_log`/`raft_meta` 的 region 前缀必须与表内 id 一致；`Tombstone` 状态的 Region 数据保留至物理清理完成。

### 10.4 向 multi-raft 演进时已预留/未预留

已预留：

- 每个 Region 一个 raft group（一个 `Raft` 实例），共享同一 RocksDB 实例与 WAL，前缀隔离；
- RegionEpoch  fencing 字段就位（分裂/合并/成员变更时递增，请求携带 epoch 由 Peer 校验——校验逻辑本阶段不实现）；
- `RaftCommand::System` 与 RegionId 0 的 system group 位置；
- 快照 meta、日志、vote 全部按 region 前缀存取，多 group 无需改编码。

明确未预留（避免无消费者抽象，Stage 003 学习摘要的教训）：

- 不实现 Region 分裂/合并、调度器、balance；
- 不实现跨 Region 事务（Kubernetes 单点写模型不需要）；
- 不预建 `PeerStorage` 中间层或多 Peer 生命周期管理；
- 全局 revision 在 multi-raft 下的分配策略（group 内局部 vs 调度层分配）未定——Stage 002 §14 已列为待定，保持待定，不在本设计中虚构。

## 11. 配置与 CLI

`ServerConfig` 扩展：

```rust
pub struct ServerConfig {
    pub listen_address: SocketAddr,
    pub data_dir: PathBuf,          // 新增，必填
    pub node_id: u64,               // 新增，默认 1
    pub cluster_name: String,       // 新增，默认 "kubemeta"
    pub snapshot_logs_since_last: u64,  // 新增，默认 5000
}
```

CLI 对应 `--data-dir`、`--node-id`、`--cluster-name`、`--snapshot-logs-since-last`。openraft `Config` 其余字段用默认值（`election_timeout 150/300ms`、`heartbeat 50ms`、`max_payload_entries 300`、`purge_batch_size 1`），`Config::validate()` 只查 election/heartbeat/max_payload 三项，校验通过即可。`cluster_name` 需作为 initialize/网络握手的一致性标识（v0.9.25 initialize 同 config 并发安全、异 config split-brain 的防护手段）。

## 12. 模块依赖方向（改造后）

```text
service ──→ command ──→ （serde derive，无 proto 依赖）
service ──→ router ──→ peer ──→ raft（openraft 类型）
raft/state_machine ──→ mvcc::MvccStateMachine（唯一 owner）
raft/state_machine、raft/log_store ──→ store（RocksDB 句柄与编码）
router、peer ──→ region（RegionMeta/RouteTable）
mvcc ──→ command（单向，现状保持）
```

禁止方向：`command → mvcc`、`mvcc → raft`、`service → raft`（service 只认 Router/Peer 抽象，与 Stage 003 facade 意图一致）。

## 13. 风险与开放问题

| 风险 | 评估 | 对策 |
|---|---|---|
| `storage-v2` 在 0.9 标注 temporary/unstable | 版本线内 trait 可能再变 | 钉死 `=0.9.25`；升级单独评审；存储实现集中在 `raft/log_store.rs`、`raft/state_machine.rs` 两个文件 |
| 快照 `Cursor<Vec<u8>>` 全量内存缓冲 | 大 keyspace 下 build/install 双倍内存 | 当前规模接受；`generic-snapshot-data` 文件流式快照列为后续优化 |
| 每次 append 一次 fsync | 单节点吞吐受磁盘 fsync 上限约束 | 本阶段正确性优先；group commit flusher 列为性能立项输入 |
| apply 在 openraft worker 内同步执行 rocksdb/serde | 阻塞 core 循环 | 单节点可接受；snapshot build 已通过 builder 克隆移出热路径 |
| 状态机全量 serde 序列化成本 | imbl 树 serde 为逐元素 walk | snapshot 由阈值触发（默认 5000 条）；观测后调参 |
| RocksDB C++20 编译 | g++ 11.4 可能踩坑 | clang 20 兜底（`CXX=clang++`）；CI 固定编译器 |
| 重启重放上界依赖 `save_committed` 实现质量 | 实现遗漏 → 重放不完整 | §7.2 明确要求实现；恢复路径列入验证矩阵 |
| openraft 启动重放行为 | 报告未逐行核实「自动重放 committed」 | 实现阶段以重启持久化测试实测验证（§14），若不符预期以 `save_committed` + 手动触发兜底 |
| `initialize` 并发/重复调用 | 异 config 并发 initialize 会 split-brain | pristine 判定前置 + `cluster_name` 一致性校验 |

## 14. 验证计划（实现阶段执行）

理论推导的验收矩阵，全部围绕可观察行为：

1. **存储层**：append/get/purge/truncate roundtrip；purge 后 `get_log_state` 的 `last_purged` 正确；vote 落盘后重开可读；跨 CF `WriteBatch` 原子性（Region 删除不留半边）；
2. **状态机**：apply 推进 applied_index 并无条件发布（含 blank/compare 失败）；snapshot build→install roundtrip 状态等价；`applied_state` 与快照 meta 一致；
3. **单节点端到端（真实 TCP）**：启动自选主；Txn 写 → Range 读回；FutureRev 等错误契约不变（Stage 003 的 38 项测试随 facade 语义迁移更新）；
4. **崩溃恢复**：写入 → SIGKILL → 重启 → 数据完整读回；写入超过 snapshot 阈值 → 触发快照与 purge → SIGKILL → 重启 → 从快照+残日志恢复；
5. **fail-closed**：注入存储错误 → raft Fatal → 写返回 Unavailable；
6. **门禁**：`cargo test -p server`、fmt、clippy `-D warnings`、workspace check（沿用 Stage 003 门禁）。

## 15. 附录：外部 API 事实来源

openraft v0.9.25（tag `8815cdba`，[docs.rs](https://docs.rs/openraft/0.9.25/openraft/)）：

- [`RaftTypeConfig`](https://docs.rs/openraft/0.9.25/openraft/type_config/trait.RaftTypeConfig.html)、[`declare_raft_types!`](https://github.com/datafuselabs/openraft/blob/v0.9.25/openraft/src/raft/mod.rs#L95-L177)
- [`RaftLogStorage`/`RaftStateMachine`（storage/v2.rs）](https://github.com/datafuselabs/openraft/blob/v0.9.25/openraft/src/storage/v2.rs)、[`LogFlushed::log_io_completed`](https://github.com/datafuselabs/openraft/blob/v0.9.25/openraft/src/storage/callback.rs#L14-L47)
- [`Raft::initialize`/`client_write`/`ensure_linearizable`/`trigger`/`shutdown`](https://github.com/datafuselabs/openraft/blob/v0.9.25/openraft/src/raft/mod.rs)
- [单节点引导（engine_impl.rs L199-L214、t10_single_node.rs）](https://github.com/datafuselabs/openraft/blob/v0.9.25/openraft/src/engine/engine_impl.rs#L199-L214)
- [0.8→0.9 升级指南](https://docs.rs/openraft/0.9.25/openraft/docs/upgrade_guide/upgrade_08_09/index.html)、[feature matrix](https://docs.rs/crate/openraft/0.9.25/features)
- 官方 rocksdb 参考实现（release-0.9 分支）：[`stores/rocksstore-v2/src/lib.rs`](https://github.com/databendlabs/openraft/blob/release-0.9/stores/rocksstore-v2/src/lib.rs)、[`examples/raft-kv-rocksdb/src/store.rs`](https://github.com/databendlabs/openraft/blob/release-0.9/examples/raft-kv-rocksdb/src/store.rs)

rust-rocksdb 0.25.0（[crates.io](https://crates.io/crates/rocksdb/0.25.0)、[docs.rs](https://docs.rs/rocksdb/0.25.0/rocksdb/)、bundled [RocksDB v11.8.1](https://github.com/facebook/rocksdb/tree/abeebd9630f11bd08c28b7bd43c7bdfc62050654)）：

- 多 CF：`open_cf_descriptors`/`ColumnFamilyDescriptor`；原子写：普通 `WriteBatch` + 共享 WAL；durability：`WriteOptions::set_sync(true)` / `flush_wal(true)`
- seek 语义：`From(key, Forward)` = `>= target`；`set_iterate_upper_bound` 开区间
- DeleteRange：range tombstone，`[from, to)`，与 row cache 不兼容，建议 `max_open_files = -1`，不支持事务 batch
- checkpoint 在 `rocksdb::checkpoint` 模块（无 `DB::checkpoint`）；MSRV 1.88，edition 2021

内部设计依据：Stage 002 [KV-STATE-MACHINE-DESIGN](../002-project-skeleton-data-model/KV-STATE-MACHINE-DESIGN.md)（发布顺序、线性一致读）、[MODULE-LAYOUT-DESIGN](../002-project-skeleton-data-model/MODULE-LAYOUT-DESIGN.md)（模块边界）；Stage 003 [FACADE-STORAGE-SEMANTICS-DESIGN](../003-fake-raft-facade/FACADE-STORAGE-SEMANTICS-DESIGN.md)（命令作用域拆分）、[ADR-008](../003-fake-raft-facade/docs/adr/ADR-008-minimal-server-router-peer-facade.md)（最小门面）、[ADR-012](../003-fake-raft-facade/docs/adr/ADR-012-peer-direct-state-ownership.md)（Peer 所有权，本设计将其 Mutex 所有权迁移至 openraft worker）。
