# astra-design：OpenRaft v0.9.25 单节点完整接入设计

**日期**：2026-09-10  
**状态**：理论设计提案，待决策者审阅；不是实现完成声明，也不是已批准规格。  
**基准**：Kubernetes v1.35.5 实际使用的 etcd v3.6.5 API 子集。  
**产出边界**：只研究源码、推导协议和记录设计；本轮不增加依赖、不修改 Rust 实现、不运行部署或性能实验。

## 1. 结论与目标解释

建议采用以下架构：

1. **一个真实 OpenRaft 实例、一个 voter、一个数据 group**。所有已支持的 Txn 都经过 proposal → 持久日志 → quorum commit → 持久 committed → apply → 响应；Range 使用真实线性读屏障。单节点 quorum 为自己，但绝不绕过 Raft。
2. **rust-rocksdb 负责 Raft 日志及元数据，不替换现有内存 MVCC 后端**。MVCC 状态机通过持久快照和已提交日志恢复。强制实现 `save_committed/read_committed`，不用它们的默认空实现。
3. **OpenRaft 的状态机 worker 是唯一 writer**。保留已有确定性 MVCC 事务算法，把原子发布边界提升为包含 MVCC 根、revision、last-applied 和 membership 的统一已应用视图。
4. **流式文件快照**保存全部 MVCC 历史和墓碑。快照文件先持久化，再提交 RocksDB 中的 current-snapshot 指针，最后才允许删除其覆盖的 Raft 日志。
5. **从第一版就按 group 隔离持久元数据**，区分 cluster、物理 node、Raft group、Raft log index 和业务 revision。只支持一个业务 group，不提前制造 scheduler、system group、Region 分裂或全局 revision 分配器。
6. **成功响应意味着可从本机稳定存储恢复**，不意味着单机磁盘故障可用。单节点没有副本冗余，不能宣传高可用。

这里的“完整状态机”是：完整实现 OpenRaft `RaftStateMachine`、`RaftSnapshotBuilder` 契约，正确处理 Normal、Blank、Membership，以及现有 Txn/Range 的持久恢复。它**不是**补齐全部 etcd RPC。Watch、Lease、Compact、Maintenance Snapshot 等此前范围外功能仍保持明确的 `UNIMPLEMENTED`。

本设计没有需要先行回答才能继续推导的疑问。需要审阅的新增选择集中在 §18；在批准前均是提案。

## 2. 当前仓库事实与不能丢失的约束

### 2.1 当前 Stage 与历史决策

当前 Stage 004 的 MISSION 是用真实 OpenRaft 取代进程内 fake facade；成功标准、范围边界尚未展开。

Stage 003 已完成的实际方案是 `Server → Router → Peer → MvccStateMachine`，并不存在名为 FakeRaft 的共识模拟器。其 [最小门面规格](../003-fake-raft-facade/spec/minimal-facade.md) 和 [ADR-008](../003-fake-raft-facade/docs/adr/ADR-008-minimal-server-router-peer-facade.md) 已取代早期 Region、PeerStorage、system Region 等门面要求；[ADR-012](../003-fake-raft-facade/docs/adr/ADR-012-peer-direct-state-ownership.md) 确定了当前 Peer 直接持有状态机的方案。

来源冲突说明：最小门面规格的项目结构表仍残留“owner 队列”措辞，但其假设、ADR-012 和当前 `peer.rs` 都已明确为 Mutex 直接所有权。本文以后一组一致证据为准，不把残留描述重新引入架构，也不修改已封版 Stage 的历史文档。

旧 [FACADE-STORAGE-SEMANTICS-DESIGN](../003-fake-raft-facade/FACADE-STORAGE-SEMANTICS-DESIGN.md) 中 Watch、Lease、Compact 和 multi-raft 内容只能作为未来设计输入，不能当成当前已实现或本轮自动继承的任务。

### 2.2 实现事实

| 位置 | 当前事实 | 本轮影响 |
|---|---|---|
| `server/src/server.rs` | `bind` 绑定真实 TCP；`serve` 注册四类 tonic Service，管理 shutdown | 保留 API 外观，增加持久恢复和 Raft 生命周期 |
| `server/src/router.rs` | 只持有唯一 Peer，不解析 key，不维护路由表 | 本轮继续唯一业务目标，不增加分片路由算法 |
| `server/src/peer.rs` | `Mutex<Option<MvccStateMachine>>` 内同步 apply；Range 加载内存快照 | 去掉直接写入口，改为异步 Raft proposal/read barrier |
| `server/src/mvcc/state_machine.rs:26-116` | `AppliedState={state,revision}`；revision 初值 0；实际 Put/Delete 才推进 | 保留业务规则；Raft 控制日志也必须推进 last-applied |
| `server/src/mvcc/backend/prefix.rs` | PrefixBackend 是当前生产默认；资源前缀下存 DualTree | 延用，不借接入 Raft 重新做后端选型 |
| `server/src/mvcc/backend.rs:43-153` | DualTree 包含 KeyIndex 与 revision-value tree | 磁盘快照必须恢复两者一致性 |
| `server/src/mvcc/key_index.rs` | generation 记录 create/version/历次 revision；删除关闭 generation | 不能只保存最新存活 key |
| `server/src/command/kv.rs` | 单 key、等值 Compare、单成功操作、失败无操作或读当前值 | 一条 Normal 日志携带完整 TxnCommand，不拆 compare 与写 |
| `server/src/service/kv.rs` | Txn/Range 已实现；header 的 cluster/member/term 为 0 | 换成真实身份和 term，revision 仍来自 outcome |
| `server/tests/server.rs` | 已有真实 TCP gRPC 测试和未实现 RPC 断言 | 迁移到临时数据目录、真实 Raft；保留旧业务契约 |

EtcdBackend、TripleMapBackend 是现有候选及泛型测试对象，不存在生产运行时 selector。本轮不删除它们，也不声称选型已经结束。

### 2.3 必须保留的业务不变量

- Service 只依赖 Router 和 command，不触达 MVCC 或 RocksDB。
- Compare 与其成功/失败分支在同一串行 apply 点执行；失败回读不是另一个 Range。
- 实际单 key 变更推进一次 revision；compare 失败和删除不存在 key 不推进。
- Txn 响应和嵌套响应使用该次 apply 的同一 revision；Range 数据和 header revision 来自同一已发布视图。
- 历史读取、删除后不可见、删除前可见、重建 key 的新 generation、limit/count/keys_only 保持现有语义。
- 当前不接受非零 lease，也不支持 serializable 读取或任意跨资源 Range；不能因为接入 Raft 而放宽校验。
- 初始 MVCC revision 暂仍为 0。这是已有行为，不在本轮暗中改成 etcd 空库的其他约定；完整兼容性评估不能因此被省略。

## 3. 版本与上游契约：设计的事实依据

### 3.1 依赖选择

- `openraft = { version = "=0.9.25", features = ["storage-v2"] }`。必须使用 `=`，不能把用户指定版本变成允许升级的 caret 约束。
- rust-rocksdb 对应 crate 名是 `rocksdb`；建议固定 `=0.24.0`，对应 `librocksdb-sys 0.17.3+10.4.2` / native RocksDB 10.4.2，MSRV 为 Rust 1.85。[S17] 这是降低构建基线的保守提案，不宣称它是最新版本，也不是已经通过项目构建的结论。
- 不开启 OpenRaft `singlethreaded`、`loosen-follower-log-revert` 或 `generic-snapshot-data`。保持默认 LeaderId 表达，持久化完整 term 与 node-id，不把 LogId 简化成 index。
- 不依赖 Rust 结构体布局或默认 serde 表示作为磁盘协议。使用显式、有版本的内部 protobuf DTO，复用现有 prost 工具链；因此本方案不需要为了落盘强制开启 OpenRaft `serde`。
- Tokio 需补齐文件及 I/O 能力（`fs`、`io-util`，超时路径按需启用 `time`）。依赖和 lockfile 在实现阶段一次性更新，本轮没有改动。

建议 RocksDB 使用 `default-features = false, features = ["bindgen-runtime"]`，先不启用压缩、jemalloc、io-uring 或 LTO；DB 压缩选项也明确设为 None，避免选择未编译的算法。需要可用 C++ 编译器、Clang/LLVM/libclang；实际 toolchain、native 编译和链接必须在实现阶段验证。固定 CF 启动后不动态增删，因此不为未来用途开启 `multi-threaded-cf`。快照摘要另需 SHA-256 实现依赖，其版本由实现阶段依赖审查锁定。

### 3.2 不能照抄其他版本的 API

已读取 v0.9.25 tag 源码，而不只看 docs.rs 摘要：[S1][S2][S3][S4]。

| 接口 | v0.9.25 的真实要求 | 本设计选择 |
|---|---|---|
| `RaftLogStorage` | vote 和 log 的所有写 I/O 必须保序；日志不能有洞 | 每组一条有界串行 I/O 通道，vote/log/committed/truncate/purge 共用 |
| `save_vote` | 返回前持久化 | WAL 开启、sync write，完成后返回 |
| `append(entries, LogFlushed)` | 返回时 reader 可读；callback 时已落盘；callback 可早于返回 | 本轮等同步磁盘写完成，再成功 callback，再返回；不引入内存 overlay |
| `save_committed` | trait 有默认空实现，但内存状态机恢复推荐持久化 | 必须实现并同步持久化 |
| `apply` | 每条输入一个结果；每条保存 last-applied；Membership 保存配置 | Blank、Membership、失败 Txn 都计入 applied index |
| `install_snapshot` | 返回前替换状态、保存输入快照，并使其成为 current snapshot | 文件持久化 + 指针切换 + 原子发布；不得只换内存 |
| `get_log_state` | 只看日志存储；无剩余日志时 last-log 等于 last-purged | 不读取 MVCC applied index 来伪造日志尾 |
| `ensure_linearizable` | 领导权确认并等待应用到 read-log-id | 必须在加载业务读视图之前完成 |

**版本陷阱**：docs.rs 为展示 API 启用了 `generic-snapshot-data` 等 feature，因此页面会把 `full_snapshot` 展示成必需实现项。实际不启用该 feature 时，网络 adapter 必须实现 `append_entries`、`vote`、`install_snapshot`，`full_snapshot` 有默认分块实现。[S5] 不得把 docs.rs 的 feature 展示集合当成 Cargo 默认集合。

**恢复关键事实**：v0.9.25 `raft_core.rs` 的 `Command::Commit` 先 `await save_committed(Some(upto))`，再向状态机派发 apply；`StorageHelper::get_initial_state` 从 state machine 的 last-applied 重放到持久 committed。[S3][S4] 这使 §7 的内存状态机持久性证明成立。

运行配置从该版本 `Config::default()` 派生并调用 `validate()`，保持 tick、election、heartbeat 开启。自动快照与日志保留使用 OpenRaft 自身策略，不另写定时器直接删日志；验收中通过配置较小阈值或真实 `trigger().snapshot()` 驱动。配置项必须说明单位和边界，数值调优留待测量，不用“单节点”为由把选举/快照逻辑关闭。[S19]

## 4. 范围和完成条件

### 本轮必须完整覆盖

- 唯一 group 的持久身份、明确 bootstrap、选举为 leader、真实 singleton quorum。
- 全部 LogStorage/LogReader 方法，包括冲突截断、前缀清理、边界和损坏错误。
- 全部 StateMachine/SnapshotBuilder 方法，包括构建、接收、安装、重新打开和恢复。
- 现有 Txn/Range 全链路，写后可读、读屏障、历史读取和真实 response header。
- 强杀重启后的已确认写入不丢、revision 不回退、未提交后缀不擅自应用。
- 快照后清理日志，再只依靠快照与后缀恢复。
- 关闭期间停止 admission、处理在途请求、关闭 Raft 及 I/O worker。
- 同一 DB 中两个存储 group 的隔离验证；这不等于开启两个业务 group。

### 本轮不做

- 多节点部署、peer RPC listener、远端复制、成员增删运维接口、leader transfer、TLS。
- Region 分裂/合并/迁移、调度器、system group、跨 group 事务及全局 revision 协议。
- Watch、Lease TTL、Compact 语义、Maintenance RPC 扩展、完整 Kubernetes conformance。
- 基于测量之外的吞吐承诺、异步 group commit 优化、RocksDB MVCC 后端替换。

“单节点完整 Raft”不可能验证远端网络分区或真正多数派故障恢复。网络 adapter 必须诚实拒绝所有远端调用，而不是返回成功的假复制结果；快照安装等接口通过存储级测试完整验证。

## 5. 组件职责与接口

```text
客户端 gRPC
  → Service：输入校验、结果转换
  → Router：唯一业务 group 的投递
  → Peer：admission、截止时间、proposal、read barrier、生命周期
      ├─ OpenRaft：选举、日志序、提交、apply 调度、snapshot/purge 调度
      │   ├─ RecoverableLogStore(group_id)：快照持久屏障 + RocksLogStore
      │   └─ GroupStateMachine：唯一 MVCC writer、统一 AppliedView
      └─ GroupReader：只读已发布 AppliedView

Server：打开共享 DB、恢复 group、创建/关闭 Peer、管理 tonic
SnapshotStore(group_id)：持久文件、current 指针、发布锁、句柄生命周期
```

### 5.1 类型边界

建议 Raft 类型配置：

- `D = ReplicatedCommand`，当前唯一业务变体是 `Txn(TxnCommand)`。
- `R = ApplyReply`，区分 `Txn(Result<TxnOutcome, ApplyError>)` 与 `Control`。
- `NodeId = NodeId(u64)`：稳定、非零的物理节点身份；满足 OpenRaft 要求的 trait。
- `Node = NodeDescriptor { raft_endpoint: Option<String> }`：当前为 `None`，表示未配置远端 Raft 通信，不把客户端 2379 端口假称为 peer endpoint。
- `Entry = openraft::Entry<TypeConfig>`，保留 Normal/Blank/Membership 全部变体。
- `SnapshotData = SnapshotFile`：持有本地路径和 `tokio::fs::File`，实现所需 AsyncRead/AsyncWrite/AsyncSeek/Unpin；不把整份快照塞进 `Cursor<Vec<u8>>`。
- `AsyncRuntime = TokioRuntime`，沿用默认 oneshot responder，不自建 proposal-id → waiter 表。

`ApplyError` 表达确定性的业务拒绝；`StorageError` 表达磁盘损坏、I/O 失败或不能继续保证一致性的错误。不能把正常 compare 失败上抛成 Raft Fatal。

### 5.2 Peer 的契约变化

- `txn(command)` 变成 async：获取 admission permit → `raft.client_write` → 读取对应 apply reply → 返回 outcome 和响应上下文。
- `range(command)` 变成 async：获取 permit → `ensure_linearizable` → 加载一次 GroupReader → 检查 future revision → 执行读。
- Router 只改为 async 转发；Service 继续不依赖 OpenRaft 类型。
- `begin_shutdown` 同步禁止新请求；异步 shutdown 完成 drain 和资源关闭。
- 控制日志结果不会出现在客户端 Txn 响应里；若收到不匹配 reply，属于内部协议错误，不能返回空成功。

### 5.3 原子发布：只保留一个权威读根

新的发布对象为：

```text
AppliedView {
    mvcc_root,                 // 不可变 State 快照
    revision: i64,
    last_applied: Option<LogId>,
    membership: StoredMembership,
}
```

迁移现有 MvccStateMachine 的发布职责到 GroupStateMachine：MVCC 保留确定性事务执行与不可变根捕获；GroupStateMachine 持有唯一 `ArcSwap<AppliedView>`。不能保留“MVCC ArcSwap + Raft 原子 applied-index”两个可被生产读者独立读取的事实源。

每条 entry 先完成语义计算，再一次发布完整新视图，再完成对应 apply 结果。即使 revision 没变，Blank、Membership、compare-failed 和空删除也要推进 last-applied 并发布，防止读屏障永久等待。

快照 builder 在同一次 load 中捕获全部字段；imbl 根的 clone 允许后续 apply 与序列化并行。旧读者可以持有旧根，不会看到新 revision 配旧数据。移除 Peer 直接持有 MVCC 的 Mutex 及直接 apply 路径，迁移其所有测试，不保留双写模式。

具体切分：`MvccStateMachine` 成为不持有 ArcSwap/MvccReader 的确定性执行器；`GroupStateMachine` 固定使用当前生产 `PrefixBackend`，不是为三个候选后端引入新的泛型 Raft 框架。全历史 cursor/restore 首先提供给 PrefixBackend；Etcd/TripleMap 保留现有纯 MVCC 泛型测试，不宣称具备磁盘 snapshot 支持。旧 MvccReader 的生产调用全部迁到 GroupReader，MVCC 快照单测改为显式捕获不可变根，发布/读屏障测试迁到 group 层。

## 6. 持久元数据：满足未来 multi-raft，但不伪造当前能力

### 6.1 身份与权威归属

| 概念 | 含义与生命周期 | 权威位置 |
|---|---|---|
| ClusterId | 一个逻辑 KubeMeta/etcd keyspace 的稳定身份 | node identity、快照 header；bootstrap 明确指定 |
| NodeId | 一个物理成员，重启不变；同一节点可承载多个 group | node identity；每个 group 的 membership 引用 |
| GroupId | 一个 Raft 日志序列及其状态机的身份，永不复用 | 本地 group catalog；未来复制调度元数据另行定义 |
| `(GroupId, NodeId)` | 本地 Peer/replica 身份 | 组合身份，不再分配多余 PeerId |
| LogId | OpenRaft leader-id 与 index，只有 group 内有意义 | log entry、vote、committed、snapshot metadata |
| MVCC revision | 业务变更顺序，不是 Raft index 或 term | AppliedView、持久快照；通过日志重放恢复 |
| revision domain | 哪个逻辑 keyspace 共享 revision 语义 | group descriptor 与快照 header |

本轮 `GroupId=1`、完整 keyspace、`revision_domain=ClusterId`、`revision_mode=LocalApplyV1` 是实际部署配置，不是虚构路由。NodeId 和 ClusterId 由首次显式 bootstrap 输入，重启必须与磁盘一致。禁止使用 `Config.cluster_name` 作为持久集群身份；它只是配置/诊断标签。

本地 catalog 只说明“本机应打开哪些 group”。它不是全局 membership 的第二个权威。实际 voters/learners 以日志及 `StoredMembership` 恢复结果为准；不能用启动参数覆盖已有 membership。

启动在目录独占锁下读取完整 catalog，校验 LocalApplyV1 的业务 descriptor 恰好只有 group=1，且 scope=WholeKeyspace、domain=ClusterId；不满足则在创建任何 Raft 实例前拒绝。bootstrap 的 identity 与唯一业务 descriptor 同 batch 写入，本轮没有动态创建业务 group 的入口。两个 group 的存储隔离测试只构造内部存储实例，不给第二个 group 注册 Router/Service；还必须单独验证“第二业务 descriptor 启动被拒绝”。

### 6.2 磁盘布局

```text
data_dir/
  raft-db/                           # 一个 RocksDB 实例
    default CF                       # 保留，不承载业务数据
    meta CF                          # node/group/snapshot 元数据
    raft_log CF                      # group 前缀日志
  snapshots/
    <group_id>/
      <local_sequence>.snap          # 不可变完整快照
      receiving-<sequence>.tmp
      building-<sequence>.tmp
```

选择“共享 DB + 固定 CF + group key 前缀”，而不是每 group 一个 DB 或 CF：减少未来大量 group 带来的 memtable、后台线程、文件和 CF 管理开销。代价是共享 WAL、write stall、磁盘容量和故障域；**逻辑隔离不是 I/O 故障隔离**。以后可把 group 分配到多个 DB shard，但 GroupId 和协议含义不变。

所有数值 key 使用固定宽度大端编码；value 使用显式版本协议。建议 key 空间如下，字母为固定单字节 tag：

| CF / key | value |
|---|---|
| `meta / N` | NodeIdentity：format_version、cluster_id、node_id |
| `meta / G || be64(group)` | GroupDescriptor：版本、scope、revision_domain、revision_mode、bootstrap_phase、初始单成员计划 |
| `meta / V || be64(group)` | 完整 Vote：term、node_id、committed 布尔值 |
| `meta / C || be64(group)` | 持久 committed LogId，可缺省表示 None |
| `meta / P || be64(group)` | last_purged LogId，可缺省表示 None |
| `meta / S || be64(group)` | 当前快照 manifest：文件 basename、长度、摘要、SnapshotMeta、业务格式版本 |
| `meta / Q || be64(group)` | 下一个本地快照序号，用同步写分配，允许跳号 |
| `raft_log / L || be64(group) || be64(index)` | 版本 envelope + 完整 entry（LogId、payload） |

不单独存一份“实时 durable last-applied/revision”，因为本方案 apply 只修改内存；独立持久化这个数字却没有同一版本状态，会在重启时跳过必要重放。持久 applied/revision 只存在完整快照里。

也不增加 last-log 缓存字段作为第二份持久事实。通过 group 范围内最后一条日志和 last-purged 得到它。读这两个来源时使用同一 RocksDB read snapshot，避免与 purge 交错形成撕裂视图。

### 6.3 磁盘格式演进

- envelope 明确 magic、format_version、payload kind、payload length 和完整性校验；protobuf 只负责字段编码，不替代完整性验证。
- LogId 持久字段是 term、leader-node-id、index；Vote 另存 committed 位。使用默认 OpenRaft LeaderId 时不能遗漏 node-id。
- 部署 NodeId 非零，但 codec 必须接受 OpenRaft 初始化使用的零值 LogId/默认 Vote 哨兵；“没有日志”用 `Option::None` 表示，不能与有效的 index=0 混淆。[S18]
- Membership 编码必须保留完整 voter-config 列表（包括 joint 配置）和 node map，不只保存“当前一个 voter”。
- 未知版本、未知必需 payload、长度溢出、key 中 index 与 entry.index 不一致都 fail-closed，不能按默认值读成空库。
- 磁盘边界解码重新校验领域约束；不是复制 Service 的业务算法。未知命令不得跳过并继续推进 applied。
- 内部 protobuf schema 独立于 etcd RPC schema；不修改上游生成文件、不把 wire TxnRequest 原样作为长期磁盘契约。
- 未来启用新命令版本前必须定义读写兼容窗口与迁移；本轮不宣称具备滚动升级协议，也不提供降级后强开数据库的参数。

### 6.4 版本 1 编码契约提案

以下 field number 是本设计建议固定的磁盘协议，不是现有代码。整数使用 protobuf 的 `uint64/int64`，不把 revision 编成无符号数；出现一次的字段不得重复。message 的“必需”由 decoder 校验，而不是依靠 proto3 默认值悄悄补齐。

| DTO | 字段编号与含义 |
|---|---|
| LogId | `1:uint64 term; 2:uint64 leader_node_id; 3:uint64 index` |
| Vote | `1:uint64 term; 2:uint64 node_id; 3:bool committed` |
| NodeDescriptor | `1:optional string raft_endpoint`；None 为本轮本地成员，Some 空串非法 |
| VoterSet | `1:repeated uint64 voters`，升序且不重复 |
| MemberNode | `1:uint64 node_id; 2:NodeDescriptor node` |
| Membership | `1:repeated VoterSet configs; 2:repeated MemberNode nodes`；保留 joint 配置列表语义，nodes 按 ID 升序；learner 为 nodes 中不属于任一 voters 的成员 |
| StoredMembership | `1:optional LogId log_id; 2:Membership membership`；允许尚未初始化的空 membership |
| Txn | `1:bytes key; oneof compare {2:int64 mod_revision,3:int64 version}; oneof success {4:Put put,5:Empty delete}; 6:enum failure` |
| Put | `1:bytes value; 2:int64 lease_id`，本轮 lease_id 必须为 0 |
| Txn.failure | `0=INVALID,1=NOTHING,2=READ_CURRENT`，禁止未知值 |
| Entry | `1:LogId log_id; oneof payload {2:Empty blank,3:Txn txn,4:Membership membership}`，oneof 必须存在 |
| NodeIdentity | `1:uint32 format_version; 2:uint64 cluster_id; 3:uint64 node_id` |
| GroupDescriptor | `1:uint32 format_version; 2:uint64 group_id; 3:enum scope; 4:uint64 revision_domain; 5:enum revision_mode; 6:enum bootstrap_phase; 7:Membership bootstrap_members` |
| SnapshotMeta | `1:optional LogId last_log_id; 2:StoredMembership membership; 3:string snapshot_id` |
| SnapshotHeader | `1:uint32 format_version; 2:uint64 cluster_id; 3:uint64 group_id; 4:enum scope; 5:uint64 revision_domain; 6:enum revision_mode; 7:SnapshotMeta meta; 8:int64 revision` |
| HistoryRecord | `1:bytes key; oneof content {2:bytes value,3:Empty tombstone}; 4:int64 create_revision; 5:int64 mod_revision; 6:int64 version` |
| SnapshotManifest | `1:uint32 format_version; 2:string local_basename; 3:uint64 file_length; 4:bytes sha256; 5:SnapshotHeader header` |

枚举 0 均为 INVALID；本轮 scope=1 表示 WholeKeyspace，revision_mode=1 表示 LocalApplyV1，bootstrap_phase=1/2 分别表示 Bootstrapping/Active。未来新含义用新编号，已废弃编号保留，不复用。`Q` 序号采用独立 8 字节大端无符号数，分配 checked_add，耗尽时拒绝创建，不复用旧路径。

磁盘 value envelope：`magic="KMR1"(4B) || format_version:u16be || kind:u16be || payload_length:u64be || protobuf_payload || sha256(32B)`。摘要覆盖之前全部字节。kind 1–7 分别为 NodeIdentity、GroupDescriptor、Vote、LogId、Entry、SnapshotManifest、SnapshotSequence；C/P 同用 LogId 类型，语义由 key tag 确定，Q 的 payload 是上述固定 8 字节。解码还校验 key/value 的 group 或 index 身份；不能把一种 DTO 解码为另一种后接受默认字段。

快照流：`"KMS1" || version:u16be || flags:u16be(必须0) || header_length:u64be || SnapshotHeader || records || trailer`。每条 record 是 `length:u32be(非0) || HistoryRecord`；长度 0 结束 records。trailer 是 `record_count:u64be || file_length:u64be || sha256(32B)`，file_length 包含摘要自身，摘要覆盖文件除最后 32 字节之外的全部内容，manifest.sha256 等于该摘要。先校验长度上限再分配内存；拒绝尾随字节、截断和溢出。

编码使用固定字段顺序、最短 varint，省略默认非 optional 标量；oneof 的 presence 必须保留，尤其是空 bytes value 与 tombstone。集合按上述顺序编码，不用无序 HashMap 决定字节。版本 1 的持久 decoder 通过受限解析及规范重编码校验，拒绝未知字段、重复字段、多个 oneof 变体和非规范值；这是一种明确的版本门禁，不宣称透明读写未来格式。SnapshotMeta 两份表示和 header 内容必须一致，不能仅比较 snapshot-id。

实现验收增加 codec golden vectors（初始化 index=0、Vote、joint membership、空 value、墓碑、历史重建）和 malformed 输入测试。本文没有生成或声称已有 golden bytes；格式提案批准后才能锁定这些兼容证据。

## 7. 日志存储与持久性证明

### 7.1 同步策略

本轮选择保守基线：**所有 Raft 元数据和日志变更均使用启用 WAL 的同步 WriteBatch**，`WriteOptions::set_sync(true)`，不 `disable_wal(true)`。[S8][S9]

保持 `manual_wal_flush=false`、`ignore_missing_column_families=false`；读取不得忽略 range deletions。固定 CF 缺失必须报错，不能出现“一个 batch 的部分 CF 写被忽略，其余成功”的表面成功。RocksDB 全局 sequence number 跨 group/CF 共享，不能当作任何 group 的 Raft index。

为每组安排一条有界 I/O 工作队列；blocking worker 调用 RocksDB，异步 trait 方法等待结果。vote、append、committed、truncate、purge 及该组 manifest 更新不能通过各自的 `spawn_blocking` 乱序执行。可在同一工作项内写一个 batch；不同 group 不要求全局序列化。

第一版 append 等磁盘同步完成才返回并非最低延迟实现，但符合 v0.9.25 的正确性条件：返回时可读，callback 时已持久。它避免“提前返回却需要 overlay 供 reader 读取”的额外数据结构。等待异步完成不等于阻塞 Tokio executor。

`LogFlushed::log_io_completed` 在成功或 I/O 失败时恰好完成一次。[S6] 接受进队列后，工作项持有 callback 和数据；调用方 future 取消不能取消一半写入或丢 callback。工作队列/线程失败必须传播为存储失败，不能无声丢弃。

### 7.2 各方法的精确规则

| 方法 | 写入/读取规则 |
|---|---|
| append | 将完整连续 entry 批次写入 group 前缀；批次内检查 index 连续、key/value 对应。与前后日志不产生洞；Raft 决定冲突，存储不得自行跳过或重编号 |
| save_vote | 完整 Vote 同步保存；Vote 的 leader committed 标志不是日志 committed 水位 |
| save_committed | 同步保存完整 LogId；正常推进不可回退；日志已可持久恢复或快照覆盖后才可推进 |
| truncate(log_id) | 删除 index `>= log_id.index` 的后缀，包含起点；不修改 last-purged，不伪造 committed 回退 |
| purge(log_id) | 同一 WriteBatch 内删除 `<= index` 前缀并更新 last-purged；不得先删后写标记 |
| get_log_state | 同一读视图取 last-purged 和 group 内末 entry；无 entry 则 last-log=last-purged |
| try_get_log_entries | 忠实处理 RangeBounds 的 Included/Excluded/Unbounded；按 index 排序返回范围内实际存在的条目；边缘缺项是 trait 允许的，不等于内部日志洞合法 |
| limited_get_log_entries | 限制条数与字节，但不能把调用方所需的非空有效区间静默返回为空；损坏/缺失按协议错误返回 |

RocksDB `delete_range_cf` 是 `[from,to)`：[S10]。

- purge 的上界是下一个 index；`u64::MAX` 时使用 group-prefix successor，不能 `index+1` 溢出。
- truncate 的上界是当前 group-prefix successor，不能使用全 CF 末尾。
- 前缀 successor 采用字节序算法，不能假设 GroupId 也能直接 `+1`。
- iterator 配置上下界后仍检查前缀和 entry；迭代错误不能被当作自然结束。查询 last entry 要确认反向 seek 没落到前一个 group。
- 读方法在 blocking 工作项内完成 RocksDB snapshot/iterator 的创建、使用与释放，不把借用 DB 的迭代器跨 await 传出。空删除范围直接无操作；构造 WriteBatch 的 delete-range 前保证 `from < to`，不能依赖返回 `()` 的绑定替应用校验。
- 日志正常连续性的范围是 `(last_purged,last_log]`。删除清空后允许只剩 last-purged，不能把状态重置成 pristine。

OpenRaft 决定目标 purge 水位，但 **v0.9.25 的完整快照安装路径不能被假定为“安装持久完成后才调用 purge”**：`FollowingHandler::install_full_snapshot` 派发状态机安装后即可排入 PurgeLog；`Command::condition()` 对 PurgeLog 返回 None，core 只把安装命令发送给 worker，并不在派发处等待完成。[S20] 如果直接执行删除，安装还没持久化就可能丢失旧恢复链。

因此生产构造器只交给 Raft 一个 `RecoverableLogStore`，内部包装真正实现磁盘操作的 `RocksLogStore`：

- production `purge(target)` 先等待共享 `SnapshotDurabilityGate`，直到已持久 manifest 的快照覆盖 target，或安装/存储明确失败；**等待发生在 blocking 写队列和发布锁之外**。
- SnapshotStore 在文件及 manifest 都 sync 成功后推进 gate 并唤醒等待者；发布失败、worker 退出或节点关闭也必须唤醒为错误。先订阅再检查条件，避免丢通知；配置存储操作截止时间，不能永久悬挂。
- gate 的 durable 水位在同一组内只前进；manifest 不能被旧 builder 覆盖。满足条件后才将“删除前缀 + 更新 P”批次放入同组 FIFO。不能只检查一个 volatile `install_started` 标志，也不能把等待项先塞进 FIFO，阻塞安装所需的 manifest 写入。
- `Raft::new` 的恢复前就从已验证 current snapshot 初始化 gate，因此 Helper 的恢复 purge 也有同一保护。
- 裸 RocksLogStore 只负责 trait 的原子删除与日志边界，不读取 MVCC。官方 Suite 对它验证裸存储契约；生产 wrapper 另外验证安装/崩溃安全，不提供运行时关闭 gate 的配置。

这不是自建 Raft 清理调度器：wrapper 不发起 purge、不提高目标，只在执行 OpenRaft 请求时保证旧恢复链不会早于新恢复链消失。

### 7.3 为什么内存状态机仍能返回持久成功

记：`L` 为已持久日志尾，`C` 为已持久 committed，`A` 为内存 applied，`S` 为已持久且被 manifest 引用的 snapshot，`P` 为 last-purged。

正常运行稳定点满足：

```text
P ≤ S ≤ A ≤ C ≤ L
```

这些比较只在同一 group 的有效日志历史内成立；完整 LogId 的身份检查不能只靠 index 取代。快照安装/启动修复期间存在中间态，见 §10，不能把稳定点公式机械套到所有磁盘时刻。

写入成功链：

```text
entry WAL sync
  → OpenRaft 确认 singleton quorum
  → committed WAL sync
  → 确定性 apply 并发布 AppliedView
  → apply 返回
  → client_write 返回
  → gRPC 成功响应
```

崩溃后先恢复 S，再重放 `(S,C]`。P 不超过 S，因此所需后缀仍在。已成功请求的状态不是依赖“恰好及时做了快照”，而是依赖 durable log + durable C。

同样，Range 只看已应用的视图；该视图的日志和 C 已持久化，因此不会读到尚不能恢复的数据。[S7] 客户端超时则结果不确定，见 §11。

### 7.4 WAL、快照和 compaction 不是同一件事

- RocksDB WAL 保存对 DB 的变更，是 Raft log 的持久化载体，不是另一个共识日志。
- `flush_wal(true)` 是 WAL 同步工具，不等同于 memtable flush。[S9]
- RocksDB compaction 是 LSM 空间整理；delete-range 写成功不保证磁盘空间立即下降。
- Raft snapshot/purge 截断共识恢复历史，不等于 etcd MVCC Compact。
- 本轮没有 MVCC Compact，因此所有业务历史都应进入快照；日志能缩短，业务历史内存和快照大小仍可能持续增长。

## 8. 状态机的确定性与完整 apply

### 8.1 entry 处理表

| Entry | MVCC 行为 | Raft 元数据 | reply |
|---|---|---|---|
| Blank | 不修改 revision/data | last-applied 前进 | Control |
| Membership | 不修改 revision/data | 更新 StoredMembership 和 last-applied | Control |
| Normal Txn：compare 失败 | 返回失败分支的当前结果 | last-applied 前进 | Txn outcome，revision 不变 |
| Normal Txn：空删除 | 不写墓碑、不推进 revision | last-applied 前进 | 成功空删除 outcome |
| Normal Txn：真实变更 | 单 key 原子变更，revision+1 | last-applied 前进 | 对应 Txn outcome |
| Normal Txn：确定性容量溢出 | 不修改 MVCC，返回领域拒绝 | last-applied 前进 | ApplyError |
| 未知格式、无法解码、状态损坏 | 不继续 apply | group Fatal，不发布混合状态 | StorageError |

`apply` 必须按输入顺序返回等长结果，不能只给 Normal entry 填 reply。批量 apply 是多个有序独立事务，不意味着整个批次共用一个 revision 或整批回滚。若第 k 条出现致命错误，前面已发布的前缀仍是合法状态；停止服务，重启从快照重放，不能继续返回后续成功。

### 8.2 revision 与溢出

revision 不来自 proposal 阶段，也不来自 Raft index。状态机在 apply 时先判断 compare 与实际是否变更，再使用 `checked_add` 分配。

现有 `current.revision + 1` 及 KeyIndex/version 的无检查加法不能成为持久协议：debug/release 行为不同会破坏确定性。需要在任何 mutation 之前检查 revision 和 key version 容量。溢出时返回确定性的 `RevisionExhausted/VersionExhausted`，按本设计映射 ResourceExhausted；不 wrap、不 panic、不回退到 0。空删除及 compare 失败在最大 revision 仍应正常返回。

这些错误码属于本轮明确新增的边界提案，并非声称已经与 etcd 的极限耗尽路径逐字一致。

### 8.3 重放不等于客户端去重

启动时从快照的 applied 后一条重放，每条只应用一次；不能调用 `client_write` 重新提交恢复日志，也不能在恢复时重新分配 Raft index。

恢复直接执行已记录的 TxnCommand。相同初始状态、同一 entry 序列产生相同 compare 结果、MVCC revision、value/version 和 membership。apply 内禁止 wall clock、随机数、网络请求、另一个 group 的当前值或外部回调影响结果。

## 9. 快照：完整内容与原子发布

### 9.1 快照内容

Raft snapshot 和现有 `MvccSnapshot` 必须在名字和接口上区分：后者是读视图，前者是可恢复的持久协议。

快照流包含：

1. magic、快照协议版本、cluster_id、group_id、scope、revision_domain/mode。
2. 完整 `SnapshotMeta`：last-log-id、StoredMembership、snapshot-id。
3. 与该 last-log-id 同次捕获的 MVCC revision。
4. **全部历史 KeyValue，包括 `value=None` 墓碑**：完整原始 key、value presence、value bytes、create_revision、mod_revision、version；空 value 与墓碑必须可区分。
5. 行数、总长度和覆盖全部内容的 SHA-256 摘要；摘要是损坏检测，不是身份认证。

不包含 vote、current leader、其他 group、节点本地路径、进程 clock、请求 waiter 或新节点应继承的 source NodeId。Membership 自带的成员 ID 当然需要保留。恢复目标 NodeId 来自目标自己的 NodeIdentity。

### 9.2 历史编码与恢复算法

本轮没有 MVCC 物理裁剪，因此完整历史记录足以重建 generation，不必同时把 KeyIndex 私有结构也当成第二份磁盘权威：

- 新增 backend 内部的全历史迭代接口，不通过 Range 导出。当前生产 PrefixBackend 对各资源 revision tree 做有序归并，以全局 `mod_revision` 递增流输出，内存只保留游标/归并堆，不收集全历史 Vec。
- 每条真实业务变更对应一个全局唯一 revision；快照中重复 revision、乱序、缺少对应 generation 前驱等都拒绝。
- 从空状态按记录原始 mod_revision 恢复 Put/Delete，**不执行业务 compare、不调用自动分配 revision 的 apply_txn**；恢复接口校验前驱并重建 KeyIndex 与 value tree。
- 重建的 create_revision/version 必须与记录完全一致；删除必须有存活前驱；重建之后开新 generation。
- 还原后验证最高业务 revision 与 header、可见索引和 value tree 一致。当前 WholeKeyspace + LocalApplyV1 + 未压缩模式的真实变更 revision 必须恰好覆盖 `1..=revision`，不允许中间缺项；无业务记录时 revision=0，即使已有 Membership/Blank 的 last-applied 也合法。未来分组/裁剪格式不得误用这个连续性规则。
- 保留原始 key 字节，不通过字符串格式化或修复尾斜杠来“标准化”数据。已有 literal-key/range 边界问题不在本轮悄悄改语义。

此编码刻意不绑定 imbl 的 serde/内存结构。未来若引入 MVCC Compact，历史可能不再完整，必须升级快照协议，显式携带 base/generation/compact frontier；不能沿用“完整历史可重建”的证明。

### 9.3 build_snapshot 协议

1. 捕获一个不可变 AppliedView，同时捕获该组快照发布 generation。
2. 通过组内 I/O 通道同步分配新的本地 sequence。snapshot-id 组合 cluster/group/构建节点/sequence，防止重启和不同源节点碰撞；本地文件名使用本地分配的 basename，不直接使用对端 snapshot-id。
3. 在该 group 目录写临时文件；流式序列化捕获的根。并发 apply 不被完整序列化过程阻塞。
4. 完成摘要与边界验证；同步文件数据和元数据；同文件系统 rename 为不可变 `.snap`；同步父目录。若目录本次新建，也要同步其祖先目录项，确保整个文件路径先于 manifest 持久可达。[S11]
5. 获取该组快照发布锁；检查捕获点没有被更新快照/安装淘汰。把 manifest 用 WAL sync 写入 `meta/S/group`。
6. 从已发布文件打开位于 offset 0 的独立读句柄，返回 Snapshot。**只有此后** OpenRaft 才可依据返回的 metadata 推进 purge。
7. 删除不再引用的旧文件并同步目录。POSIX 已打开句柄在 unlink 后仍可读；不能通过文件名重开已淘汰文件。

若旧 builder 晚于新安装完成，不得覆盖 manifest。它可丢弃自身候选并返回已发布的更新快照；generation 检查和打开 current 句柄需受同一发布锁保护，不能先检查后竞争重开旧路径。

### 9.4 接收与安装

`begin_receiving_snapshot` 创建独占临时文件，返回可读写 seek 的 SnapshotFile；分块 offset、重复块/传输状态由 OpenRaft 的接收逻辑负责。本地 wrapper 控制文件生命周期，不凭对端字符串选择文件路径。

`install_snapshot(meta,file)`：

1. 在发布前校验大小、checksum、完整 header 与传入 meta 完全一致；校验 cluster/group/scope/revision-mode，拒绝跨组或跨集群安装。
2. 在旁路临时 MVCC 对象完整解码与重建，不逐条覆盖正在服务的根。输入损坏不得改变当前状态。
3. 与 apply 保持单 writer 顺序；与 builder 共用发布锁/generation fencing。OpenRaft 决定快照是否可安装，存储不自行接受回退请求来“修复”状态。
4. 同步新文件、rename、同步目录；同步提交新 manifest。
5. 一次性替换 writer 状态和 Published AppliedView；更新当前快照身份；清理旧快照，返回成功。

安装新 manifest 后、发布内存前崩溃：重启以新 manifest 恢复。发布内存后、Raft core 尚未清理旧日志时崩溃：恢复时以快照 last-applied 为下界，不能应用快照之前的旧日志。

`get_current_snapshot` 只认 manifest，不扫描目录挑“序号最大”的文件。manifest 引用的文件缺失或损坏是致命恢复错误，不回退到旧快照，也不当作无快照。

RocksDB checkpoint 是整个共享 DB 的物理视图，不是单 group 的 MVCC snapshot；不能拿它直接实现本协议。[S12]

## 10. 启动、崩溃恢复与关闭

### 10.1 Bootstrap 必须可识别、可恢复

建议 CLI 增加：`--data-dir`（必需）、`--bootstrap`、`--cluster-id`、`--node-id`。后两个首次 bootstrap 必需且非零；正常重启从磁盘读取，若显式给值必须匹配。

- 空目录 + 未指定 bootstrap：拒绝启动，不自动创建新集群。
- 显式 bootstrap：先在同一同步 WriteBatch 写 NodeIdentity 与 group=1 的 `Bootstrapping` descriptor/初始单成员计划；再调用 `Raft::new`。
- 仅在 OpenRaft `is_initialized()==false` 且持久 bootstrap 计划匹配时调用 `initialize({self})`。Raft 的 membership 日志和投票状态是判断权威。[S2]
- 一旦单成员配置建立并通过首个线性读屏障，将 descriptor 持久标记 Active，才开放业务请求。
- bootstrap 中途崩溃：继续同一计划；已有 Raft 状态就恢复，不再 initialize。Active descriptor 却缺失其应有的 Raft 状态视为损坏，不能重新建库。
- 已有目录上的 `--bootstrap` 不能成为重建/覆盖开关；同一已完成计划可识别为重启，但任何身份或 membership 冲突都拒绝。
- 不能仅凭 `is_initialized()==true` 就认为可服务：必须能从日志/快照恢复与 bootstrap 计划匹配的 membership。存在非默认 Vote 却完全没有 membership 证据时 fail-closed。空 membership 的 pristine 节点不会因默认 tick 自行选举，core 有 is_voter 门禁，因此不需要为 bootstrap 关闭正常 tick。[S3][S18]

这一小型 bootstrap 状态记录用于区分“初始化中断”和“持久数据丢失”，不是另一个成员管理协议。

### 10.2 恢复顺序

1. 获取数据目录独占权并打开 RocksDB；校验 identity、format、固定 CF 和 group catalog。禁止以 ignore-corruption 模式启动。
2. 对 group 打开 current manifest；若有快照，完整验证和重建 MVCC，恢复 last-applied/membership/revision。未引用临时文件只可作为垃圾，不可当事实源。
3. 读取 P、C、日志尾及需要重放的区间，检查连续性、group identity 和 LogId 对应。无快照而 P 非空是错误；不能从空状态假装重建已经被删除的数据。
4. 以已恢复状态机和日志存储调用 `Raft::new`，由 v0.9.25 `StorageHelper` 重放 `(snapshot.last_applied,C]`。应用层不提前手动重放同一后缀，以免双 apply。[S4]
5. 快照安装可能使持久 C 小于 snapshot.last-applied，甚至旧 last-log 小于 snapshot.last-applied；这是有完整持久快照证明的合法中间态。Helper 会提升内部 committed，并在需要时 purge 清理旧日志。补齐持久 C 时必须通过同组串行通道读取当前值并仅向前推进，不能在 `Raft::new` 启动 core 后用捕获的旧 C 覆盖新提交。不能机械要求安装中间态也满足稳定点的 `A≤C≤L`。
6. C 之后的日志保留为未确认后缀，不直接应用；未来是否提交由 Raft 决定。单节点新任期可能提交原来未响应的后缀，这是合法的不确定结果，不是恢复“多写”。
7. 等待真实 singleton leader，并执行 `ensure_linearizable`，确保当前任期读屏障及应用追赶完成，再开放服务。

启动恢复期间即便 TCP 已 bind，也不得接收可成功返回的业务读写。`Server::bind` 的成功语义应扩展为资源和初始恢复完成；`serve` 期间的 admission 仍负责状态变化。健康检查不能仅根据端口已监听判定 ready。

### 10.3 崩溃矩阵

| 崩溃点 | 重启应观察到的状态 | 禁止行为 |
|---|---|---|
| identity batch 前 | 空库，仅显式 bootstrap 可继续 | 隐式生成另一个身份 |
| identity 已写，initialize 未完成 | Bootstrapping 计划可继续 | 丢弃计划重配成员 |
| append sync 前 | 条目可能无；没有成功确认 | callback 成功 |
| append sync 后，C 未同步 | 保留后缀但不当成已提交状态 | 直接 apply 到 last-log |
| C 同步后，apply 前 | 重放并应用到 C | 回退到快照即开放读 |
| apply 后，响应前 | 状态可恢复，客户端结果不确定 | 保证“超时即未执行” |
| 已响应，尚未快照 | 快照 + 日志重放恢复成功结果 | 仅恢复快照就 ready |
| 新快照文件同步前 | 旧 manifest 仍权威 | 按文件名选新文件 |
| 文件 rename 后，manifest 前 | 新文件是 orphan，旧恢复链完整 | 提前 purge 到新快照 |
| manifest 同步后，purge 前 | 新快照 + 冗余旧日志 | 再 apply 快照前缀 |
| purge batch 中 | P 与删除范围原子地同进或同退 | 出现“日志删了，P 没变” |
| install manifest 后，内存替换前 | 以新快照恢复 | 用旧 C 否定新快照 |
| manifest 文件损坏 | 启动失败，保留现场 | 自动回退、清空或 repair |

上述是理论状态分析，不是已执行的 fault-injection 结果。

### 10.4 Shutdown 与取消

顺序：停止 admission → 停止 tonic 接收新调用 → 等待内部 completion tasks 完成或达到明确关闭截止时间 → `Raft::shutdown().await` → join 剩余 completion tasks → drain/join 存储及快照任务 → 关闭 DB。drain 统计内部工作，不以“RPC future 已消失”判断完成。

- 截止时间到达不代表已接受写入被撤销；调用方得到失败/断连后结果可能已经生效。
- 超时后不能取消正在运行的同步磁盘写并立即销毁 DB；必须等待 worker 安全退出，或由进程终止走正常崩溃恢复。
- async shutdown 不能只放进 Drop；Drop guard 只负责 fail-closed 地停止 admission，显式生命周期负责 join。
- 最终快照不是成功关闭的前提；现有 WAL+C 已保证恢复。不要每次退出强制全量快照。

## 11. 读写可见性、响应头与错误

### 11.1 线性读

对当前所有已支持 Range（包括历史 revision）：先获取 `ensure_linearizable()`，再加载一次 AppliedView。不能先捕获旧快照再等待 barrier，也不能用 `current_leader()==self` 或一个本地布尔值替代协议。[S2][S7]

view.last-applied 必须不低于 barrier 的 read-log-id；按本设计发布先于 apply 返回，所以正常可直接满足。若出现不满足，按内部一致性问题处理，不能忽略后返回旧数据。

future revision 根据该 view.revision 判断，结果与 header 同源。历史查询的 header 仍是当前视图 revision，不是请求的 at_revision。Range 不为了“完整 Raft”而写一条日志。

### 11.2 ResponseHeader

- cluster_id：持久 ClusterId。
- member_id：实际响应节点 NodeId。
- revision：该 TxnOutcome 或 RangeOutcome 的 revision，不从 metrics 重新取。
- raft_term：Txn 严格取 `ClientWriteResponse.log_id`（即对应 apply entry）的 leader term；Range 取 barrier 完成后加载的同一 AppliedView.last_applied.leader_id.term。这样即使 barrier 后又应用了新任期条目，数据与 term 仍来自同一视图；正常 ready 状态必有初始化/控制日志，不用 0 兜底。

Txn 外层与嵌套响应共用同一响应上下文。Service 只接收领域化 context，不自己读取 Raft metrics；不得响应完成后加载“更新”的 revision 拼接旧结果。etcd proto 对 raft_term 的说明见 [S13]。

内部返回类型明确为 `Served<T> { outcome: T, context: ResponseContext }`；`ResponseContext={cluster_id:u64, member_id:u64, raft_term:u64}`，只在 Peer 构造，Service 原样使用。Range 的 read-log-id 仅用于与 view.last-applied 校验，不放进 etcd header；Txn 不在 reply 返回后重新加载 AppliedView。无需把 OpenRaft 的 LogId 类型泄漏到 command 或 Service。

### 11.3 超时、重试与容量

etcd Txn RPC 没有可供本轮透明使用的持久客户端序号。不能凭请求内容 hash 去重，否则两次合法相同请求会被错误合并；也不能自动重试已进入 Raft 的非确定失败操作。[S7]

- admission 前拒绝：未提交 proposal，可明确重试。
- 进入 Raft 后取消/超时：结果未知，操作可能已提交；Raft 不提供撤回承诺。
- compare 失败是正常 Txn response，不映射成 Aborted。
- 非 leader、shutdown、存储 Fatal 对外返回 Unavailable；存储 Fatal 同时关闭该组 admission 并保留详细内部错误。
- FutureRev 保持 `OutOfRange` 与现有 etcd 消息；未支持 RPC 保持 Unimplemented。
- 超出入口请求大小/并发预算返回 ResourceExhausted，不向 OpenRaft 内部无界 API channel 无限制灌入请求。

每个已接受 proposal 的容量 permit 必须持有到内部完成，即使外部 RPC 已取消，不能取消就立即释放 permit 让未完成 proposal 无界累积。快照构建/接收也要限制同时数量及临时磁盘字节。具体数值是实现配置，不在理论设计中伪造性能结论。

具体机制：Peer 获取 permit 后，在同一个短生命周期临界区完成“再次确认仍 accepting + 将 command/permit 移交受监督 completion task”，移交之前不向 Raft 提交。该任务由 Peer 的任务集合追踪，独占 permit 并完整 await `raft.client_write`，然后向 RPC 的结果通道发送 outcome；外层 RPC 只等待此结果，取消它不会 abort 内部任务。任务到达 apply 成功、冲突拒绝或 Raft 关闭等明确终态才释放 permit。任务数量受相同 permit 上限约束；任务 panic/异常退出触发节点 fail-closed，不能悄悄丢失 drain 计数。这是调用生命周期管理，不是第二个 MVCC writer，也不是自建 proposal-id 映射或 Raft responder。

## 12. multi-raft 后续演进：元数据保证什么、不保证什么

### 12.1 本轮已经做对的边界

- 每份 Vote、C、P、日志、快照指针、快照序号都有 GroupId；两个 group 同 index 不碰撞。
- RaftNetworkFactory 的实例绑定 cluster/group；未来 RPC envelope 必须携带 cluster_id、group_id、source_node_id、target_node_id，在交给 Raft 前验证目标。OpenRaft 本身不会替应用检查跨 group 误投。
- Snapshot 属于 group，不携带可覆盖目标 node identity 的本地身份。
- NodeId 可在多个 group 内表示同一物理成员；不把 Raft node ID 当作 group ID。
- 同组操作保序，组间可以共享 DB 并行；purge/truncate/iterator 必须有 group 边界。
- catalog 是本地副本清单，membership 是共识事实，未来 route epoch 是路由事实，三者不得混为一个可任意改写的结构。

### 12.2 为什么不能直接启动第二个业务 group

本轮 revision 在唯一组 apply 时分配，因此与全 keyspace 顺序一致。若两个组各自 `revision += 1`：

- 两个无关事务可能得到同一 revision；
- 后发生的事务可能得到更小 revision；
- Range 的 future revision/全局 header、后续 Watch progress 和 Compact 将失去全局含义。

所以“所有 key 带 group 前缀”只解决存储隔离，**不解决 etcd 的全局顺序语义**。本轮启动配置必须拒绝把同一 revision domain 配成多个独立业务 writer；不能用 group-id 拼接高位 revision 或直接暴露 Raft index 来掩盖问题。

### 12.3 必须预留的迁移契约

将来真正开放 multi-raft，至少先完成以下设计，而不是只增加一个 `HashMap<GroupId,Peer>`：

1. 复制的路由目录及 route epoch，定义资源/范围归属；旧 epoch 请求必须被 fence。
2. revision 协议及版本切换：全局序列化点或经证明的有序分配与决议协议；分配 revision 不等于提交，更不等于所有组已可读。
3. 每个 group 的 closed/resolved frontier：保证未来不会再出现 `revision ≤ R` 的变更，才能给全局读、Watch progress 和 Compact 使用。
4. 对已分配但失败/未提交的 revision 定义持久终结规则；简单“分配号段”不能证明顺序完成。
5. 迁移时持久化 cutover barrier，继承旧全局 revision 上界；新组不能从 0 开始，也不能仅在客户端层重写 response header。
6. 分裂、合并、迁移的 snapshot scope/epoch、旧 replica tombstone、复制成员变化，与源组一致性点绑定。
7. 跨组 lease、维护操作、事务范围的协调契约；当前单 key Txn 限制不能未经设计扩成分布式事务。

现有 group descriptor/snapshot 的 scope、revision_domain、revision_mode 和格式版本提供识别与拒绝错误组合的能力；具体 allocator/frontier/epoch 数据在真正引入协议时增加，不创建无消费者的零值字段。

因此本轮满足的是“未来不因缺少 group 身份而重写整个存储层”，不是承诺将来无需数据/协议迁移。

## 13. 并发与资源生命周期审查

| 资源/竞争 | 规则 |
|---|---|
| MVCC mutation | 仅 OpenRaft state-machine worker；Peer 不再同时写 |
| Snapshot builder 与 apply | builder 持有不可变统一视图，序列化不长期锁 writer |
| Snapshot builder 与 install | 每组发布锁 + generation；旧 builder 不得覆盖新安装 |
| Log reader 与 purge/truncate | 同一 RocksDB snapshot 内得到一致 key/value；遵守 group bounds |
| 多个 group 的 RocksDB 写 | 各组 FIFO，共享 DB 内部调度；不宣称组间延迟隔离 |
| DB 与文件关闭 | DB Arc 保持至所有 writer/reader/worker 结束；句柄不可提前失效 |
| RPC 取消与 proposal | 取消 waiter 不撤销 entry；内部 permit 跟随实际工作结束 |
| read barrier 与锁 | 等待 barrier 时不持有 MVCC 或存储写锁，避免阻止所等待的 apply |
| 文件删除与读取 | 每次返回独立 offset 0 句柄；unlink 不影响已打开读者，未打开者只查 current manifest |

内存代价必须显式承认：旧读视图与 snapshot builder 会 pin 历史根；安装快照在旁路构建完整新状态，峰值可能接近新旧状态并存，再加 builder pin。没有数据量预算时不能声称恒定内存或可承载一百万节点。安装 admission、并发快照上限和容量错误属于可靠运行必需条件。

## 14. 可诊断性与错误处置

本轮需要回答四个问题：为什么未 ready、写入卡在磁盘还是 apply、恢复到了哪个点、为什么日志没有清理。

- 使用 OpenRaft 自带 metrics watch 观察 role、term、membership、log/applied/snapshot 水位；不轮询客户端 Range 作为健康替代。
- 记录 bootstrap/resume、leader-ready、storage-fatal、snapshot-published/installed、recovery-complete、shutdown 结构化事件。
- 存储错误至少携带 node/group、操作、LogId 或快照身份、数据目录/设备定位信息；不记录完整 key/value、token 或请求体。
- 正常请求只采样；日志记录关联 ID，但该 ID 不是客户端幂等键，也不影响确定性 apply。
- 可统计 admission、磁盘写同步、apply、快照和恢复耗时；全局指标用有界分类，不以 group-id/request-id 生成无限时间序列。按组下钻用日志及内部状态。

不新增一个尚未需要的公网 metrics/admin RPC，也不借此实现 Maintenance Status。磁盘错误直接 fail-closed，不返回默认空值；共享 DB 的不可恢复错误按节点级失败处理。单节点没有健康副本用于自动修复，必须保留损坏现场并由操作者决定恢复来源。

## 15. 拒绝的替代方案与后果

| 方案 | 拒绝原因 | 本方案代价 |
|---|---|---|
| 单节点直接 apply，伪造成功日志 | 没有验证真实 Raft 集成，重启语义错误 | 真实日志与提交同步开销 |
| 仅内存日志/默认空 save_committed | 成功返回后不能按已确认水位恢复 | 持久 C 至少多一道写屏障 |
| 本轮把 MVCC 改成 RocksDB | 改变既有存储架构和读模型，扩大任务 | 内存容量受完整历史限制 |
| 只持久 MVCC 最新值 | 历史 Range、墓碑、generation 失真 | 完整历史快照较大 |
| 持久 last-applied，不持久状态 | 重启跳过必需重放，直接丢数据 | last-applied 只随完整快照持久 |
| 每 group 一个 CF/DB | 大量 group 带来资源成本和管理负担 | 共享 DB 故障/性能耦合 |
| 整个 DB checkpoint 当 group snapshot | 包含其他 group，且没有内存 MVCC 状态 | 需要专用流式快照协议 |
| serde 整棵 imbl / 直接存 Rust enum | 磁盘格式绑定内部实现和依赖升级 | 显式 codec 与恢复校验 |
| append 提前返回 + 后台随意 flush | reader 可见性和写顺序难证明 | 本轮保守等待 sync |
| 启动时无条件 initialize | 覆盖既有身份/成员，可能把损坏变成新集群 | 显式 bootstrap 状态机 |
| 以 log index 作为 revision | Blank、Membership、失败 Txn 都占 index | 保留独立 MVCC revision |
| “先分片，revision 以后修” | 对外协议从第一天不成立 | 当前只开放一个业务 group |

这些是待接受的架构决策，不提前创建“已接受”的 ADR。当前 Stage 仍是 draft；规格批准/实现后再沿现有 ADR 编号记录最终选择和偏离，不能倒填实现事实。

## 16. 后续实现切片与验收计划（不是本轮执行清单）

以下描述供规格批准后拆为正式任务；没有生成或执行 `tasks/plan.md`，也没有宣称命令已通过。

| 顺序 | 可交付切片 | 关键验收 |
|---|---|---|
| 1 | 身份/bootstrap 与持久格式 | 临时目录可创建、重开；错 cluster/node/format 拒绝；bootstrap 中断可继续 |
| 2 | RocksLogStore、LogReader 与生产恢复 guard | 裸存储 v0.9.25 Suite 通过；生产 guard 的 sync/callback/安装竞态及双 group 隔离通过 |
| 3 | 状态机 adapter 与统一读根 | 三种 Entry 完整 apply；结果等长；控制日志/失败 Txn 推进 applied 而不推进 revision |
| 4 | 持久快照与恢复 | 全历史导出/重建；build/install/current 全实现；快照后 purge 并重开成功 |
| 5 | Server/Peer 单节点切换 | 真实 initialize/elect/client_write/linearizable read；旧 direct-apply 路径删除 |
| 6 | 故障与生命周期 | 强杀重启不丢成功写；取消/超时、关闭、损坏、manifest/purge 窗口均有证据 |

依赖是 1→2，状态机与持久格式确定后可开发 3；4 依赖 2/3；5 依赖持久恢复已闭合的 4；6 对完整路径验收。不要在没有可恢复状态机时提前把服务切换为“持久 Raft 已完成”。

### 16.1 必须覆盖的测试矩阵

- OpenRaft `testing::Suite::test_all` 对裸 RocksLogStore 与真实状态机 builder 运行。[S14] 套件会在没有快照时直接测试 purge，甚至 purge 到当前尾部之外，因此不能把它与生产快照覆盖前提混为一谈。RecoverableLogStore 使用独立集成/故障测试验证安全前提；不能为通过 Suite 在生产类型内加测试专用关闭开关。
- log 边界：空范围、首条 index=0、所有日志已 purge、truncate 全后缀、最大 u64 边界、iterator 错误、key/value index 不一致。
- production purge：阻塞 snapshot 的 fsync/manifest，驱动真实 Raft install，确认 P 和日志不提前变化；放行持久化后才清理；安装失败/线程退出及时失败且旧恢复链仍在。等待 gate 时安装的 DB 写必须仍可执行，防止队列死锁。
- callback：磁盘同步成功之前无成功 callback；失败恰好通知一次；外层 future 取消后已接受任务不丢失。
- admission：耗尽 permit 后取消全部外层 RPC，阻塞中的内部 proposal 仍占额度，新请求不能绕过限制；放行 apply 或关闭 Raft 后额度才释放，shutdown 必须等待内部任务而非仅等待客户端连接。
- apply：Blank/Membership、真实变更、compare failure、空删除、业务溢出、批次结果数量与顺序。
- Range 重启回归复用既有 RangeCommand/ValidatedRange：五种支持形态、原始字节与 continuation 边界、跨资源/逆序/非法范围、future revision、count/more/keys_only 均保持；恢复不得另写范围正规化逻辑。
- MVCC：create/update/delete/recreate，历史读取、空 value 与墓碑、原始 key 字节、limit/count/keys_only；重启前后结果一致。
- snapshot：无业务数据但已有 membership、构建时并发 apply、旧 builder 遇新 install、缺文件/坏摘要/截断流、错误 cluster/group、重复 snapshot-id 的本地路径隔离。
- replay：只有日志无快照、快照+后缀、C 已同步但 apply 未执行、C 后未提交后缀、已 install 但 core 清理未完成。
- 隔离：两个存储 group 使用相同 index；对 A 的 vote、purge、truncate、snapshot install 不改变 B；跨组误投被拒。
- gRPC：原有 Txn/Range 契约、header 身份真实、term 非伪造；首次 bootstrap/restart、写后线性读、未实现 RPC 保持原行为。
- 故障模型：SIGKILL 是进程崩溃测试，不证明掉电持久性。验证断电窗口还需可控文件系统/虚拟机或同步 I/O 故障注入，断言持久化顺序而不是仅 sleep 后杀进程。

测试名遵循 `test_<场景>_<行为>`，例如 `test_restart_committed`、`test_snapshot_history`、`test_purge_isolation`；不把源码文本、目录名或内部调用次数当成主要行为断言。

### 16.2 将来可执行的命令

现有项目命令：

```bash
cargo build -p server --bin server
cargo test -p server
cargo test -p server --test server
cargo fmt --all -- --check
cargo clippy -p server --all-targets -- -D warnings
```

设计中的新增 CLI（目前尚不存在，不应现在运行来证明实现）：

```bash
# 首次显式创建
cargo run -p server --bin server -- \
  --listen-address 127.0.0.1:2379 \
  --data-dir /tmp/kubemeta-raft-design-node1 \
  --bootstrap --cluster-id 1001 --node-id 1

# 同一目录恢复，不重新 bootstrap
cargo run -p server --bin server -- \
  --listen-address 127.0.0.1:2379 \
  --data-dir /tmp/kubemeta-raft-design-node1
```

运行验收应使用真实 TCP gRPC 写入、读取、触发内部快照、清理日志、强杀和重启；触发快照可由集成测试持有真实 Raft handle，不为测试额外暴露公网管理接口。

## 17. 推导与反例审查记录

### 第一轮：从目标到最小真实共识闭环

起点是“用 OpenRaft 替换 Peer 的 Mutex”。审查发现这不足以成立：日志持久化、恢复入口、read barrier、控制日志和真实 header 都是可观察契约。由此把闭环扩展到 §4，而不扩展 etcd RPC 功能范围。

### 第二轮：持久化与状态机选择

比较“每次 apply 持久化 MVCC”和“内存 MVCC + 快照 + 重放”。核查 v0.9.25 的 Commit 调用顺序后选择后者。反例是只持久日志却使用默认 read_committed=None：重启只恢复快照，可能暂时回退；因此强制持久 C 且恢复完成前不服务。

### 第三轮：快照和元数据故障窗口

反例包括：用 Range 导出导致墓碑丢失；先删日志后落快照造成恢复缺口；只 rename 不 fsync 目录造成文件名丢失；并发旧 builder 覆盖新安装；用实时 applied 数字跳过不存在的持久状态。分别通过全历史协议、manifest 提交点、目录同步、发布 fencing 和仅随快照持久 applied 解决。

### 第四轮：multi-raft 和兼容性边界

反例是两个 group 各自 revision+1。即使磁盘完全隔离，也不能满足 etcd 全局业务序。决定只实现 group-aware 底座，明确第二个业务 group 的 revision 协议门禁；不把旧范围外的 system Region/Watch 设计重新包装为已接受要求。

### 第五轮：独立反例审查后的修订

独立审阅覆盖恢复并发与接口/multi-raft 两个方向。核实 v0.9.25 安装快照的命令派发不自动为 purge 加持久屏障后，补充 production RecoverableLogStore；同时区分裸存储 Suite 与生产安全前提，避免测试迫使关闭保护。补齐单业务 group 的启动门禁、明确 ResponseContext、固定生产 PrefixBackend 的 snapshot 支持边界、迁移旧发布点的职责，以及版本 1 编码字段/帧格式。另一个“空节点 tick 抢先投票”的候选反例经 core 的 is_voter 门禁核对后排除，没有据此增加禁用选举的绕行逻辑。

以上是源码驱动理论审查，不是已执行的故障注入；验收计划要求实现阶段实际制造这些窗口。

## 18. 待审阅决策、限制与证据强度

### 建议批准的选择

1. 本轮完整接入仅覆盖当前 Txn/Range 业务；Watch/Lease/Compact 另立目标。
2. 内存 MVCC + 持久 C/日志/快照，而非本轮迁移 MVCC 到 RocksDB。
3. 共享 DB、固定 CF、按 group 隔离；目前一个业务 group。
4. 显式 bootstrap 和必需 data-dir；旧进程内易失数据没有可自动迁移的磁盘格式，切换必须从新持久目录开始，不谎称在线无损迁移。
5. 明确内部 protobuf 持久格式、流式文件快照及目录 fsync。
6. OpenRaft 固定 v0.9.25；rust-rocksdb 固定 =0.24.0 作为候选锁定点，原生构建和 feature 组合在实现前验证。

### 不阻塞理论推导，但实现前必须取得的证据

- 目标 Rust/clang/C++ 构建链与 rust-rocksdb native 依赖是否可在项目 CI/部署环境构建；本轮没有运行构建，不能承诺工具链兼容。
- 实际历史规模下的快照大小、恢复时间、内存峰值，以及 sync-write 开销；本轮没有压测，不给虚假 SLO。
- 文件系统与块设备是否兑现 fsync，目录与 DB 是否在预期的本地持久文件系统；不为 NFS、易失盘或错误硬件提供持久性保证。
- 未来多 group 的全局 revision/路由协议选择；这是后续真正开放 multi-raft 的前置设计，不阻塞当前 group-aware 存储实现。

### 本文验证状态

已完成：当前 Stage/前序已接受规格与相关源码核对；OpenRaft **v0.9.25** trait、Commit 顺序、恢复 helper、read barrier、网络 feature 条件核对；RocksDB 同步写及文件 fsync 契约研究；理论故障窗口分析。

未执行：Rust 编译、官方存储套件、真实单节点启动、故障注入、掉电恢复和性能测试。本文中的验收项全部是未来实施要求，不是本轮已通过的结果。

## 19. 官方来源

以下链接用于区分上游事实和 KubeMeta 提案；源码链接固定 tag，不以当前 main 分支代替 v0.9.25。

- **[S1]** OpenRaft v0.9.25 storage-v2 完整契约：<https://raw.githubusercontent.com/databendlabs/openraft/v0.9.25/openraft/src/storage/v2.rs>
- **[S2]** Raft new/initialize/client_write/ensure_linearizable：<https://raw.githubusercontent.com/databendlabs/openraft/v0.9.25/openraft/src/raft/mod.rs>
- **[S3]** Commit 先持久 committed 再调度 apply：<https://raw.githubusercontent.com/databendlabs/openraft/v0.9.25/openraft/src/core/raft_core.rs>
- **[S4]** StorageHelper 恢复与快照安装中间态：<https://raw.githubusercontent.com/databendlabs/openraft/v0.9.25/openraft/src/storage/helper.rs>
- **[S5]** 网络方法的条件编译与默认 full_snapshot：<https://raw.githubusercontent.com/databendlabs/openraft/v0.9.25/openraft/src/network/network.rs>；feature 定义：<https://raw.githubusercontent.com/databendlabs/openraft/v0.9.25/openraft/Cargo.toml>
- **[S6]** LogFlushed callback：<https://raw.githubusercontent.com/databendlabs/openraft/v0.9.25/openraft/src/storage/callback.rs>
- **[S7]** etcd v3.6 一致性、持久性、revision 与超时不确定性：<https://etcd.io/docs/v3.6/learning/api_guarantees/>；OpenRaft 0.9.25 读协议：<https://docs.rs/openraft/0.9.25/openraft/docs/protocol/read/index.html>
- **[S8]** rust-rocksdb 0.24.0 WriteOptions：<https://docs.rs/rocksdb/0.24.0/rocksdb/struct.WriteOptions.html>
- **[S9]** RocksDB WAL 官方说明：<https://github.com/facebook/rocksdb/wiki/Write-Ahead-Log-%28WAL%29>；基础写入/批次说明：<https://github.com/facebook/rocksdb/wiki/Basic-Operations>
- **[S10]** rust-rocksdb 0.24.0 WriteBatch：<https://docs.rs/rocksdb/0.24.0/rocksdb/struct.WriteBatchWithTransaction.html>
- **[S11]** Linux fsync，特别是目录项持久化：<https://man7.org/linux/man-pages/man2/fsync.2.html>
- **[S12]** RocksDB checkpoint 官方说明：<https://github.com/facebook/rocksdb/wiki/Checkpoints>
- **[S13]** etcd v3.6.5 ResponseHeader/Txn/Range proto：<https://raw.githubusercontent.com/etcd-io/etcd/v3.6.5/api/etcdserverpb/rpc.proto>
- **[S14]** OpenRaft v0.9.25 官方存储测试套件：<https://docs.rs/openraft/0.9.25/openraft/testing/struct.Suite.html>
- **[S15]** OpenRaft LogId/SnapshotMeta/LogReader：<https://raw.githubusercontent.com/databendlabs/openraft/v0.9.25/openraft/src/storage/mod.rs>；类型配置及文件快照 trait bounds：<https://raw.githubusercontent.com/databendlabs/openraft/v0.9.25/openraft/src/type_config.rs>
- **[S16]** OpenRaft 日志指针与持久 committed 的设计说明：<https://raw.githubusercontent.com/databendlabs/openraft/v0.9.25/openraft/src/docs/data/log_pointers.md>
- **[S17]** rust-rocksdb v0.24.0 精确 manifest 与 features：<https://raw.githubusercontent.com/rust-rocksdb/rust-rocksdb/v0.24.0/Cargo.toml>；native 绑定版本：<https://raw.githubusercontent.com/rust-rocksdb/rust-rocksdb/v0.24.0/librocksdb-sys/Cargo.toml>；跨 CF 原子性：<https://github.com/facebook/rocksdb/wiki/Column-Families>
- **[S18]** OpenRaft 初始化首条 Membership 使用默认 LogId，随后选举：<https://raw.githubusercontent.com/databendlabs/openraft/v0.9.25/openraft/src/engine/engine_impl.rs>
- **[S19]** OpenRaft v0.9.25 配置及校验：<https://docs.rs/openraft/0.9.25/openraft/struct.Config.html>
- **[S20]** OpenRaft v0.9.25 安装快照的派发顺序：<https://raw.githubusercontent.com/databendlabs/openraft/v0.9.25/openraft/src/engine/handler/following_handler/mod.rs>；PurgeLog 无自动 condition：<https://raw.githubusercontent.com/databendlabs/openraft/v0.9.25/openraft/src/engine/command.rs>；core 的执行方式见 [S3]。

上游 RocksDB 示例有教学简化，不能替代这里的 group 隔离、磁盘格式校验和崩溃协议：<https://raw.githubusercontent.com/databendlabs/openraft/v0.9.25/examples/raft-kv-rocksdb/src/store.rs>。
