# Spec：多节点 Raft 网络、快照与启动成形

**版本**：修订 1
**日期**：2026-10-18
**状态**：AC01～AC20与全部Contract已完成，用户于2026-10-19批准封版，Stage为done。

## 1. 目标、用户与完成定义

在 fresh-start 前提下，让 N 个 Store（默认与验收 3）承载同一个全范围 Region，形成 N voter 的 Raft 组；打通 vote/append_entries/install_snapshot；实现快照构建、持久化、分块传输、安装与日志 purge；多节点进程可启动、选举、读写；非 leader 请求可被类型化拒绝并重新路由。

用户：后续实施 agent、原型部署操作者、Kubernetes 存储适配开发者与 Go 客户端维护者。

完成定义：AC01～AC20 全部有本次真实证据；Rust/Go 构建、测试、格式与静态检查通过；真实 Scheduler + 3 Store 进程可冷启动并完成 Range/CAS；快照追赶与 NotLeader 路由可观察。只有 schema、可编译结构或单节点测试不能算完成。

上游决定为 [ADR-054](../docs/adr/ADR-054-multi-node-raft-network-snapshot.md)。完整执行语义、协议细节与任务拆分见[多节点 Raft 网络与快照设计计划](../../../design/raft-network-snapshot-multinode-plan.md)；本 Spec 负责阶段要求、AC 与交付边界。

## 2. 前提与范围

固定前提：

- fresh-start；Scheduler、各 Store 的数据目录与快照目录为空。
- 动态 cluster/store/region/peer 身份；Scheduler 是拓扑与分配权威。
- 单全范围 Region `[/registry/, /registry0)`，epoch `(1,1)`。
- 不承诺重启恢复、节点重入、旧数据迁移或滚动升级。
- 代码不新增注释；迁移代码原样保留已有注释。

| 纳入 | 排除 |
|---|---|
| N Store / N voter 启动成形 | Scheduler 副本检查与动态 AddLearner/ChangeVoters |
| Scheduler Bootstrap N peer 持久化与发现 | CreateReplica、过期副本自毁、catalog |
| Raft Vote/AppendEntries/InstallSnapshot 传输 | Split、多 Region、跨 Region 路由 |
| 快照构建、文件、传输、安装、purge | Watch、Lease、Compact、快照恢复 |
| leader-only 心跳与 NotLeader 路由 | 自动故障注入、模拟集群、mock 网络 |
| 多进程 devstart 与端到端验收 | TLS/鉴权、跨版本兼容、旧 V1 迁移 |

## 3. 阶段要求与验收编号

| 要求 | 必须满足的行为 | 验收编号 |
|---|---|---|
| R01 拓扑与身份 | bootstrap 等待恰好 N 个 Store，一次分配 1 region + N peer，写 N peer Bootstrap；非 bootstrap 从 GetRegion 找到本地 peer 并构造完整 PeerNode 映射；重复 Bootstrap 可校验采纳 | AC01、AC02 |
| R02 Scheduler V2 | N peer 记录可落盘/恢复；peer_id/store_id 唯一、已注册、有效 ID `< issued_end`（`>=` 拒绝）；旧单 peer 布局明确拒绝；peer 列表按 peer_id 规范化 | AC03、AC18 |
| R03 启动顺序 | bind client+peer 先于 Scheduler；peer listener listen 先于 Raft 实例创建/入站登记；Raft 实例先于 `Peer::start` 入站；Router 在 start 成功后登记；peer server 受监督 | AC04、AC09 |
| R04 成员成形 | bootstrap 单 voter → add_learner → matched → ReplaceAllVoters；join 等待 leader + 最终成员 + applied；有界超时具名失败；N=1 回归 | AC05 |
| R05 Raft 数据面 | `kubemeta.Raft` 三 unary RPC；信封 cluster/region/from/to；PeerNode；错误映射；Fatal/RaftError 编码；PayloadTooLarge 与消息上限 | AC06、AC07、AC08 |
| R06 快照数据 | 逻辑 MVCC 全 revision（含墓碑）记录；opaque view；跨 resource 合并排序；恢复重建索引 | AC10 |
| R07 快照文件与策略 | SnapshotFile 生命周期；临时/正式文件；region 目录；snapshot_id；非空 snap 目录 fail-fast；LogsSinceLast + purge | AC11、AC12 |
| R08 快照安装与传输 | 安装顺序 decode → 重建 → rename+sync → 原子替换/发布；真实 socket 分块传输；purge 后 learner 追赶 | AC13、AC14 |
| R09 心跳与路由 | leader-only 心跳；完整 peers/progress/leader store；watermark=F；变化立即上报；client listener 门禁；NotLeader + Go client 路由修正 | AC15、AC16、AC17 |
| R10 多节点运行与收口 | devstart 1 Scheduler + N Server；真实 Range/CAS；活文档回写；fmt/test/clippy/Go 全绿 | AC19、AC20 |

### AC01：N peer 拓扑形成

- bootstrap 节点等待 `GetAllStores` 恰好 `replicas` 个 Store；缺少或超出具名失败。
- 一次 `AllocId(1 + replicas)` 取得 region_id 与全部 peer_id；按 store_id 升序配对；Bootstrap 请求的 peers 按 peer_id 升序。
- 每个 Store 在任何 Scheduler 副作用前 bind client 与 peer socket；`PutStore` 使用真实通告地址。
- 证据：Scheduler 记录、GetRegion、各 Store 的 StoreMeta 与 Raft 最终成员一致。

### AC02：非 bootstrap 发现与 AlreadyBootstrapped

- 非 bootstrap 节点轮询 `GetRegion` 找到 Bootstrap 记录，按 store_id 找到 peer_id，并用 `GetAllStores` 构造完整 `PeerNode` 映射；找不到自己即失败。
- Bootstrap 返回 `AlreadyBootstrapped` 时，客户端校验既有记录的 store 集合与 range/epoch；匹配则采纳既有映射（不要求 peer_id 等于本次新分配），不匹配则具名失败且不覆盖。
- 证据：正常发现、重试采纳、拓扑不匹配拒绝三类用例。

### AC03：Scheduler Bootstrap V2 持久化与恢复

- N peer 的 Bootstrap 记录可落盘并在 `Metadata::open` 后完整恢复。
- peer_id/store_id 重复、未注册 store、ID 非法、`id >= issued_end`（等值也必须拒绝）、范围/epoch 非固定值在提交前拒绝。
- 旧单 peer 布局不被静默忽略或猜测迁移；冷启动下返回明确不兼容错误。
- 证据：`cargo test -p scheduler` 的 N=1/N=3 往返、恢复、拒绝用例。

### AC04：启动顺序与 listener/registry

- client 与 peer socket 在任何 Scheduler 副作用前 bind；bind/listen 失败具名传播。
- peer listener 先 listen 并启动受监督服务，再创建/登记 Raft 实例；Raft 实例在 `Peer::start` 前进入入站注册表；数据面 Router 在 start 成功后登记。
- peer listener 任务由 Server 监督；异常退出触发节点终止，正常 shutdown 与 client listener 一并收束。
- 证据：启动顺序单测/集成用例与失败路径；未知 region 在 Router 登记前不可数据路由。

### AC05：成员成形与 readiness

- bootstrap 节点用只含自身真实 `PeerNode` 的 `BTreeMap` 调用 `initialize`，不能用 `BTreeSet<NodeId>`（否则以 `PeerNode::default()` 丢失 store_id/url）；单 voter 选出 leader 后，对每个其他目标 peer `add_learner(blocking=false)`；等待全部匹配 matched ≥ leader last_log_index；一次 `ReplaceAllVoters` 提升为 N voter；等待最终成员。
- 最终 membership 必须校验完整 peer_id → `PeerNode` 映射（store_id/url），不能只比较 voter ID 集合。
- join 节点不 `initialize`；等待 leader、最终成员与 applied；期间收到 append 不报错。
- 超时、成员错配、peer 不可达返回具名启动错误；不无限等待。
- N=1 行为与现有单 voter 验收兼容。
- 证据：真实三组 Raft 集成用例、N=1 回归、失败路径、完整节点映射断言。

### AC06：Raft proto、PeerNode 与信封

- 新增 `kubemeta.Raft` 服务与 Vote/AppendEntries/InstallSnapshot 三 unary RPC；信封含 cluster_id/region_id/from_peer_id/to_peer_id。
- `TypeConfig::Node = PeerNode { store_id, peer_url }`；serde 往返；成员/路由/心跳使用同一映射。
- 入站校验 cluster/region/to_peer；错投拒绝；未知 region 返回可重试状态且不自动创建副本。
- 证据：proto 生成、真实 tonic 往返、错投/未知 region 用例。

### AC07：Fatal/RaftError 编码与远端错误

- vote/append 响应编码 `Result<Response, Fatal<u64>>`；服务端 `into_fatal().unwrap()` 收窄；客户端重建 `RaftError::Fatal` 并包 `RemoteError`。
- install_snapshot 直接编码 `Result<InstallSnapshotResponse<u64>, RaftError<u64, InstallSnapshotError>>`。
- 证据：三个 RPC 的真实往返；远端 Fatal 与 snapshot API 错误还原。

### AC08：错误映射、PayloadTooLarge 与限额

- 连接失败/reset/Unavailable → Unreachable；deadline → Timeout；解码/错投 → Network；append 编码超限 → PayloadTooLarge + entries hint。
- 固定数值：gRPC 单条消息上限 16 MiB、`max_payload_entries = 64`、快照 chunk 1 MiB、`install_snapshot_timeout = 30 s`。append 超限检查必须按 bincode payload 加 prost 信封开销的实际发送长度计算，不能只看 entries 数。
- 受信负载前提：用户保证单条日志的完整编码请求（含信封）不超过16MiB；不新增该前提之外的失败/退避分支。可拆分的多条日志仍以实际发送长度检验并通过 PayloadTooLarge 缩小批次。
- 生产入站 `RaftServer` 与出站 client 双侧显式设置 `max_decoding_message_size`/`max_encoding_message_size`；入站限额由 TASK-007 验收，出站由 TASK-006 验收。
- 证据：错误分类单测、超限拆分重发、快照 chunk 传输、生产服务端限额配置检查。

### AC09：入站分发与 peer server 监督

- peer listener 上注册 Raft 服务；按 region_id 从 Raft 实例注册表取 group；envelope 校验；未知 region 返回可重试状态。
- Raft 实例先于 `Peer::start` 入站；数据面 Router 后登记；start 前客户端请求不可路由。
- peer server 异常退出触发节点终止。
- 证据：真实收发、learner 等待期入站、未知 region、shutdown。

### AC10：MVCC 逻辑快照记录与恢复

- `records()` 返回全部 revision 的 KeyValue（含墓碑），按全局 mod_revision 升序；跨 resource 合并排序。
- `restore(records)` 重建 RevisionValueStore 与 KeyIndex；最新读、历史读、count/range、版本/世代与恢复前一致。
- mvcc 根只暴露 opaque `MvccSnapshotView`/`MvccSnapshot`；raft 不接触 `State`/`KeyIndex`。
- 证据：MVCC 快照往返参数化用例、跨 resource 排序用例、模块可见性检查。

### AC11：SnapshotFile 生命周期与目录

- `SnapshotFile { file, path, remove_on_drop }` 实现 AsyncRead/AsyncWrite/AsyncSeek/Unpin；接收临时文件 Drop 删除；current 正式句柄 Drop 不删除。
- 布局 `<snap_dir>/<region_id>/`；snapshot_id 为 `{term}-{last_log_index}-{本地单调 counter}`。
- `SnapshotStore::new`（由 `create_raft` 装配）发现 region snap 目录非空时返回具名 `RaftStartError`；`StateMachine::new` 不承担目录检查、不 panic。
- 证据：临时/正式文件生命周期、非空目录拒绝、snapshot_id 唯一性。

### AC12：快照构建、策略与 purge

- `get_snapshot_builder` 克隆 opaque view/watermark/applied/membership；独立任务编码到临时文件；`sync_all` 后 rename；只有 last_log_id 更新才替换 current。
- `SnapshotMeta.last_log_id/last_membership` 与构建点一致；payload 只含 format/region/watermark/records。
- `SnapshotPolicy::LogsSinceLast` 触发构建；OpenRaft 随后 purge；旧快照清理。
- 证据：构建/current/策略/purge 用例；构建期间 apply 继续的稳定性。

### AC13：快照安装顺序与原子发布

- `install_snapshot`：seek(0) → 解码/校验 → 内存重建 State → rename+sync → 原子替换 MVCC/watermark/applied/membership → 发布完整 AppliedView。
- 失败不得留下部分发布状态；损坏/错 region 拒绝。
- `applied_state` 返回 snapshot meta；后续 append 正常继续。
- 证据：安装成功/失败、发布可见性、后续日志应用用例。

### AC14：快照传输与 learner 追赶

- 真实 localhost socket 下，leader 预写日志、构建快照并 purge，再 add_learner；learner 安装快照后数据/水位一致。
- 分块 offset/done/snapshot_id 不匹配可重试/重置；安装失败不发布部分状态。
- 证据：真实 socket 集成用例；purge 后新 learner 追赶；与仅日志复制的场景区分。

### AC15：leader-only 心跳与 watermark

- 仅当前 leader 发送 RegionHeartbeat；发送前校验 `current_leader == Some(self)`。
- 心跳携带完整 peers、leader peer/store、progress（leader replication 目标，不含自身）与 `AppliedView.watermark()`。
- leader/term 变化立即触发一次；间隔内 1 秒 tick 检查变化。
- 证据：leader/follower 心跳行为、Scheduler 记录、watermark=F、切换首报。

### AC16：client listener 门禁

- leader 等首次 RegionHeartbeat ACK 后 listen；follower 在成员收敛后 listen；leader 在 ACK 前失去 leadership 时按 follower 路径 listen。
- 不得因 follower 不发送心跳而死等。
- 证据：leader/follower/切换三类启动用例。

### AC17：NotLeader 与客户端路由

- 非 leader 的写/读屏障返回 `NotLeader { leader_store_id, leader_peer_id }`；`ForwardToLeader` 分类为 RefreshMetadata + NotApplied。
- Go client 用 leader_store_id 更新 route 并重试；缺失时 invalidate 后重取；不重放未知写。
- 现有 NotAdmitted/OutcomeUnknown/参数校验语义不变。
- 证据：Rust 映射单测、Go 分类/路由用例、真实 follower 拒绝后 leader 成功。

### AC18：Scheduler 心跳校验与 follower 不覆盖

- 心跳 peers 与静态记录一致；progress 属于记录成员；leader store 正确。
- follower 不发送 RegionHeartbeat，不用本地 last_log_index/空 progress 覆盖 Scheduler。
- peers 比较按集合或显式规范化排序；运行期 `decode_bootstrap` 对每个 ID 调用 `require_issued`（有效 ID `< issued_end`），`plan_bootstrap` 消费 proof，恢复路径按 `< issued_end` 校验，二者对称。
- 证据：Scheduler 心跳校验、follower 静默、规范化排序、恢复用例。

### AC19：多节点 devstart 与端到端运行

- devstart 拉起 1 Scheduler + N Server（默认 3），生成独立配置与目录；仅一个 `bootstrap=true`。
- readiness 等待 Scheduler 路由出现 leader，并通过 leader client_url 完成真实 Range/CAS。
- 任一子进程失败则整体失败；退出终止全部子进程并清理自身目录。
- 证据：多进程启动日志、GetRegion、Range/CAS 输出、退出状态。

### AC20：活文档、回归与证据收口

- `invariants.md`、`module-boundaries.md`、`request-flow.md`、`api-subset.md` 反映已实现的多节点/网络/快照/NotLeader 行为；禁止清单与白名单同步。
- `cargo build/fmt/test/clippy`、Go `test`/`-race` 通过；无新增注释。
- 所有 AC、Task AC、Contract Verification 有本次证据；未运行项不计通过。
- 证据：命令输出、链接/索引检查、差异表与学习摘要。

## 4. 当前代码与目标落点

| 文件/结构 | 当前事实 | 目标变化 |
|---|---|---|
| `server/src/raft/net.rs` | 三个 RPC 返回不可达 | tonic 出站实现、PeerNode、错误映射、PayloadTooLarge |
| `server/src/raft/snapshot.rs`、`state_machine.rs` | 快照方法未实现，`SnapshotPolicy::Never` | SnapshotFile、构建/接收/安装/current、策略 |
| `server/src/raft/log_store.rs` | purge 已实现 | 复用；验证快照后 purge 与恢复边界 |
| `server/src/raft.rs` | BasicNode、单 voter、无快照数据 | PeerNode、网络工厂注入、快照数据、配置 |
| `server/src/peer.rs` | `start_single_voter` | bootstrap/join 角色、add_learner/change_membership/readiness、NotLeader |
| `server/src/peer/execution.rs` | ForwardToLeader 归为 Unavailable | 映射 NotLeader；读屏障同样处理 |
| `server/src/bootstrap.rs`、`bootstrap/node.rs`、`bootstrap/region.rs` | 每节点单 peer Bootstrap；单 socket | 双 socket、N peer 发现、peer listener 先启、Raft 注册表 |
| `server/src/node.rs`、`node/global_ctx.rs` | RegionMeta 只有本地 peer | 完整 peers/PeerNode、Raft 实例注册表、心跳快照 |
| `server/src/server.rs`、`scheduler.rs` | 每节点心跳、只上报自己 | leader-only、完整 peers/progress、watermark F、NotLeader 装配 |
| `scheduler/src/meta_store.rs`、`metadata.rs`、`service.rs`、`model.rs` | Bootstrap 单 peer；V1 布局 | N peer V2、issued_end、恢复/拒绝、心跳校验 |
| `protos/kubemeta/raft.proto`（拟新增） | 不存在 | Raft 三 RPC 与信封 |
| `protos/kubemeta/error.proto` | 无 NotLeader | NotLeader 变体 |
| `client/go/internal/compat`、`client/go/client/v3` | 无 NotLeader 路由修正 | 分类与 route 更新 |
| `client/go/cmd/devstart` | 1 Scheduler + 1 Server | N Server 编排与 readiness |

修改应覆盖必要模块根导出、配置装配和测试调用方；越过本 Spec 范围先报告。

## 5. 接口与协议输入

精确 Rust 符号、proto 字段与调用方冻结在[接口输入](./interfaces.md)。实现者不得自行改变共享类型、信封字段、错误分类或成员映射；需要变化时先修订接口输入并重新核验受影响 Contract。

关键外部语义：

- Scheduler Bootstrap 记录 V2 是目标拓扑；运行时成员由 Raft 成形收敛。
- `PeerNode { store_id, peer_url }` 是成员、路由与心跳的共同来源。
- Raft 数据面是内部协议，不承诺跨版本兼容。
- `NotLeader` 是客户端可见错误；其余错误分类保持现有语义。
- 快照 payload 是内部格式，版本化但不承诺跨版本读取。

## 6. 启动与运行顺序

1. 校验配置；bind client 与 peer socket（不 listen）。
2. Scheduler `GetMembers`、`AllocId(store)`、`PutStore`。
3. bootstrap 节点等待 N Store、分配 1+N ID、写 N peer Bootstrap；其他节点轮询 GetRegion/GetAllStores。
4. 打开 DB、构造 NodeStorage。
5. peer listener listen 并启动受监督 Raft 服务。
6. 创建 Raft 实例并登记入站表。
7. `Peer::start`：bootstrap 单 voter → learners → voters；join 等待 leader/最终成员/applied。
8. 数据面 Router 登记；心跳启动；leader 等首 ACK，follower 直接 listen client。
9. 运行期：leader-only 心跳、NotLeader 路由、快照策略/purge、真实读写。

顺序约束：peer listener 晚于 initialize 会使 learner 复制退避、matched 等待有界超时后启动失败；Raft 实例晚于 `Peer::start` 会使 learner 在等待期无法入站。两者都是硬门禁。

## 7. 测试与验证策略

| 分组 | 覆盖 AC | 证据要求 |
|---|---|---|
| Scheduler 拓扑 | AC01～AC03、AC18 | N=1/N=3 往返、恢复、V1 拒绝、issued_end、心跳校验 |
| 启动/成形 | AC04、AC05、AC09 | 双 socket、listener/registry 顺序、三组真实 Raft 成形、N=1 回归 |
| 传输 | AC06～AC08 | 真实 tonic 往返、Fatal 编码、错误映射、PayloadTooLarge、消息上限 |
| 快照数据 | AC10～AC13 | MVCC 往返、文件生命周期、构建/策略/purge、安装原子性 |
| 快照追赶 | AC14 | 真实 socket、leader 预写+purge、learner install_snapshot |
| 心跳/路由 | AC15～AC18 | leader-only、切换首报、client 门禁、NotLeader + Go 路由 |
| 多节点运行 | AC19、AC20 | devstart 3 节点、Range/CAS、命令与文档证据 |

测试边界：确定性单元测试 + 真实 localhost socket 集成 + 真实多进程 devstart；不做故障注入、模拟集群、mock 网络回声、崩溃恢复或旧数据迁移。旧测试失效时更新消费者可见行为断言；纯实现细节/文字绑定测试删除，不重新固定新文字。

命令：

```bash
cargo build --workspace --bins
cargo fmt --all -- --check
cargo test -p scheduler
cargo test -p server
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cd client/go && go test ./... && go test -race ./...
```

最终记录命令、退出状态、日志与各 AC 的真实结果；未运行项不能记为通过。

## 8. 三层权限

**始终做到**：

- 先更新已批准的不变量与依赖白名单，再写依赖这些变化的代码。
- 一次切换全部生产调用方；不保留旧单 voter、无快照、每节点心跳或本地 fallback 分支。
- 保持 fresh-start：不加载旧快照、不恢复旧 Store 数据、不迁移旧 Scheduler V1。
- 将错误、取消、超时和关闭一起纳入生命周期；有界等待、具名错误、可观察收口。
- 集成后运行受影响检查并回填证据。

**先请求裁定或授权**：

- 改变已冻结的外部语义、错误分类、信封字段、成员映射或快照格式。
- 新增依赖、通用框架、范围外功能，或触碰已封版 Stage/无关项目。
- 当前源码不能建立受信前提，继续实现需要另设兼容、恢复或 fault-tolerance 机制。

**永远不在本阶段做**：

- 所有节点同时 initialize；每节点发送 RegionHeartbeat；follower 用本地进度覆盖 Scheduler。
- 用日志复制替代快照追赶；在日志 purge 后仍假设 append 可完成。
- 偏离已选线格式把 vote/append 响应改成其他 envelope；忽略 `PayloadTooLarge`；依赖 tonic 默认 4 MiB。
- 在 `install_snapshot` 中先发布后落盘；Drop 时删除 current 快照；启动加载旧快照。
- 用 mock 网络、故障注入或旧阶段证据替代本次验收。
- 新增代码注释；修改无关模块或生成物。

## 9. 当前状态与交付物

ADR-054、Spec、接口输入与全部Contract已完成审查和实施，R1/R2/R3合并审查通过；用户于2026-10-19批准封版，Stage为done。既有实现验收结果保留，本次不重跑实现验收。
