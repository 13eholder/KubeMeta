# 节点存储、RaftGroup 与 Peer 独立生命周期 Spec

## S1：状态、目标与范围

2026-10-04 现行代码补录，2026-10-21 用户裁定随 Stage 007 封版接受；不作为事先批准或未来实施任务的证明。依据 [ADR-038](../docs/adr/ADR-038-node-storage-and-peer-lifecycle.md) 和用户关于 RaftGroup、独立 Peer::start、create_peer 不隐式启动的裁定。本次不新增代码、Plan、Task 或 Task Contract，不沿用已删除生命周期产物的冻结摘要和旧 AC 编号。

目标：由所属模块构造内部组件，以单个 RaftGroup 保证 Raft/reader 配对，让调用方明确控制 Peer 的创建、启动、登记；节点协调各组启动，网络预留与实际监听分离；不变量和真实失败按性质处理。

范围：单节点、单 voter Multiple-Raft 骨架。生产由 crate 根固定 Region 1、范围 `[/registry/, /registry0)`；测试可先描述多个合法、不重叠 Region。Config 和 StoreMeta 在 GlobalCtx 中唯一共享，描述共享后不可变。数据目录不存在或为空由部署方保证，不新增运行时空目录检查。

不做：多节点 Raft RPC、成员变更、调度、快照/MVCC 恢复、完整关闭/回滚、额外配置、重试或幂等启动、性能优化、注入测试和冒烟测试；不在生产逻辑中增加 cfg(test) 测试埋点或注入钩子。

技术基线：Rust edition 2024；Cargo.lock 锁定 OpenRaft 0.9.25、Tokio 1.53.1、tonic 0.14.6。此次基于项目适配代码记录行为，不从依赖名称推导额外恢复或关闭保证。

## S2：模块与代码位置

| 位置 | 职责 |
|---|---|
| server/src/lib.rs | 固定生产描述、start、StartupError；只通过模块出口编排 |
| server/src/config.rs | 固定路径配置 schema、Config::load、ConfigLoadError |
| server/src/node.rs | StoreMeta/GlobalCtx、共享存储入口、Peer 创建与登记、并发 bootstrap |
| server/src/raft.rs | RaftGroup、内部组件装配、create_raft、start_single_voter、RaftStartError |
| server/src/raft/state_machine.rs | 状态机、reader 创建、apply 批次末完整视图发布 |
| server/src/raft/log_store.rs | SharedStorage、Region key-space、OpenRaft 日志/元数据适配 |
| server/src/raft/rocksdb.rs | RocksDB 引擎、私有 CF 名称、CF 句柄和同步写封装 |
| server/src/peer.rs | 持有 RaftGroup、独立 start、admission 与请求执行 |
| server/src/router.rs | 同 Region 唯一登记、精确路由；不承担启动 |
| server/src/server.rs | reserve、Server::new、serve；不启动存储 |
| server/src/bin/server.rs | 配置加载、库启动调用、退出信号和最后错误报告 |
| server/tests/server.rs | 真实 loopback gRPC 集成测试 |

生产装配：crate 根依赖 config/node/server；node 依赖 config/router/peer/raft/command；peer 依赖 raft/command 和只读 GlobalCtx；raft 内部构造组件并使用 mvcc/command。上层不引用 raft 内部模块，不新增组件拼装框架。

## S3：现行接口

以下是实际源码签名，除 Config/start/Server 及导出错误外均为 crate 内部接口，不扩大公共库 API。

| 接口 | 返回/行为 |
|---|---|
| `SharedStorage::open(&Path)` | `Result<Self, rust_rocksdb::Error>`；一次打开共享 DB |
| `StateMachine::new()` | `Self`；不同时返回 reader |
| `StateMachine::reader(&self)` | `ViewReader`；共享该状态机发布点 |
| `create_raft(store_id: u64, region_id: u64, storage: &SharedStorage)` | 异步 `Result<RaftGroup, RaftStartError>`；内部装配，不 initialize |
| `RaftGroup::raft(&self)` | `&openraft::Raft<TypeConfig>` |
| `RaftGroup::reader(&self)` | `&ViewReader` |
| `start_single_voter(group: &RaftGroup, member: u64)` | 异步 `Result<(), RaftStartError>` |
| `NodeStorage::new(ctx: Arc<GlobalCtx>, storage: SharedStorage)` | 空节点 `Self`，不创建 Peer |
| `NodeStorage::create_peer(&self, region_id: u64)` | 异步 `Result<Peer, RaftStartError>`；只构造，不启动/登记 |
| `Peer::new(region_id: u64, ctx: Arc<GlobalCtx>, raft_group: RaftGroup)` | `Self`；只构造执行句柄和 Semaphore |
| `Peer::start(&self)` | 异步 `Result<(), RaftStartError>`；独立启动并等待就绪 |
| `NodeStorage::add_peer(&self, peer: &Peer)` | `()`；clone 登记，不初始化，不检查 readiness 状态 |
| `bootstrap(ctx: Arc<GlobalCtx>)` | 异步 `Result<Arc<NodeStorage>, BootstrapError>` |
| `reserve(address: SocketAddr)` | `io::Result<(TcpSocket, SocketAddr)>`；只 bind |
| `Server::new(socket: TcpSocket, local_addr: SocketAddr, node: Arc<NodeStorage>)` | `Self`；只组装 |
| `start(config: Config)` | 公共异步 `Result<Server, StartupError>`；返回尚未监听的 Server |
| `Server::local_addr(&self)` | `SocketAddr`；预留的本地地址 |
| `Server::serve<F>(self, shutdown: F)` | 公共异步 `anyhow::Result<()>`，`F: Future<Output = ()> + Send + 'static` |

RaftGroup 的两个字段私有，跨模块不能重新配对；Peer 不另持 ViewReader。读取句柄须在 StateMachine 移交 OpenRaft 之前取得。create_raft 使用 SnapshotPolicy::Never；Raft::new 仍会获取资源、读取初始存储状态并生成内部任务，不是无副作用的纯构造。

## S4：创建、启动、登记

调用方采用以下顺序，保持中文注释和类型化错误传播：

```rust
let peer = node.create_peer(region_id).await?;
peer.start().await?;
node.add_peer(&peer);
```

1. 描述在共享前建立；非法/重复/重叠描述先检查再插入，fail-fast，不改变旧描述。
2. create_peer 在访问 Raft/日志存储之前检查 Region 已描述；违反前提 fail-fast。创建成功只表示持有未执行单 voter 初始化的 Peer。
3. Peer::start 从共享 StoreMeta 读取 store_id，执行 initialize → 等待本成员成为 Leader → ensure_linearizable；不缓存身份副本，不做重试或幂等处理。
4. start 成功后由调用方登记。add_peer 本身不执行 start，也没有新增 readiness 标志或类型状态；启动前不登记是编排责任，不宣称类型系统已禁止未启动登记。
5. Router 对同 Region 重复登记 fail-fast，不覆盖原 Peer；未登记 Region 的请求为可捕获的 Unavailable。

未启动/未登记的 Peer 可以由调用方持有。重建同 Region 句柄与再次初始化是两件事；初始化被拒绝的原生错误由独立 start 返回，不能以创建成功冒充就绪。

## S5：Region 并发、总期限与失败

bootstrap 先创建数据/快照目录、打开一次共享 DB、构造空 NodeStorage。每个已描述 Region 一个 Tokio task；全部提交后再 join_next 观察，只有全部创建、启动和登记成功才返回共享节点。

每组固定 10 秒，deadline 在提交 task 前计算，覆盖排队、创建、独立 start 和登记。不能用请求 command_timeout_ms 替代，也不按步骤重置。

bootstrap_region 的行为：

- 进入时若已过期，返回 RegionTimeout。
- 同一 select 的执行分支依次 create_peer、独立 start，计时分支 sleep_until 同一个 deadline；执行分支优先 poll。
- 已观察到的创建/启动 Err 直接包装 Region，保留原生 source，不由之后的期限检查改成超时。
- 创建/启动返回 Ok 后若过期，登记前返回 RegionTimeout；登记后再次检查，迟到完成也返回 RegionTimeout。
- 登记后判超时不回滚登记。同步 DB 工作不能被异步 timer 强制抢占，不承诺 10 秒硬实时墙钟上界。

协调者观察到首个普通 Err 时 abort_all 并立即返回；观察到 panic 时先 abort_all 再 resume_unwind；意外 cancelled task 请求取消其他 task 后 fail-fast，不新增公开 JoinError 分类。

不等待取消完成、不 drain/join、不增加后台收尾任务；返回不证明剩余 task 退出、内部 Raft task 关闭、DB 锁释放、文件删除或初始化/登记回滚。当前不承诺全节点 shutdown。

## S6：外层启动与网络阶段

```text
Config::load
→ start(config)：固定描述 → Arc<GlobalCtx>
→ server::reserve：bind 预留，不 listen
→ node::bootstrap：共享资源 → 各组 create_peer → 独立 start → add_peer
→ Server::new：返回尚未监听的 Server
→ Server::serve：listen → 四个既有 gRPC service → 等待退出 future
```

端口冲突发生在节点目录准备前。serve future 被执行才 listen；监听日志只在 listen 成功后输出。Server 只持 TcpSocket、local_addr 和已启动节点，不承担目录/DB/Raft 装配。旧 Server::bind/BindError 已移除，不设兼容入口。

配置仅在 CLI 从进程工作目录的 `server/config/config.toml` 加载一次；不新增命令行、环境变量或生产多 Region 配置。额外 CLI 参数按现有代码显式失败。

## S7：共享存储、读写不变量

- SharedStorage 属于 log_store，raft 根只导出节点所需共享句柄；每组日志存储持相同 Arc<RocksDb> 和各自 region_id。
- RocksDb 的 meta/log 名称与通用 CF 查找私有；调用方仅通过 meta_cf()/log_cf() 获取句柄进行点查、迭代和批量写。default/meta/log 保留现行 LZ4 配置。
- 每次批量写统一 sync=true；purge 的日志前缀删除和 LastPurged 更新保持单 WriteBatch 原子提交。append 的成功回调在同步写成功后完成，空批次也完成一次；失败回调与返回值共享一次 StorageError 转换的 Logs/Write 分类。
- StateMachine 在每个 apply 批次末、返回前发布包含 MVCC、完整 LogId 和 membership 的 AppliedView；Blank/Membership/不改变业务 revision 的 Txn 仍发布应用进度。
- Peer 的 Raft 屏障与读取视图来自同一组。屏障失败/超时不读旧视图；成功后以完整 LogId 检查视图覆盖水位，落后 fail-fast。revision 按组独立，不能跨组比较。
- 保持写入 admission 后不可取消完成任务对 permit 的持有，回执未知不改判确定失败；读屏障完成任务真实终结后再归还或转交 permit。构造生命周期改动不扩大请求/协议范围。

## S8：错误接口与来源

| 边界 | 实际错误及处理 |
|---|---|
| Config::load | ConfigLoadError::Io(std::io::Error)、Toml(toml::de::Error)；当前显式 Display 文案，source 保留原对象 |
| reserve | 原始 io::Error |
| create_raft / create_peer | RaftStartError::Config(ConfigError)、New(Fatal<u64>) |
| 独立 Peer::start / start_single_voter | Initialize(RaftError<u64, InitializeError<u64, BasicNode>>)、LeaderWait(WaitError)、Linearizable(RaftError<u64, CheckIsLeaderError<u64, BasicNode>>) |
| bootstrap 目录/DB | BootstrapError::Io、RocksDb；直接 DB 打开保留原始来源 |
| bootstrap 创建/启动某组 | BootstrapError::Region { region_id, source: RaftStartError } |
| 组 deadline | BootstrapError::RegionTimeout { region_id }；本地超时，无伪造 source |
| crate 根 start | StartupError::Io、Storage(BootstrapError)，透明聚合 |
| Server::serve | anyhow::Result；listen/serve 的上下文由网络层提供 |

RaftStartError 的变体按实际 OpenRaft 返回类型透明包装；不按同源 I/O 操作阶段增加公开类别，不为纯传递函数新增错误类型。transparent 委托内部 Display/source，不会自动把所有包装层加入 source 链；非透明包装通过 source 保留原因。经 OpenRaft storage trait 转换的失败只保留可得诊断，不承诺还原原始 RocksDB 对象。

CLI 加载/启动失败打印顶层错误并逐个输出可得 source，exit(1)；serve 失败按现有 anyhow 的 alternate Display panic。普通运行失败不是内部不变量破坏，不能每层 panic；内部冲突不能伪装为可恢复请求错误。既有 PeerError → gRPC Status 映射不变。

## S9：验收与证据边界

| 验收项 | 现有证据/方法 | 不能据此宣称 |
|---|---|---|
| 创建不隐式启动，启动后才能登记并实际读写 | node::tests::test_peer_registration_visibility；显式 start 后真实请求成功 | add_peer 内存在 readiness 检查 |
| 原生初始化拒绝归独立 start | node::tests::test_reinitialized_region_returns_native_start_error | 任意非空目录可恢复 |
| 描述/登记冲突 fail-fast、不破坏旧实例 | test_region_descriptors_invalid、router::tests::test_duplicate_region_preserves_peer | 外部路由 miss 应 panic |
| 两组共享资源但业务视图/revision 独立 | node::tests::test_multiple_regions_isolated | 确定性证明启动 task 的并行交错 |
| 完整 LogId 屏障、状态机发布 | raft::tests::test_read_barrier_rejects_stale_leader_view、state_machine 的 apply 测试 | 已覆盖所有选举/恢复交错 |
| 真实 append 回调、purge 和 Region 隔离 | log_store 的既有真实 DB 测试 | 已注入 DB 写失败或断电故障 |
| start 尚未监听，serve 后 gRPC 工作 | server/tests/server.rs::test_start_before_serve、读写/并发场景 | 节点全部内部任务已关闭 |
| 端口冲突早于目录创建 | server/tests/server.rs::test_bind_conflict | 所有启动 I/O 错误均已运行触发 |
| deadline、失败取消与立即返回 | 对 bootstrap/bootstrap_region 的结构核对 | 存在确定性的时序注入测试或硬实时返回保证 |

仅保留有消费者可观察行为价值的测试；不测试源文字、简单转发、固定错误措辞或 mock echo。当前阶段不安排注入/冒烟测试，不在生产函数中埋 cfg(test) 钩子；正常 cfg(test) 测试模块允许。release panic=abort 未运行验证。

## S10：命令与本次工作边界

在工作区根执行：

```text
cargo build -p server --bin server --locked
cargo test --workspace --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo fmt --all -- --check
cargo run -p server --bin server --locked
```

build/run 是常规构建和启动接口，不是本次文档重建的执行清单。前序同日代码验收已运行 workspace 测试（50 个单元、7 个集成）、clippy 与格式检查；本次仅运行文档链接/索引与源码基线未改变检查，不重复声称执行代码验证。stable rustfmt 会提示未启用 nightly-only 配置。

始终保持错误性质、同组视图、同步落盘回调和共享后不可变描述；改持久布局、配置、依赖、关闭/恢复保证须先裁定并更新有效规范。此次只改文档，不改历史封版 Stage、不新建委派合同、不自动提交或封版。原始错误处理 Spec/ADR/四合同作为 2026-09-23 历史基线保留；生命周期接口冲突以本 Spec 和 ADR-038 的现行补录为准，不把旧 BindError 或元组装配重新带回代码。
