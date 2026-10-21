# ADR-038：RaftGroup 与 Peer 独立生命周期、节点启动编排

## 状态与依据

现行实现补录，2026-10-21 用户裁定随 Stage 007 封版接受；补录日期：2026-10-04。本文记录已有代码与本轮用户裁定，不是新的实施计划，不冒充实现前已冻结的 ADR。

用户已明确裁定：StateMachine 创建 reader；以 RaftGroup 封装同源 Raft/reader，Peer 持有组句柄；Peer 有独立 start，NodeStorage::create_peer 不得调用 start。节点与网络的现行职责、10 秒组期限和取消边界按本次读取的代码记录，不因补录增加新的行为保证。

本文接续 [ADR-036](ADR-036-error-boundaries-and-invariants.md) 的错误性质和不变量分类；其 Server::bind/BindError 等旧生命周期接口仅是历史基线，当前接口以本文及配套 Spec 为准。按用户要求删除此前新增的 ADR-037、旧生命周期 Spec、对应 Plan/Todo 和 TASK-011—016 文档；删除的是过时治理产物，不撤回代码，不改写 TASK-001—004 的历史终态，也不复用被删除的编号。

## 背景

将 Raft 和 ViewReader 分别交给 Peer 会允许跨组误配。把 start 抽成方法但在 create_peer 内继续调用，并没有分离调用方可控制的创建与启动步骤。节点还需要协调共享资源、每组启动期限和登记；Server 不应同时承担存储装配和网络服务。

当前范围为单节点、单 voter Multiple-Raft 骨架；生产固定 Region 1、范围 `[/registry/, /registry0)`。内部测试可装配多个不重叠 Region。部署方保证数据目录不存在或为空；当前没有快照、MVCC 恢复或多节点通信承诺。

## 决策

### D1：读能力由 StateMachine 创建，RaftGroup 保证配对

- `StateMachine::new() -> Self` 只创建状态机；`reader(&self) -> ViewReader` 创建共享同一 ArcSwap 发布点的读取句柄。
- `create_raft(store_id, region_id, &SharedStorage)` 在 raft 内部构造 LogStore、StateMachine、reader、固定 OpenRaft 配置和 NetworkFactory，然后调用 `Raft::new`。
- 创建结果为 `RaftGroup`，私有字段持有 OpenRaft 与同源 ViewReader；`raft()` / `reader()` 只提供借用。跨模块不能自行把两个组重新配对。
- Peer 只持有 RaftGroup，不另持一份 reader；clone 共享同一底层组，读屏障与视图必须属于同组。
- 固定 `SnapshotPolicy::Never`；快照接口仍未实现，不增加恢复保证。

### D2：创建、启动、登记由调用方分步执行

```rust
let peer = node.create_peer(region_id).await?;
peer.start().await?;
node.add_peer(&peer);
```

- create_peer 只检查 Region 已描述并构造 RaftGroup/Peer，不调用 start、不等待就绪、不登记；未描述 Region 是内部装配不变量破坏，在构造前 fail-fast。
- `Peer::new` 只构造句柄和本组 Semaphore；`Peer::start(&self)` 从共享 GlobalCtx 读取 store_id，调用 `start_single_voter`。
- start 依次 initialize 单 voter、等待本成员成为 Leader、ensure_linearizable；成功后才由调用方登记。
- add_peer 只登记，重复 Region 登记 fail-fast 且不替换旧实例。它没有新增 readiness 状态字段或启动检查；start-before-register 是调用方的编排责任。
- start 不增加重试或幂等包装，重复初始化返回 OpenRaft 原生错误。
- `Raft::new` 已会创建内部任务。这里分离的是业务初始化与就绪，不是保证 create_peer 没有资源获取、日志读取或任务生成。

### D3：bootstrap 管理共享资源与独立 Region task

- bootstrap 一次创建数据/快照目录并打开共享 DB，构造空 NodeStorage；描述先建立，再放入共享后不可变的 GlobalCtx。
- 为每个已描述 Region 提交一个 Tokio task；所有 task 提交后才按完成顺序观察结果，成功须等待全部完成。
- 每组提交前记录 `Instant::now() + 10s`；bootstrap_region 在同一期限内显式执行 create_peer、独立 start、登记，不按步骤重置期限。
- task 进入时、创建与启动成功后、登记后都检查期限；select 同时等待创建/启动和 sleep_until，先观察到的运行失败直接保留来源。
- 首个普通失败/超时后 abort_all 并立即返回，不 drain/join，也不增加后台收尾任务；观察到 task panic 时先请求取消，再恢复 unwind，意外取消 fail-fast。
- 请求取消不等于任务已退出，不承诺 OpenRaft 内部任务关闭、DB 锁释放、持久文件删除或初始化/登记回滚。

### D4：crate 根编排，Server 只处理网络

`start(config)` 建立固定生产描述与 GlobalCtx，先 reserve 预留 socket，再 bootstrap 存储，最后 `Server::new` 组装。reserve 只 bind，不 listen；端口冲突早于节点目录创建。

返回的 Server 尚未监听。`Server::serve` 被执行时才 listen，随后注册现有 KV/Watch/Lease/Maintenance service；只有 listen 成功后才打印监听日志。serve 的退出 future 驱动 gRPC 停服，不新增节点级 shutdown/join 框架。旧 Server::bind/BindError 不保留别名或兼容入口。

### D5：存储与错误边界保留实际语义

- SharedStorage 定义于 raft/log_store.rs，经 raft 根导出；NodeStorage 与各 Region 日志存储复用同一 `Arc<RocksDb>`。RocksDb 只封装引擎、CF 和写策略。
- meta/log CF 名称私有；LogStore 通过 meta_cf()/log_cf() 取得句柄。WriteBatch 统一走 sync=true 的写入口；purge 的删除和 LastPurged 更新保持同一批次，append 回调在同步写成功后报告成功，每次恰好一次。
- create_peer 和独立 Peer::start 均返回 RaftStartError：前者实际传播 Config/new，后者实际传播 initialize/LeaderWait/linearizable。不为两步新增同义错误层。
- BootstrapError 组合 Io、RocksDb、带 region_id/source 的 Region 和无伪造 source 的 RegionTimeout；StartupError 只透明聚合网络 Io 与 Storage。
- ConfigLoadError 当前使用显式 Display 消息并通过 from/source 保存 I/O 或 TOML 原始对象；它不是逐层 transparent 格式化。直接 DB 打开保留原始 RocksDB 来源；OpenRaft storage trait 的诊断转换仍受既有边界限制。
- 内部不变量在发生处 fail-fast；真实运行失败返回；CLI 加载/启动失败打印错误并遍历可得 source 后 exit(1)，serve 失败按现有 anyhow 格式 panic。transparent 委托内部 Display 和 source，不自动打印全部包装层。

## 取舍与后果

返回 `(Raft, ViewReader)` 比组句柄少一个结构，但不能约束调用方配对，故使用 RaftGroup。让 create_peer 返回即就绪的 Peer 会隐藏启动副作用，故将 start 留给调用方。当前不增加 App、组件 Getter 框架、状态机类型转换、重试或完整关闭管理器。

调用方可以保留未启动、未登记的 Peer；生产 bootstrap 仍仅在全部组独立启动并登记成功后向 Server 发布节点。组期限是任务内的本地判定；同步 DB 工作不能因异步计时自动被抢占，不能宣称 10 秒硬实时返回保证。

## 验证与限制

本次只重建文档，不修改代码或新增测试。当前阶段不做注入测试、不做冒烟测试，不在生产逻辑中添加 cfg(test) 测试埋点；常规测试模块允许。

现有行为证据包括创建/启动/登记可见性、独立 start 返回原生重复初始化错误、两组隔离、完整 LogId 屏障和实际 gRPC 启停/读写。本会话前序代码验收已运行 workspace 测试（50 个单元、7 个集成）、fmt 和 clippy；本次不将这些结果写成重新执行。确定性排队/超时/取消交错、DB/Raft I/O 故障、release panic=abort 没有本次运行证据；结构审阅不等于这些场景已由测试证明。

## 源码依据

| 决策 | 当前源码及符号 |
|---|---|
| D1 | server/src/raft.rs：RaftGroup、create_raft；raft/state_machine.rs：new、reader、publish |
| D2 | server/src/node.rs：create_peer、add_peer；peer.rs：new、start；router.rs：register |
| D3 | server/src/node.rs：REGION_START_TIMEOUT、bootstrap、bootstrap_region |
| D4 | server/src/lib.rs：start；server.rs：reserve、new、serve |
| D5 | server/src/config.rs：ConfigLoadError；lib.rs：StartupError；node.rs：BootstrapError；raft.rs：RaftStartError；raft/log_store.rs、raft/rocksdb.rs；bin/server.rs：exit_on_startup_error |

源码读取基线与原始阶段版本在 [Stage 007](../../STAGE.md) 记录；行为和验收映射见 [生命周期 Spec](../../spec/node-storage-lifecycle.md)。
