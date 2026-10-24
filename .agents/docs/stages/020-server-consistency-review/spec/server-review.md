# Server 全量审查

**日期**：2026-10-24

本次覆盖 `server/src` 全部生产模块，未评审 `server/tests`，审查时未修改代码。主干分层已经存在，但若干正确性问题会破坏写结果确定性、快照恢复和关闭语义；另有六组设计缺乏单一正本。用户已授权忽略系统不变量提出重构意见，并授权按本报告实施全部修改。

## Must fix

### 1. 写提案的 `ForwardToLeader` 被误报为确定未生效

位置：`server/src/peer/execution.rs:1057-1064`。

- **是什么：** 读写路径共用 `client_write_error`，所有 `ForwardToLeader` 都转成 `NotLeader`。
- **问题：** OpenRaft 0.9.25 在冲突日志截断后也返回该错误；此时不能证明逻辑写未在其他副本提交，客户端却可能按确定失败重放。
- **修复：** 拆分读写错误映射；写回执中的 `ForwardToLeader` 保守归为 `OutcomeUnknown` 并保留 leader hint，读 `Advance` 仍可映射为 `NotLeader`。
- **若跳过：** leader 切换和日志冲突期间可能重复执行 Kubernetes 写事务。

### 2. 过期快照发布会覆盖并删除 current 文件

位置：`server/src/raft/snapshot/store.rs:230-255,284-305`、`server/src/raft/snapshot/file.rs:59-64`。

- **是什么：** `commit` 先 `rename` 到正式路径，再调用 `publish` 判断是否过期；`Obsolete` 时文件仍带 `remove_on_drop=true`。
- **问题：** 重复安装当前 `snapshot_id` 会覆盖正式文件，随后判定过期并删除该路径，而 current 元数据仍指向它。恢复计数器又取现有最大 ID，`fetch_add` 会复用这个 ID，使重启后同应用点重建快照也能触发（`store.rs:49-67,174-180`）。
- **修复：** 用单一 `CurrentSnapshot` 取代实际只保存一项的 `BTreeMap`；将新旧比较、正式文件替换和 current 登记收成一个发布操作，`Obsolete` 不触碰正式路径；恢复计数器设为 `max_id.checked_add(1)`。
- **若跳过：** 内存仍可运行时，磁盘 current 已消失；下次恢复或快照传输失败。

### 3. Raft 在数据任务排空前被关闭

位置：`server/src/node.rs:164-207`、`server/src/peer/execution.rs:418-480`。

- **是什么：** `NodeStorage::stop` 先逐组 `peer.stop()`，最后才 `tasks.wait()`。
- **问题：** 已出队写批次可能处于 `begin_admission` 与 `client_write_ff` 之间；关闭信号后仍能提案，而 Raft core 已开始关闭。OpenRaft 的 `shutdown` 也不负责排空应用任务。
- **修复：** 固定为 `begin_stop → TaskSet 稳定归零 → 各 RaftGroup.shutdown → finish_stop`；`TaskSet::wait` 聚合取消错误时仍须继续排空，不能首错早退。
- **若跳过：** 关闭期间仍产生新提案，回执丢失、任务悬挂和停止结果不确定。

### 4. RocksDB 同步读写直接运行在 Tokio worker 上

位置：`server/src/raft/log_store.rs:114-182,202-224,254-329`。

- **是什么：** 异步 storage trait 内直接执行 `write_sync`、点查和迭代，没有阻塞任务边界。
- **问题：** 日志 fsync、RocksDB 迭代或压缩停顿会卡住当前 runtime worker，同时延迟心跳、TSO、其他 Region 和网络服务。
- **修复：** 将 DB 操作移入受控阻塞执行路径；保持每组写操作顺序，`append` 只在真实同步写成功后完成回调。可以用逐操作 `spawn_blocking().await`，不要用无序并发写任务。
- **若跳过：** 单组慢盘会放大成节点级延迟和心跳故障。

### 5. `region_has_state` 漏掉 vote 和 committed 元数据

位置：`server/src/raft/log_store.rs:97-110`、`server/src/bootstrap/node.rs:27-39`。

- **是什么：** 持久状态探测只检查 `last_purged` 和最后日志。
- **问题：** 崩溃若留下 vote-only 或 committed-only 状态，函数仍返回 `false`，启动计划可能把非空 Raft 实例重新标成 `Initialize`。
- **修复：** 将 vote、committed、last purged、日志统一纳入持久状态判断；启动模式只消费这个完整事实。
- **若跳过：** 特定崩溃窗口后重启失败，或以错误初始化路径处理已有 Raft 状态。

### 6. bincode 的尾随字节处理同时存在 panic、拒绝和静默接受

位置：`server/src/raft/log_store.rs:72-83`、`server/src/raft/wire.rs:30-35`。

- **是什么：** 日志记录用 `assert_eq!` 检查完整消费，网络 wire 解码却丢弃 `consumed`。
- **问题：** 磁盘损坏会把可传播的解码错误变成进程 panic；带有效前缀和垃圾后缀的复制消息却会被接受。
- **修复：** 所有持久化和网络格式统一采用“完整消费”规则；日志增加类型化 `TrailingBytes` 错误，wire 返回 `WireError`，不使用断言处理外部字节。
- **若跳过：** 同类损坏在不同边界产生不同故障语义，排障和恢复行为不可预测。

## Should fix

### 7. Region 心跳没有 Region 级故障隔离

位置：`server/src/scheduler/heartbeat.rs:96-109,139-244`。

- **是什么：** 所有 Region 共用一个 `failures`，并在单个循环中逐个同步等待建流和 ACK。
- **问题：** A 失败、B 成功会清零 A 的连续失败；多个 Region 各失败一次又可能被误判为同一 Region 连续失败。一个慢 Region 还会阻塞其他 Region 心跳。
- **修复：** 每个 Region 使用独立心跳 worker 和失败计数，统一由 Client 监督；至少先改成按 `region_id` 计数并用并发任务集合执行交换。
- **若跳过：** 多 Region 下 readiness 和节点退出由无关 Region 相互干扰。

### 8. 快照构建在状态机线程物化并排序全部历史记录

位置：`server/src/raft/state_machine.rs:205-221`、`server/src/mvcc/backend/prefix.rs:51-58`。

- **是什么：** `get_snapshot_builder` 同步执行 `view().snapshot().records`；Prefix 后端收集完整 `Vec<KeyValue>` 后做全局排序。
- **问题：** 大 MVCC 历史会造成状态机停顿、额外全量内存和排序开销，文件编码虽然已经移到阻塞任务，最重的准备工作却仍在这里。
- **修复：** builder 只捕获便宜的不可变 `MvccView` 和元数据；在阻塞任务中遍历编码，格式改为逐记录流式写入，避免全量 `Vec` 和运行时排序。
- **若跳过：** 快照触发本身会延迟日志应用和读写回执，并形成明显内存峰值。

### 9. `AppliedView` 名义上完整，实际缺少 membership

位置：`server/src/raft/state_machine.rs:23-28,103-110`、`server/src/peer.rs:180-235`。

- **是什么：** 发布视图只有 MVCC、watermark、last applied；心跳从另一次 metrics 快照读取 membership。
- **问题：** 一次心跳可以组合新 membership 与旧 watermark，所谓完整视图并未成为唯一发布点。
- **修复：** 将 `StoredMembership` 纳入 `AppliedView`；心跳的成员和应用信息从同一个视图生成，leader 等运行态才读取 metrics。
- **若跳过：** Scheduler 收到内部不一致的 Region 观察，视图原子性只存在于注释中。

### 10. 业务错误类别依赖调用方附带的路径参数

位置：`server/src/command/error.rs:22-27,70-77`、`server/src/command/codec/kv.rs:202-225`。

- **是什么：** 读写都产生 `ExecutionError::Unavailable`，codec 再凭 `UnavailablePath::{Read,Write}` 决定是 `ReadUnavailable` 还是 `NotAdmitted`。
- **问题：** 错误的事实分类没有在发生点固定；新增调用方或复用路径时容易把同一错误编成另一种客户端语义。
- **修复：** 在发生点直接构造 `ReadUnavailable`、`NotAdmitted` 等领域变体，删除 `UnavailablePath` 和 codec 的二次分类。
- **若跳过：** 错误确定性继续依赖调用约定，而不是类型本身。

### 11. `command` 的领域错误直接持有 protobuf 类型

位置：`server/src/command/control.rs:1-3,55-88`。

- **是什么：** `RemoteRejection` 保存 `native::Error`，并直接匹配 `native::error::Kind`。
- **问题：** 非 codec 的领域模型依赖线格式，和“只有 codec 感知 proto”的边界不一致。
- **修复：** codec 将远端错误转换为中立的 `RemoteErrorKind` 与诊断文本；`RemoteRejection` 只保存这些领域值。
- **若跳过：** 协议变化会穿透 scheduler、bootstrap 和领域错误模型。

### 12. 读写请求生命周期复制实现，队列同步原语却不一致

位置：`server/src/peer/execution.rs:75-135,296-355,744-795`。

- **是什么：** `CallerLifetime` 与 `ReadCallerLifetime` 字段和 Drop 逻辑相同；写队列用 `std::Mutex`，读队列用 `tokio::Mutex`。
- **问题：** 取消语义要在两份代码中同步修改；读队列为了短暂的非 await 临界区引入异步锁，增加一个无意义差异。
- **修复：** 合并为一个 `CallerLifetime`，复用批次取消绑定与裁剪逻辑；两个协调器都使用短临界区同步锁，保留读写各自必要的状态机。
- **若跳过：** 后续取消和关闭修复很容易只覆盖读或写一侧。

### 13. 固定 worker 监督和清理错误聚合重复三套

位置：`server/src/server.rs:580-689`、`server/src/scheduler.rs:241-347`、`server/src/tasks.rs`。

- **是什么：** Server、Scheduler Client 分别实现 JoinSet 监督、panic 保留、清理错误嵌套，动态数据任务又使用自定义 TaskSet。
- **问题：** 关闭顺序和错误聚合规则分散；递归 `Cleanup` 还迫使 `RunError::fmt` 手工遍历部分错误链。
- **修复：** 保留 TaskSet 处理动态数据任务；为固定 worker 提取一个小的“监督首事件、发停止、join 全部、保留首错和清理错误”函数。错误结果使用明确的 primary + cleanup 集合，不再逐层嵌套。
- **若跳过：** 每增加一个长驻组件都要复制关闭代码，并重新验证 panic 与清理路径。

### 14. 生产代码同时携带三种 MVCC 后端和未启用命令模型

位置：`server/src/mvcc/backend.rs:1-38`、`server/src/command.rs:1`、`command/{lease,watch,maintenance}.rs`。

- **是什么：** 生产默认只使用 `PrefixBackend`，`EtcdBackend`、`TripleMapBackend` 通过 `allow(dead_code)` 保留；Watch/Lease/Maintenance 也只有空壳类型。
- **问题：** 泛型 `Backend` 出口、重复 range/put/restore 实现和抑制 lint 扩大了维护面，却没有当前运行能力与之对应。
- **修复：** 当前只保留 Prefix 实现并内联 `Backend` trait；删除未启用命令和全局 dead-code 豁免。性能备选实现退出生产源码，需要比较时再按明确基准恢复。
- **若跳过：** MVCC 修复需要维护多份语义实现，死码还会掩盖真正未使用的出口。

### 15. 配置没有形成“解析后即为合法运行值”的类型边界

位置：`server/src/config.rs:174-243`、`server/src/bootstrap.rs:340-351`。

- **是什么：** 地址先以字符串保存，之后在 Server 和 bootstrap 重复解析；`admission_permits` 允许为零。
- **问题：** 零 permit 会使 `revision_capacity=0`，`mpsc::channel(0)` 直接 panic；心跳间隔经 `as_millis() as u64` 还可能截断为零并形成忙循环。
- **修复：** 在配置边界解析为 `SocketAddrV4`、`NonZeroUsize` 等类型，集中检查非零间隔和容量；删除后续 `expect("validated before bind")`。
- **若跳过：** 外部配置错误绕过 `ConfigLoadError`/`BindError`，在装配深处以 panic 或忙循环出现。

### 16. 文件错误处理与阻塞 I/O 策略不统一

位置：`server/src/bootstrap/identity.rs`、`server/src/bootstrap.rs:102-128`、`server/src/bootstrap/node.rs:23-49`。

- **是什么：** 快照使用 `fs_err`，身份、配置和目录准备却使用 `std::fs` 并手工附加路径；`bootstrap_node` 虽为 async，目录、DB 打开和状态读取均直接同步执行。
- **问题：** 相同文件错误在不同模块有不同包装成本，启动 I/O 也会占用 runtime worker。
- **修复：** 文件操作统一交给 `fs_err`；删除重复路径包装。将身份持久化和节点资源准备放入明确的阻塞执行段，`fs_err` 负责错误上下文，不把它误当作异步运行时方案。
- **若跳过：** 同类故障保留不同错误链，启动慢盘会阻塞其他异步工作。

## Nice to have

### 17. client 端点复用了 Raft 命名的连接实现

位置：`server/src/server.rs:137-192`、`server/src/server/raft.rs:140-321`。

- **是什么：** `ClientServer` 依赖 `PeerIo`、`PeerConnections`、`CloseConnections`，两个 bind 函数也完全相同。
- **问题：** 通用连接生命周期被放在 Raft 服务模块中，模糊了 client/peer 两个独立端点。
- **修复：** 移到中立的 `server/io.rs`，改名 `ConnectionIo/ConnectionSet`，并合并为一个 `bind_socket`。
- **若跳过：** 传输层修改需要进入 Raft 文件，模块职责继续含混。

### 18. 热路径 `split_key` 每次分配一个 `Vec`

位置：`server/src/command/kv.rs:294-307`。

- **是什么：** 为取得最多五个路径 segment，使用 `splitn(...).collect::<Vec<_>>()`。
- **问题：** range 正规化、每次 put 和快照恢复都会进行这次可避免分配。
- **修复：** 用迭代器保存 segment 和偏移，或直接扫描 `/` 位置，返回原字节切片。
- **若跳过：** 高吞吐写入和全量恢复持续产生短生命周期堆分配。

### 19. Scheduler 重试与 TSO 分支存在大段同构代码

位置：`server/src/scheduler.rs:340-501`、`server/src/scheduler/tso.rs:82-153`。

- **是什么：** 六个 unary 方法分别复制 deadline、重试、backoff、decode 循环；Allocate/Peek 仅编码和解码不同。
- **问题：** 修改重试预算或取消规则时需要逐方法同步，代码量掩盖了真正的 RPC 差异。
- **修复：** 提取一个 unary 重试执行器和一个 TSO 请求处理函数，只传入构造请求、调用和解码逻辑，不引入新框架。
- **若跳过：** 控制面行为容易因方法不同而漂移。

## 统一实施顺序

1. 先修结果与持久化正确性：1、2、3、5、6。
2. 再统一执行与发布模型：4、7、8、9。
3. 收敛领域错误、生命周期和模块边界：10、11、12、13、16、17。
4. 最后删除死码和重复实现：14、15、18、19。

核心原则：同步句柄 + 受控阻塞执行；一个 current 快照；一个完整 AppliedView；领域错误在发生点定型；动态任务与固定 worker 各有唯一监督路径。不做兼容包装或并行第二套实现。

## 审查边界

未运行测试或性能基准；以上结论来自生产源码和固定 OpenRaft 0.9.25 行为，MVCC 后端性能取舍仍需实测。
