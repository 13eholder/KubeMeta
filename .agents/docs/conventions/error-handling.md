# 错误处理原则与模式

**范围**：当前 KubeMeta 单节点、单 voter Multiple-Raft 骨架；覆盖内部装配、外部请求、启动/运行失败与存储适配。
**最后核实**：2026-10-16

## 先按失败性质决定行动

| 失败性质 | 处理模式 | 实例与边界 |
|---|---|---|
| 内部不变量破坏 | 在发现处 fail-fast，不返回普通可恢复 `Result` 并继续服务 | 重复/非法/重叠 Region 描述、重复 Peer 登记、为未描述 Region 创建 Peer；共享 Db 打开后具名 CF handle 缺失；同组线性读屏障成功后完整已发布应用水位落后；落盘成功回调先于同步写入或回调重复/遗漏 |
| 外部请求失败 | 返回可捕获的类型化请求错误，在服务边界编码为 `ResponseHeader.error` 信封（gRPC OK） | 未注册 Region（含 0）→ `RegionNotFound`；路由 Region 与 Peer 不匹配 → `RegionMismatch`；越界 key → `KeyOutOfRegion`——均**不是**不变量 panic |
| 真实运行失败 | 尽快返回实际可达的错误与诊断，不以不变量 panic 代替 | 配置读/解析、目录创建、DB 打开/编解码、Raft 初始化/就绪、网络绑定；库函数立即返回，启动入口立即停止启动并报告可得来源链。直接 DB 打开可保留原始错误；经 OpenRaft storage trait 的 DB 故障只保留其 `StorageError`/`AnyError` 诊断快照 |
| 业务正常结果 | 保持业务返回值，不生成系统错误 | Txn compare 失败、删除不存在的 key 不推进业务 revision；未来 revision 数值上限不在当前范围 |

fail-fast 指不能继续处理被破坏的不变量，不规定每种构建模式使用哪种进程退出机制。真实启动失败也应快速终止启动：库层返回错误与 CLI 立即退出并不矛盾（当前 CLI 对启动失败逐层输出 source 链后 `exit(1)`）。调用栈可用于辅助定位，但不能代替在第三方接口边界实际可得的 I/O/DB/Raft 诊断；不得把库内部所有真实故障改成 panic。受信部署前提（单 voter、Scheduler 动态装配、启动前空目录）不是运行时已验证的保证，不借错误改造补做空目录校验或恢复机制。

## 类型与来源边界

1. **最小类型化包装**：库导出 `Config::load` 与 crate 根 `start` 返回可分类错误，按实际可达的底层 Rust 类型包装。`ConfigLoadError` 用显式 Display 与 from/source 保存 `std::io::Error` 或 `toml::de::Error`；启动只有一个 `BootstrapError`，变体按实际来源分类：`BindClient`/`PrepareDirectory` 保存 `std::io::Error` 并各带监听地址/目录路径上下文，`RocksDb` 保存 `kubemeta_rocksdb::Error`，`Region`/`RegionTimeout` 携带 region_id，`Network { field, reason }` 覆盖具名网络配置拒绝（peer_url 端口 0、非 http scheme），`Scheduler { operation, source }` 覆盖 Scheduler 控制面失败并保留操作与来源；`RaftStartError` 透明包装 OpenRaft 返回类型。非透明包装的 source 指向所持来源；transparent 委托内部 Display 和 source，不为包装层自动增加 source 节点。若几个操作同样返回 `std::io::Error`，**不因阶段不同而增加公开变体**；仅当调用方确有不同处置动作时另议阶段信息。
2. 不从错误字符串、布尔标志或错误链 downcast 推导公开类别；不把不同原始错误统一装入 `Box<dyn Error>`/`anyhow::Error`，迫使调用方 downcast 才能常规分类。多个底层类型需要一个返回类型时，使用最小类型化枚举或必要组合层；无新增操作上下文时优先透明包装，不为每个纯转发函数创造同义错误层。`anyhow` 用于最后只需报告、不再按类别决策的出口：`Server::serve` 返回 `anyhow::Result`，是最终报告出口。
3. **第三方来源有边界**：直接 `SharedStorage::open` 的 DB 打开失败保留原始 `kubemeta_rocksdb::Error`；共享机制 crate `kubemeta-rocksdb` 的打开/点查/迭代/同步写失败同样保留该原始错误；`RaftLogStore` 内保留 `LogStoreError` 的 DB/codec 来源，OpenRaft storage trait 出口按规定转换为 `StorageError`。OpenRaft `AnyError` 只保存类型名/文本等诊断快照，不持有可 downcast 的原始 RocksDB 错误对象，DB source 经该出口不可还原；`RaftStartError` 接到这类失败时透明包装 OpenRaft 返回的错误和可得诊断。
4. **现行启动错误归属**：`bootstrap` 编排 client socket 绑定（先 bind 不 listen）与存储启动，bind 失败归 `BindClient { address, source }`，目录创建失败归 `PrepareDirectory { path, source }`，DB 打开失败归 `RocksDb`，网络配置拒绝归 `Network`，Scheduler 控制面失败（发现、发号、注册、Bootstrap 请求失败与响应协议错误）归 `Scheduler`；Scheduler 已有 Bootstrap 记录属不变量破坏，按[系统不变量](../architecture/invariants.md)在发现处 panic，不产生错误变体。raft 的 `create_raft` 返回 RaftGroup 或配置校验与 `Raft::new` 的实际来源，`start_single_voter` 返回 initialize、Leader 等待和线性读就绪的实际来源，两者均使用 `RaftStartError`。`NodeStorage::create_peer` 只创建组、构造 Peer，直接传递创建错误，不调用 `Peer::start`；调用方独立调用 `Peer::start`，由其直接传递 `start_single_voter` 的错误，不增加同义错误层。`bootstrap_region` 显式编排创建 → 启动 → 登记，将两步失败统一组合为 `Region { region_id, source }`；`BootstrapError` 是唯一启动错误，由 crate 根 re-export，`start` 不再叠加聚合错误层。`RegionTimeout { region_id }` 仅表示本地单组启动 deadline 到期，不伪造底层 source，也不覆盖已观察到的原生失败。`ConfigLoadError` 保持独立，因为配置读取/解析发生在 bootstrap 之前。公共错误签名需要的来源类型由 crate 根最小导出。

薄包装形态示例；已落地类型以 `server/src/lib.rs` 与 `config.rs` 的实际定义为准：

```rust
#[derive(Debug, thiserror::Error)]
pub enum ConfigLoadError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Toml(#[from] toml::de::Error),
}
```

## Scheduler 启动、服务与 fatal 生命周期

`scheduler` crate 的错误合同（`scheduler/src/error.rs`，与 Server 的 `BootstrapError` 体系相互独立）：

- 启动：配置读取/解析错误属 `ConfigLoadError`（main 在 start 前单独报告）；`StartupError` 覆盖 TcpSocket bind 与目录/DB 打开（含 `Metadata::open` 的损坏拒绝，来源为 `CorruptState` 或 `MetaStoreError`）；bind 失败不产生任何持久副作用。
- 服务：`ServeError{Listen(std::io::Error), Serve(tonic::transport::Error), Fatal(Arc<FatalError>)}`；serve 收束优先级固定 Fatal → Serve → 外部 shutdown 才 Ok；start 不接收 shutdown。
- 硬写失败 poison：MetaStore 同步写返回错误时写入结果未知，当前实例经 `FatalState` 保留首错（并发 poison 不覆盖、迟订阅可见）并停止服务——失败批次不发布内存状态，元数据 RPC/流统一返回 `tonic::Status::unavailable`（传输层语义，不经业务信封）。
- 业务错误仍走 `ResponseHeader.error` 类型化信封（gRPC OK），与 Server 数据面同一裁定；`CorruptState` 仅启动期出现，运行期编码层损坏归 `MetaStoreError`（Decode/TrailingBytes 等变体保留来源）。

## 请求、复制与回调的结果确定性

- 写入按 permit/admission、成功入队后的回执等待、应用结果区分。当前单 voter 普通 Txn 的 OpenRaft 回执内层拒绝发生在追加前，编码为 `NotAdmitted`（确定未生效，可安全重试）；该结论只对当前路径成立，不推广到多节点 `ForwardToLeader` 的所有路径。外层 receiver 丢失或 admission 后超时编码为 `OutcomeUnknown{Timeout|ReplyLost}`（不可区分已提交与否，不能盲目重试）。admission 成功后 permit 与 receiver 的转交不可引入提前释放容量的 await。
- 读屏障失败/超时编码为 `ReadUnavailable`，不能无屏障读旧视图；屏障成功后同组 `AppliedView.last_applied` 必须达到完整 `read_log_id`，不是仅比较 index 或 MVCC revision，不达标 fail-fast。状态机 apply 返回前发布包含应用进度的完整视图，Blank/Membership/无业务变化也要推进进度。
- `RaftLogStore::append` 成功回调必须发生在约定的同步持久化之后，每次恰好一次；真实写/codec 失败经 `StorageError` 出口传播，不能作为 panic。失败回调与返回值使用同一次 `StorageError` 转换的同一 Logs/Write 分类。

## 验证要求

变更错误处理时须证明：内部冲突 fail-fast、请求错误可捕获、真实启动失败来源保真、写结果未知不被误判、回调时序正确；不以错误措辞或无意义 mock echo 代替行为证据。

**优先级**：[系统不变量与错误边界](../architecture/invariants.md)裁定具体不变量，优先于本文；[OpenRaft 领域事实](../domain/openraft.md)记录特定版本下回执、屏障与存储 trait 的核实结论。上述规则与适用限制均已在正文写出，阅读链接不是前提。
