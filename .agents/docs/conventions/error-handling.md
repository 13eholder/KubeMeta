# 错误处理原则与模式

**范围**：fresh-start 的 N Store、单全范围 Region、N voter Multiple-Raft；覆盖装配、请求、启动/运行失败与存储适配的目标处理模式。
**最后核实**：2026-10-18

## 先按失败性质决定行动

| 失败性质 | 处理模式 | 实例与边界 |
|---|---|---|
| 内部不变量破坏 | 在发现处 fail-fast，不返回普通可恢复 `Result` 并继续服务 | 重复/非法/重叠 Region 描述、重复 Peer 登记、为未描述 Region 创建 Peer；共享 Db 打开后具名 CF handle 缺失；同组线性读屏障成功后完整已发布视图无法达到承诺水位；落盘成功回调先于同步写入或回调重复/遗漏；Scheduler TSO 候选号码超出 `i64` 范围（计算时、持久化/发布/响应之前） |
| 外部请求失败 | 返回可捕获的类型化请求错误，在服务边界编码为 `ResponseHeader.error` 信封（gRPC OK） | 未注册 Region（含 0）→ `RegionNotFound`；路由 Region 与 Peer 不匹配 → `RegionMismatch`；越界 key → `KeyOutOfRegion`；指定 revision 超过本次 peek 的 C → `FutureRevision`——均**不是**不变量 panic |
| 真实运行失败 | 尽快返回实际可达的错误与诊断，不以不变量 panic 代替 | 配置读/解析、目录创建、DB 打开/编解码、Raft 初始化/就绪、网络绑定、TSO 取号或流失败；库函数立即返回，启动入口立即停止启动并报告可得来源链。直接 DB 打开可保留原始错误；经 OpenRaft storage trait 的 DB 故障只保留其 `StorageError`/`AnyError` 诊断快照 |
| 业务正常结果 | 保持业务返回值，不生成系统错误 | Txn compare 失败、删除不存在的 key 是有效业务执行：不创建数据版本，但推进 Region 水位 F 并在响应头返回该 revision；Advance 目标不超过 F 是正常空成功；原生负 revision 空结果保持 |

fail-fast 指不能继续处理被破坏的不变量，不规定进程退出机制。真实启动失败由库层返回并保留可得来源，CLI 报告来源链后退出；不能把库内部真实故障统一改成 panic。Store 空数据目录仍是部署前提，region 非空快照目录则按 SnapshotStore 的显式错误出口拒绝；fresh-start 不增加恢复机制。

## 类型与来源边界

1. **最小类型化包装**：配置读取/解析与启动错误保持独立；唯一 BootstrapError 按真实来源保留 client/peer bind、peer listen、目录、DB、Region/期限、网络与 Scheduler 操作的上下文及来源，拓扑不匹配具名拒绝。网络配置允许动态绑定端口的合法组合；非法 URL/scheme/端口组合具名拒绝。RaftStartError 保留配置、创建、初始化、成员变更、追赶、最终成员等待与快照存储的实际来源；相同来源类型的不同操作使用显式 map_err 与 source，不制造重复 From。transparent 委托内部 Display/source，不额外增加来源节点。
2. 不从错误字符串、布尔标志或错误链 downcast 推导公开类别；不把不同原始错误统一装入 `Box<dyn Error>`/`anyhow::Error`，迫使调用方 downcast 才能常规分类。多个底层类型需要一个返回类型时，使用最小类型化枚举或必要组合层；无新增操作上下文时优先透明包装，不为每个纯转发函数创造同义错误层。`anyhow` 用于最后只需报告、不再按类别决策的出口：`Server::serve` 返回 `anyhow::Result`，是最终报告出口。
3. **第三方来源有边界**：直接 `SharedStorage::open` 的 DB 打开失败保留原始 `kubemeta_rocksdb::Error`；共享机制 crate `kubemeta-rocksdb` 的打开/点查/迭代/同步写失败同样保留该原始错误；`RaftLogStore` 内保留 `LogStoreError` 的 DB/codec 来源，OpenRaft storage trait 出口按规定转换为 `StorageError`。OpenRaft `AnyError` 只保存类型名/文本等诊断快照，不持有可 downcast 的原始 RocksDB 错误对象，DB source 经该出口不可还原；`RaftStartError` 接到这类失败时透明包装 OpenRaft 返回的错误和可得诊断。
4. **启动与运行错误归属**：bootstrap 拥有双 socket 绑定、拓扑发现、目录/共享存储与 Region 装配错误；AlreadyBootstrapped 按既有拓扑匹配结果采纳或拒绝，不能一律 panic。create_raft 传播快照存储/配置/创建失败；Peer::start 传播 bootstrap/join 成形失败，不增加同义错误层；bootstrap_region 将创建/启动失败组合为带 Region 身份的启动错误。本地期限到期不伪造底层 source、不覆盖已观察到的原生失败。peer server 运行期异常退出由 Server 监督并终止节点，不包装成启动失败；正常 shutdown 收束任务。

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
- TSO 数值与持久化：候选号码溢出是计算期不变量破坏，在持久化提交、内存发布和响应之前 fail-fast，调度任务中的 panic 经服务监督传播到进程终止；上界持久化属硬状态同步写，失败与其他硬写一样进入 poison/fatal 收束（失败批次不发布内存状态，RPC/流返回 unavailable），不产生业务信封变体。

## 请求、复制与回调的结果确定性

- 写入按 permit/admission、入队后回执等待、应用结果区分。TSO 取号失败发生在 admission 前：写为 NotAdmitted、读为 ReadUnavailable，可在原 deadline 内废号重取，不回退本地发号/旧视图。ForwardToLeader 在追加前拒绝或冲突截断后均确定未提交，返回类型化 NotLeader，按 RefreshMetadata + NotApplied 更新/失效路由并重试；其他原生确定拒绝为 NotAdmitted。外层 receiver 丢失或 admission 后超时仍为 OutcomeUnknown，禁止把未知写误判为 NotApplied 或盲目重放。permit 转交不能引入提前释放容量的 await。
- 只有确定 `RevisionReject` 才允许同一逻辑请求换号替换提案：首次之外至多 3 次，全部尝试共享原 deadline，取消、过期或次数耗尽后不再发起新提案；均确定未生效时返回 `NotAdmitted`。替换提案维持同一逻辑请求的 permit 生命周期，不因换号二次获取或提前释放。
- 读目标由本次新鲜 peek 的 C 或调用方指定的正 R≤C 确定，R>C 返回 `FutureRevision`。扫描前确认同一完整 `AppliedView` 的水位 F 满足目标，不足时提交真实 Advance（幂等 max，T≤F 为正常空成功）并在其应用后的视图扫描；分页固定原快照目标，不随后续响应头漂移。等待/屏障失败编码为 `ReadUnavailable`，不能无屏障读旧视图；屏障已成功却无法观察到承诺的完整视图才 fail-fast。Advance 回执的完整性以完整 `LogId` 校验，不以水位或单独 index 替代。状态机 apply 返回前发布包含应用进度与水位的完整视图，Blank/Membership/无业务变化也要推进进度。
- `RaftLogStore::append` 成功回调必须发生在约定的同步持久化之后，每次恰好一次；真实写/codec 失败经 `StorageError` 出口传播，不能作为 panic。失败回调与返回值使用同一次 `StorageError` 转换的同一 Logs/Write 分类。
- Raft 数据面连接/reset/Unavailable 为 Unreachable，deadline 为 Timeout，解码/错投为 Network；append 编码超限为 PayloadTooLarge，提供 entries hint 供拆分重发。双侧消息限额与 TTL 保持显式，不以普通不可用掩盖超限。
- vote/append 远端错误只编码实际可能发生的 Fatal，客户端重建 RaftError::Fatal 后按 RemoteError 传播；install_snapshot 保留完整 RaftError/InstallSnapshotError，不把远端 Fatal 当作无错误或普通重试拒绝。
- 快照 decode/校验/存储/安装失败通过 OpenRaft 存储或 RPC 错误出口保留可得诊断，不以 panic 代替真实运行失败；失败后不发布部分状态，不静默成功。文件与发布顺序由系统不变量裁定。

## 验证要求

变更错误处理时须证明：内部冲突 fail-fast、请求错误可捕获、真实启动失败来源保真、写结果未知不被误判、回调时序正确；不以错误措辞或无意义 mock echo 代替行为证据。

**优先级**：[系统不变量与错误边界](../architecture/invariants.md)裁定具体不变量，优先于本文；[OpenRaft 领域事实](../domain/openraft.md)记录特定版本下回执、屏障与存储 trait 的核实结论。上述规则与适用限制均已在正文写出，阅读链接不是前提。
