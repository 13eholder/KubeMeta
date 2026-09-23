# 统一错误处理与不变量 Spec r4（已批准；2026-09-23 四任务实施验收）

## 目标、输入和门禁

依据：[ADR-036 r4](../docs/adr/ADR-036-error-boundaries-and-invariants.md)（已接受）、[系统不变量](../../../architecture/invariants.md)、[OpenRaft 0.9.25 核实结论](../../../domain/openraft.md)、[错误处理约定](../../../conventions/error-handling.md)。本 Spec 已经用户整体接受并于 2026-09-23 由 TASK-001/002/003/004 实施验收，下文为目标行为与验收依据。只覆盖当前单节点单 voter、固定 Region 1、fresh-start，Kubernetes 使用自制 etcd 兼容客户端。

成功条件：装配冲突 fail-fast；只为已描述 Region 创建 Peer，未描述创建调用 fail-fast；请求不匹配与不可用保持可捕获；启动/存储失败可定位真实可得的底层来源或 OpenRaft 诊断快照；`Config::load`、`Server::bind` 的调用方可按实际可达错误类型匹配最小公开分支；库启动失败立即返回，进程入口立即终止启动并展示可得来源链；写/读结果确定性不倒退；代码、测试、活文档描述一致。非目标：新的 Region 发布机制、多节点、快照恢复、配置扩展、revision 上限、故障注入、吞吐优化。

## 操作行为与错误矩阵

| 发生点 | 类型/行动 | 客户端可见结果 | 不可破坏条件 |
|---|---|---|---|
| `StoreMeta::add_region` 的非法 ID、重复描述、非有限空区间、重叠 | 内部不变量：fail-fast | 非 RPC 错误 | 先检查再插入；不覆盖原描述 |
| `Router::register` 的重复 Region | 内部不变量：fail-fast | 非 RPC 错误 | 不替换/破坏旧 Peer；修订旧“Err 后继续”测试 |
| `NodeStorage::create_peer` 的 Region 未在共享 `StoreMeta` 中描述 | 内部不变量：fail-fast | 非 RPC 错误 | 检查在创建 Raft/写日志之前；真实 Raft 创建失败继续返回带来源的运行错误 |
| Router 找不到请求 Region（含 0） | `PeerError::Unavailable` | `Unavailable` | 不得 panic；无提案/读屏障 |
| Peer 的 `route.region_id` 不匹配 | `PeerError::RegionMismatch` | `Internal` | 不得改为 fail-fast |
| 请求 key/range 出界 | `PeerError::KeyOutOfRegion` | `FailedPrecondition` | 发生于写入 admission 前 |
| 等待 permit/写 admission 失败或超时 | `PeerError::Unavailable` | `Unavailable` | 无已接纳的普通 Txn 请求 |
| 当前拓扑下普通 Txn 的 `client_write_ff` 回执内层拒绝 | `PeerError::Unavailable` | `Unavailable` | 仅当前单 voter 路径，不断言任意多节点 ForwardToLeader 都安全重试 |
| admission 后接收通道丢失或等待超时 | `PeerError::OutcomeUnknown` | `DeadlineExceeded` | 不声称未提交；permit 不提前释放 |
| 读屏障失败/超时 | `PeerError::Unavailable` | `Unavailable` | 不返回未经屏障的读取结果 |
| 屏障成功但同组发布视图落后 | 内部不变量：fail-fast | 非普通请求错误 | 用完整 `AppliedView.last_applied` 与屏障 `read_log_id` 比较，不仅比较 index；状态机先发布视图 |
| `Config::load` 读/解析、目录/DB 打开、Raft 构造/就绪、bind 网络 I/O | 按实际到达的底层类型最小透明包装，持有的 source 可达 | CLI 立即终止启动并报告可得来源链 | `SharedStorage::open` 直接 DB 打开错误可保留原始 RocksDB 对象；经 OpenRaft storage trait 传回的 `StorageError` 只保证其 `AnyError` 诊断快照，不承诺恢复原始 DB 对象；`Server::serve` 暂不改签名 |
| `RaftLogStore::append` 写/codec 失败 | `LogStoreError` → `StorageError`；同分类回调 `io::Error` | 由 OpenRaft 决定 | 回调恰好一次；成功在持久化后，失败非 panic |

`FutureRevision` 保持 `OutOfRange`；业务 compare 失败/空删除不是错误且不递增 revision。服务层维持对 `PeerError` 的穷举 `Status` 映射，不通过字符串匹配判断类别；业务转换仍确定 Txn 单 key，不添加 MVCC 冗余防线。

## 模块与接口提案

### 描述与注册（TASK-001）

- `server/src/node.rs::StoreMeta::add_region` 和 `region_bounds`：仅对内部编排调用；提议改为返回 `()`/合法边界引用，使用携带 Region ID/冲突范围诊断的 `assert!`/`panic!`；保留先验证全部再插入，不使用 `anyhow::bail!`。不得将无效请求 Region 与描述非法混为一谈。
- `server/src/router.rs::Router::register`：提议改为 `()`，重复 Region panic，不覆盖旧值；同步移除不再可触达的 `RegisterError` 和导出/调用。`NodeStorage::add_peer` 与 `bootstrap` 对应改造限定于登记返回值，不借此重排 Peer 创建与描述发布。
- `add_region`/`register`/`add_peer` 签名变动涉及源码各处调用，TASK-001 负责 `server/src/node.rs`、`server/src/router.rs` 的调用/测试，以及 `server/src/server.rs::Server::bind` 固定描述调用尾端、`server/src/peer.rs` 测试 helper `ctx_with_region`、`server/src/service/kv.rs` 测试模块 `store`/`test_multiple_regions_response_identity` 中对应 `.unwrap()` 的机械迁移。跨文件授权仅限这些尾端，不更改其它绑定/服务逻辑；TASK-002 不重复负责 `Server::bind` 的描述调用。已共享 `StoreMeta` 不可修改，`create_peer` 只消费现有描述。

### 启动错误与库接口（TASK-002）

- 装配顺序**保持现状**：`StoreMeta::add_region` 先建立合法描述，`GlobalCtx` 共享后，`NodeStorage::create_peer(region_id)` 只接收已描述 ID，创建后才 `add_peer` 登记。`create_peer` 对未描述 ID fail-fast，不能作为可恢复的 `anyhow` 分支；不改参数、引入描述副本或新增发布可见性机制。文件系统与直接 DB 打开失败保留原始来源，Raft 初始化/就绪失败保留 OpenRaft 返回的分类与可得诊断；启动失败不暴露假就绪。
- `server/src/config.rs::Config::load` 的公开返回从 `anyhow::Result<Config>` 改为 `Result<Config, ConfigLoadError>`（名称拟定）。仅按底层类型透明包装 `std::io::Error` 与 `toml::de::Error`；例如 `Io(io::Error)` 和 `Toml(toml::de::Error)`，不再派生 `Read`/`Parse` 阶段类别。`from_toml` 可直接返回原生解析错误；`server/src/lib.rs` 导出获批公开错误类型，`source()` 能取得原始错误。
- `server/src/server.rs::Server::bind` 的公开返回从 `anyhow::Result<Server>` 改为 `Result<Server, BindError>`（名称拟定）。按实际可达的底层类型透明包装必要的 `std::io::Error`、直接 `SharedStorage::open` 产生的 `rust_rocksdb::Error` 与各 OpenRaft 返回类型；套接字/目录同为 `io::Error` 时不自动派生公开阶段分支。OpenRaft storage trait 内部故障在 `StorageIOError`/`AnyError` 边界已经转为类型名/文本等诊断快照，`BindError` 只能保留其返回的 `StorageError`，不可声称能 downcast 回原始 RocksDB 错误。`server/src/node.rs::{bootstrap,build_raft,ready}` 与 `server/src/raft/rocksdb.rs::SharedStorage::open` 仅在无法直接表达多个类型时使用最薄具名组合层，不为纯转发造同义错误，不用 `Box<dyn Error>`/`anyhow` downcast 或文本解析完成常见分类。具体 OpenRaft 类型与组合层在 READY 契约前据源码冻结；`server/src/lib.rs` 导出获批 `BindError`，全部消费者迁移。`Server::serve` 签名不改。
- 库函数遇到真实启动失败立即返回，不进入 `listen`；CLI 接到错误后立即停止启动并输出可得的 source 链与诊断快照。只有内部装配/一致性不变量破坏才在发生处 fail-fast；监听预留早于目录创建、装配完成后才 listen，失败时已持有句柄按现有 drop/关闭顺序释放，不承诺删除持久文件或等待 OpenRaft `Raft::new` 失败路径内部 task 实际退出。错误分类不可改变请求层 `PeerError → Status` 映射。

### 存储适配（TASK-003）

- `server/src/raft/log_store.rs` 内部具名 `LogStoreError::{Db,Encode,Decode,TrailingBytes}`，在 OpenRaft trait 出口用 `StorageIOError` 转为 `StorageError<NodeId>`；不引入全局 `anyhow`。`append` 错误分支只转换一次：`let storage_error = write_logs_ctx(error); callback.log_io_completed(Err(std::io::Error::other(storage_error.clone()))); Err(storage_error)`。callback 成功仍在同步提交完成后，空 entries 也恰好一次回调。
- OpenRaft 的 `AnyError` 保存诊断快照，不保证 RocksDB 原错误可 downcast。验证回调和返回值均为同一 `Logs/Write` 分类；不声称内层原始对象的双出口同一性。日志持久化不等价于 MVCC 崩溃恢复。

### 请求路径与文档（TASK-004）

- `server/src/peer.rs` 保持 `PeerError` 的已裁定变体和 `server/src/service.rs::peer_status` 当前映射；修改误导性注释或命名时，必须限定 `client_write_ff` 回执内层 `Unavailable` 判定到当前单 voter 普通 Txn，保留 outer loss/timeout 的未知结果分支、入队成功后无 await 的 permit 转交、读屏障失败。当前 `Peer::range` 只比较 log index；按最高优先级不变量改为同组完整 `LogId` 水位比较，落后时仍 fail-fast，不改变请求错误出口。
- `server/src/command.rs`、[请求路径](../../../architecture/request-flow.md)与[架构概览](../../../architecture/overview.md)若有将 Region 0 写成 service 校验、重复注册写成可恢复错误的现行文案，改成实然（仅在相应源码已改后）；历史封版 Stage 不改。系统不变量文档仅在用户批准的规范确有变化时修订，本轮不主动改写裁定。

## 质量属性与实施顺序

实现面：现有 Rust 模块导出而非新共享错误框架；错误构造只在错误路径增加诊断，成功路径不增加分配/复制；不新增 crate 或网络 API。顺序：[Plan](../tasks/plan.md)；每项代码更改前核对符号引用，串行写入。验收由 Main 在所有任务集成后统一执行格式/静态检查与针对性行为验证，旧“拒绝重复注册”测试改测 fail-fast，未注册 Region/RegionMismatch 仍可捕获；最终在真实 CLI/server 路径及 OpenRaft append 行为上观测失败分类。仅保留有行为价值的回归测试。

## 审阅与接受记录

1. 用户先逐项裁定描述先行、只创建 `region_meta` 中 Peer，`Config::load`/`Server::bind` 按底层类型最小透明包装、同源 `io::Error` 不因阶段增设公开分支，进程入口启动失败立即停止、不承诺还原 OpenRaft 已转换的原始 DB 对象；后于 2026-09-23 整体接受 ADR/Spec/Task。实际 OpenRaft 原生错误类型、最薄组合层与全部调用方经 scout 源码核验冻结（local://TASK-002-type-freeze.md）后实施；未引入新 Region 发布协议。
2. TASK-001/003/004 的范围与验证按合同执行并验收；证据与证据限制见各合同 Verification 及 STAGE.md 验证结果表。
