# 模块边界：封装单元与依赖禁令

**最后核实**：2026-10-22

## 核心规则

- 顶层业务模块（如 service、node、peer、raft、mvcc、command）是封装边界；通过模块根的声明或 re-export 明确对外出口。
- 内部子模块由所属顶层模块管理，可以按内部职责协作；禁止其他顶层模块经内部子模块路径依赖其实现。
- 可见性默认 `pub(crate)`，但它只表示 Rust 可见范围，不自动授予对外 API 身份；当前 crate 对外入口经 `lib.rs` 导出 `Config`、`CONFIG_FILE`、`ConfigLoadError`、`Server`、`BindError`、`RunError`。
- 返回值及其公开字段/方法也是出口契约的一部分；允许消费不透明返回值，不因此允许访问其私有实现或扩大导出面。
- 封装同时限定功能、错误暴露与处理责任；读取内部实现的任务授权不改变代码依赖边界。

## 允许依赖与装配白名单

下表限定 `server` crate 生产代码的顶层模块间依赖，不包含标准库和外部依赖；模块内部子模块协作不属于跨顶层依赖。

| 调用/使用方 | 允许依赖的顶层模块 | 范围 |
|---|---|---|
| service | context、node、command、peer | 原生请求入口、领域转换、PeerError → native `Error` 信封编码；不直读 MVCC/Router 内部 |
| context | config、command | `NodeContext = Config + StoreMeta` 单 Arc 冻结共享；拥有 StoreMeta/RegionMeta/PeerNode与描述校验，不依赖运行时上层 |
| peer | context、raft、command、scheduler（仅 TSO 窄句柄） | 持有 RaftGroup 与动态 peer 身份，按 `PeerStartMode` 参数成形；Raft 窄能力调用、读视图、NotLeader 领域映射、单组 close/stop；TSO 句柄仅取号/peek |
| raft | context、mvcc、command、config（仅 RaftConfig 只读输入）、kubemeta-proto/tonic（仅 Raft 数据面） | 封装同源 Raft/reader、单组存储、成员成形、逻辑快照与完整视图发布；对外只暴露 metrics/client_write_ff/复制RPC/shutdown/core_stop_reason窄能力，生产 raw getter不存在 |
| mvcc | command | 纯领域数据与执行，不依赖 raft 或协议层 |
| tasks | 无其他顶层业务模块 | 节点级 TaskSet：登记/完成流/关闭生产者/稳定归零与单消费者语义；不感知业务类型 |
| command、config | 无其他顶层业务模块 | 领域类型或配置 schema |
| bootstrap（装配层） | config、context、node、peer、raft、scheduler、server | Scheduler 发现、目录/共享存储/NodeStorage/启动计划构造；消费 bind 本地地址与心跳配置类型，不启动 Peer、不操作 Raft、不 listen、不拥有停止流程 |
| server（生命周期与网络服务） | bootstrap、node、service、scheduler、tasks、raft（仅 wire/入站类型） | `Server::bind`只保留双socket；run调用assemble、启动peer listener、经NodeStorage复制入口收vote/append/snapshot、监督心跳/client/TaskSet并统一收尾 |
| scheduler（网络客户端模块） | 无其他顶层业务模块 | Scheduler 控制面 unary 与心跳双向流的 tonic 封装、类型化远端失败、单次 RPC deadline 与预算内重试、协议无关心跳输入 DTO，以及 TSO 双向流窄句柄；不持有节点或 Raft 状态 |
| node（节点资源与派发） | context、peer、raft、command、tasks | 持有共享存储、SnapshotManager、TaskSet与唯一Router；start(plan)构造/stage/start/register全部Peer，stop聚合收尾；注入TSO句柄，汇集心跳；不承担网络绑定或控制面发现 |

装配层只能消费白名单出口；新增依赖先批准再登记。raft 的 proto/tonic 依赖仅用于 Raft 数据面，控制面与 TSO 网络仍由 scheduler 模块拥有；mvcc 无网络依赖，node 仅注入 TSO 窄句柄与提供只读注册表/心跳。测试装配权限不能扩大生产依赖。

`context.rs` 是节点静态上下文正本：NodeContext以单Arc持有Config与StoreMeta，StoreMeta/RegionMeta/PeerNode和描述校验同属该模块；发布后不可变，不含Peer表、启动方式或生命周期方法。`tasks.rs` 是通用TaskSet正本，只依赖标准库与tokio同步原语，不感知写/读业务类型。

启动切片由server与bootstrap共同完成且允许该双向引用：`Server::run`调用`bootstrap::assemble`取得AssembledNode，assemble消费server在bind期记录的本地地址与心跳配置类型；除此之外bootstrap不启动Peer、不listen、不操作Raft、不拥有停止流程。bootstrap/node.rs只准备目录与共享存储、读取`region_has_state`构造启动计划并构造NodeStorage。

`server` crate 的 `scheduler` 模块承载 Scheduler 控制面、心跳与 TSO 的 tonic 客户端：封装控制面 unary 与心跳双向流，提供类型化远端失败、单次 RPC deadline 与统一预算内的重试执行器，并定义协议无关的心跳输入 DTO；它只依赖 proto/tonic 与自有类型，不依赖 node/peer/raft。TSO 以 Clone 窄句柄提供 allocate/peek：同一共享流至多一个未完成 exchange、有界序列化，取消已发出的 exchange 时废弃整条未完成流，不将迟到响应留给后续请求；运行期只使用调用方原 deadline。Server 采集心跳快照并显式转换为该 DTO，scheduler 模块只做网络编码。

Router及其供node调用的方法使用`pub(super)`，不从node根导出。Router内部唯一`PeerState{peer,ready}`：stage核对静态描述/本地身份/Store归属后发布ready=false复制视图；register核对实际完整membership后发布业务ready。复制查找忽略ready，业务txn/range要求ready且epoch严格相等；重复stage/register与未stage register均fail-fast，不覆盖旧Peer。Router另提供全部Peer快照供停止、健康检查与心跳汇集。

Raft模块拥有SnapshotManager与per-Region SnapStore；NodeStorage在单Store生命周期持有一个SnapshotManager，并向各RaftGroup注入对应Region的SnapStore。StateMachine使用SnapStore恢复/持久化current，并拥有MVCC、Raft applied state与完整AppliedView发布。RaftGroup的Raft/reader同源且私有，生产代码只经metrics/client_write_ff/复制RPC/shutdown/core_stop_reason窄能力取用；测试raw能力仅经`cfg(test)`的`raft_for_test`链取得。

Peer构造、start返回与register三阶段复核身份；`PeerStartMode`只作为start参数，不写入Peer或NodeContext。NodeStorage.start在自身调用帧创建RaftGroup与Peer、先全部stage后逐组start/register；失败后已创建资源由Router持有并纳入NodeStorage.stop。Peer.close与接纳/admission/重入共用门禁，Peer.stop只停本组。

`SharedStorage`定义于raft的内部`log_store`子模块，经raft根导出供bootstrap准备与node持有；各Region的LogStore复用同一数据库，`region_has_state`只回答持久化Raft状态事实并保留来源。底层引擎是共享机制crate的`kubemeta_rocksdb::Db`；共享crate拥有打开、全部CF禁用压缩、同步批量写、pinned点查与迭代机制，是workspace内唯一直接依赖`rust-rocksdb`的package，业务CF名称、key布局与编码分别留在server/scheduler，不能下沉到共享crate。

## scheduler crate 模块边界

`scheduler` 是独立元数据服务 crate，顶层模块依赖白名单：

| 调用/使用方 | 允许依赖 | 范围 |
|---|---|---|
| service | metadata、allocator、tso、config（CanonicalUrl）、model、error、kubemeta_proto | tonic 适配：decode/encode/错误信封、11 个 unary、RegionHeartbeat 每流一任务（mpsc 容量 1）、Tso 双向流（逐请求顺序响应、模式非法走 InvalidRequest 信封不改状态）；不含业务条件与锁 |
| allocator | metadata、meta_store（AllocatorRecord）、model、error | 统一 ID 序列：state 锁贯穿计划→`Metadata::persist_allocator`→发布，每批 issued_end 先持久化；不持有 MetaStore 实例 |
| tso | metadata、meta_store、model、error | 全局 C/H 发号状态：窗口计算、受检算术与计算时溢出 fail-fast、先持久化后发布；硬状态提交经 Metadata 协调，不直接持有 MetaStore 实例 |
| metadata | meta_store、model、error、config | 硬状态唯一提交/发布协调者（锁序至 published，短同步锁不跨 await）与软状态/区间查询 |
| meta_store | kubemeta_rocksdb、config（CanonicalUrl）、model、error | `meta` CF 固定 key/version/bincode 布局；全部同步 DB 操作位于 spawn_blocking |
| server | service、metadata、allocator、config、error、kubemeta_proto（SchedulerServer 注册） | TcpSocket 两阶段 start/serve 与 tonic Server 收束 |
| config、model、error | 标准库与 workspace 依赖 | 不依赖 tonic/native/存储 |

crate 根导出 `Config`、`CONFIG_FILE`、`ConfigError`、`ConfigLoadError`、`UrlError`、`StartupError`、`ServeError`、`Server`、`start`。禁止：service/metadata/allocator/tso 依赖 tonic 类型或直接 RocksDB；Metadata 反向持有 Allocator；业务 CF 名称/key 布局下沉共享 crate。

## client/go 顶层产物边界

Go module `client`（`client/go/`）分三个子域，依赖方向单向：`client/v3`（含 `client/v3/kubernetes` 包装）依赖生成层 `api/**` 与 `internal/compat`；`internal/compat` 只依赖生成层 `api/**`，禁止 import `client/v3`（防 facade↔compat 循环）。kubernetes 包装除 `client/v3` 根类型外还消费 `api/v3/mvccpb` 结果类型。`api/**/*.pb.go` 全部由 `generate.sh` 从 `protos/` 唯一源生成（native 现代插件 + compat gofast），不手改生成物；`api/v3/v3rpc/rpctypes` 是维护的兼容代码（etcd 派生，来源与许可见 [docs/proto.md](../../../docs/proto.md)），不属生成物。可用运行入口为 `New`/`KV.Get`/`Txn.Commit`/`Close`/`Ctx`/`Endpoints`（经 Scheduler 发现与路由的真实运行时）；`internal/compat` 拆为不依赖身份的参数正规化与路由发现后的身份绑定两阶段。TSO 语义对 Go 端无新增接口要求：号码与读屏障均在服务端完成，客户端继续消费既有结果解码、错误分类与分页映射；稀疏 revision、响应头 C 与固定快照由既有 compat 分类承载。其余未实现的公开能力（Watch/Lease/Maintenance/Cluster 等）保持显式 panic/unavailable。

```rust
// service/kv.rs：请求经节点入口执行，领域命令来自 command。
use crate::command::TxnCommand;
use crate::node::NodeStorage;

// raft/state_machine.rs：raft 消费 MVCC 对外能力。
use crate::command::RaftCommand;
use crate::mvcc::{MvccStateMachine, MvccView};
```

禁止的依赖（机械检查清单）：

```text
command → proto/tonic          Command 是协议无关契约，不感知 wire 类型
command → mvcc 内部 State      command 只定义数据形状，不触碰状态实现
mvcc    → proto/tonic          状态机不感知 RPC 层
mvcc    → 具体 Raft 库          mvcc 不依赖 openraft；apply 由 raft 层驱动
mvcc    → raft 概念            mvcc 不感知 raft_term（见下方裁定案例）
state/key_index → service      mvcc 内部实现对上层完全隐藏
server、scheduler → rust-rocksdb  共享 RocksDB 机制的唯一直接依赖方是 kubemeta-rocksdb
internal/compat → client/v3    Go compat 禁止反向依赖 facade（防循环）
scheduler 模块 → node/peer/raft  网络客户端只依赖 proto/tonic 与自有 DTO
node/mvcc → 网络客户端         node 仅注入 TSO 句柄；mvcc 无网络依赖；心跳协议无关
raft → SchedulerClient/node/service  raft 的网络例外只允许 Raft 数据面，禁止控制面发现与上层依赖
```

对应出口示例：`mvcc.rs` 隐藏内部模块，只导出 writer 与不可变读取视图：

```rust
// mvcc.rs
mod backend;
mod key_index;
mod revision_value;
mod state;
mod state_machine;
mod view;

pub(crate) use state_machine::MvccStateMachine;
pub(crate) use view::MvccView;
```

外部模块无法获取 `State`、`KeyIndex`、`&mut State` 或内部 generation/revision map。

## 裁定案例：mvcc 不得感知 raft_term

应然计划最初让 mvcc 构造完整 outcome、由 raft 补填字段。用户裁定：mvcc 不得感知 `raft_term`。

实然边界：

```rust
// mvcc 返回不含 term 的结果
pub(crate) struct MvccApplied { revision, result }   // apply_txn 的返回
pub(crate) struct MvccRead { revision, result }      // view::range 的返回

// raft 层在 apply 臂组装 outcome 并补填 term
RaftOutcome::Txn(TxnOutcome { revision, raft_term: entry.log_id.leader_id.term, result })
```

同类概念照此处理：下层模块返回纯领域结果，上层（更靠近调用方的层）负责组装含自身概念的完整结果。

## 错误的统一暴露

- 共享 `PeerError` 经 peer/router/node 传递；不要求每个透传层额外包装一套错误类型。
- `service` 将内部错误编码为类型化 native `Error` 放入 `ResponseHeader.error`（gRPC OK，错误响应不携带 execution/result）；wire 解码拒绝（缺必需字段/oneof、未知 enum、区间 `end <= start`、数值不可表示）同样走 `InvalidRequest` 信封；只有 transport/codec 失败才返回 `tonic::Status`。
- raft/openraft 原生请求错误在 Peer 边界收敛，不直接漏给 service；config 暴露 `ConfigLoadError`，按类型保留配置文件读取的 `std::io::Error` 或 TOML 解析的 `toml::de::Error`。
- 启动错误按生命周期分层：网络配置与bind失败进入公开不透明`BindError`；装配、目录/DB、Raft状态读取、Scheduler控制面、peer listen、Region启动与统一收尾失败进入公开不透明`RunError`并保留source链；拓扑不匹配具名拒绝，AlreadyBootstrapped匹配采纳。具体行动模式见[错误处理约定](../conventions/error-handling.md)，装配不变量见[系统不变量](invariants.md)。
- 写结果三分支：成功 → outcome；未入队/原生确定拒绝 → `NotAdmitted`；admission 后超时/回执丢失 → `OutcomeUnknown`（不可区分已提交与否）。`RevisionReject` 是 Raft 围栏的内部无效果回执：允许同一逻辑请求在原 deadline 内换号替换提案，首次之外至多 3 次；取消、过期或次数耗尽后确定未生效归 `NotAdmitted`。读等待/屏障失败 → `ReadUnavailable`。
- Go 兼容映射：`client/go/internal/compat` 先按类型化 kind 做确定性分类（NoEffect/ReadOnly/Unknown × None/RefreshMetadata/Temporary），再把明确变体映射为 etcd sentinel/status；未知或不相容错误保守处理，不重放未知写。
