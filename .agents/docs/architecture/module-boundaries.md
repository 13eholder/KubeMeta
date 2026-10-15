# 模块边界：封装单元与依赖禁令

**最后核实**：2026-10-17

## 核心规则

- 顶层业务模块（如 service、node、peer、raft、mvcc、command）是封装边界；通过模块根的声明或 re-export 明确对外出口。
- 内部子模块由所属顶层模块管理，可以按内部职责协作；禁止其他顶层模块经内部子模块路径依赖其实现。
- 可见性默认 `pub(crate)`，但它只表示 Rust 可见范围，不自动授予对外 API 身份；当前 crate 对外入口经 `lib.rs` 导出 `Config`、`CONFIG_FILE`、`ConfigLoadError`、`start`、`BootstrapError`、`RaftStartError`、`SchedulerError`、`ControlPlaneOperation`、`Server`。
- 返回值及其公开字段/方法也是出口契约的一部分；允许消费不透明返回值，不因此允许访问其私有实现或扩大导出面。
- 封装同时限定功能、错误暴露与处理责任；读取内部实现的任务授权不改变代码依赖边界。

## 允许依赖与装配白名单

下表限定 `server` crate 生产代码的顶层模块间依赖，不包含标准库和外部依赖；模块内部子模块协作不属于跨顶层依赖。

| 调用/使用方 | 允许依赖的顶层模块 | 范围 |
|---|---|---|
| service | node、command、peer | 原生请求入口、领域转换、PeerError → native `Error` 信封编码；不直读 MVCC/Router 内部 |
| peer | raft、command、scheduler（仅 TSO 窄句柄）、node 的 `GlobalCtx` | 持有 RaftGroup 与 Scheduler 分配的 peer_id，独立 start 以该 peer_id 初始化唯一 voter 并等待就绪；Raft 调用及读视图；经注入的 scheduler 根 TSO 句柄完成取号、有序提案、有限重提与 peek/Advance，不穿透网络模块内部；`GlobalCtx` 只读本 Region 描述与 admission_permits，不反向调用节点装配 |
| raft | mvcc、command | 内部构造单组 LogStore、StateMachine/ViewReader、固定配置与 NetworkFactory，以 RaftGroup 封装同源 Raft/reader；提供单 voter 初始化和就绪等待；驱动状态机、发布完整视图、组装含 term 的 outcome |
| mvcc | command | 纯领域数据与执行，不依赖 raft 或协议层 |
| command、config | 无其他顶层业务模块 | 领域类型或配置 schema |
| bootstrap（启动编排） | config、node、peer、raft、server、scheduler | 校验网络配置，先以 `TcpSocket::bind` 绑定 client 端点（不 listen），经 scheduler 模块完成 Scheduler 发现/分配/注册/Bootstrap，发现成功后由 Client 派生 TSO 窄句柄传入节点装配，构造动态 `StoreMeta`，再准备目录/共享存储并协调并发 Region 启动，最后组装持有未 listen socket 的 `Server`；经 node/raft 根出口消费装配与存储能力，经 peer 根出口消费 `Peer` 执行单 Region create → start；不直接构造 LogStore、StateMachine 或 Peer |
| server（网络与 gRPC 服务） | node、service、scheduler | 持有已 bind 未 listen 的 client socket，启动并监督两个心跳任务（经 node 根 `HeartbeatSnapshot` 出口采集、显式转换为 scheduler 模块的输入 DTO），首次 RegionHeartbeat ACK 通过后 listen，注册原生 Kv 服务并驱动 serve；不准备目录/DB、不做发现/发号/注册、不调用存储 bootstrap；心跳采集不穿透 Peer/Raft 内部 |
| scheduler（网络客户端模块） | 无其他顶层业务模块 | Scheduler 控制面 unary 与心跳双向流的 tonic 封装、类型化远端失败、单次 RPC deadline 与预算内重试、协议无关的心跳输入 DTO，以及 TSO 双向流窄句柄（allocate/peek，Clone 且复用已绑定 Channel/身份）；只依赖 proto/tonic 与自有类型，不依赖 node/peer/raft，不持有节点或 Raft 状态 |
| node（节点装配与派发） | config、peer、raft、command | 经 `GlobalCtx` 提供节点共享上下文与 Region 描述；私有持有 TSO 窄句柄并在 `create_peer` 时按 Region 注入 Peer，句柄不进入 `GlobalCtx`；基于既有描述经 `create_peer` 只构造 Peer（peer_id 取自描述），由调用方独立 start，再由 `add_peer` 登记（登记前复核 peer_id 三方一致）；内部 Router 派发请求，模块根导出协议无关的只读 `HeartbeatSnapshot` 供 server 采集；不承担目录/DB 准备、网络绑定或 Raft 内部组件拼装 |

装配层不享有任意跨层访问权，只能消费白名单模块的对外出口；新增依赖需先明确职责并获批准，再更新白名单。raft 与 mvcc 不依赖网络客户端：Peer 经 scheduler 模块根导出的窄 TSO 句柄取号，node 只做装配注入；网络与心跳只由 bootstrap/server 经 scheduler 模块持有。测试装配依赖须在具体任务中明确，不得据此扩大生产依赖。

node 保留 `node.rs` 作为模块根与 `NodeStorage` 定义；`node/global_ctx.rs` 管理 `GlobalCtx`、`StoreMeta`、`RegionMeta` 及描述校验，`node/router.rs` 管理注册表和请求派发。模块根导出 `GlobalCtx`、`StoreMeta`、`RegionMeta` 与协议无关的只读 `HeartbeatSnapshot`（region/peer 身份、epoch、leader/term、applied watermark 与 last-log）；其他顶层模块只经这些根出口消费能力，不依赖内部子模块路径。server 经 node 根的 `heartbeat_snapshot` 出口采集心跳状态并显式转换为 scheduler 模块的输入 DTO；心跳数据不穿透 Peer/Raft 内部，StoreHeartbeat 的容量类数据来自 Server 与配置层面。

启动编排是顶层 `bootstrap` 模块：`bootstrap.rs` 持有唯一 `BootstrapError`、两阶段启动顺序与 Scheduler 控制面流程（先以 `TcpSocket::bind` 绑定 client 端点但不 listen，再经 scheduler 模块发现/分配/注册/Bootstrap 建立动态 `StoreMeta`，随后节点装配，最后组装持有未 listen socket 的 `Server`），`bootstrap/node.rs` 管理目录、共享存储打开与并发 Region 启动协调，`bootstrap/region.rs` 管理单 Region 的 create → start → add。crate 根只 re-export `start` 与 `BootstrapError`，自身没有编排函数体。

`server` crate 的 `scheduler` 模块承载 Scheduler 控制面、心跳与 TSO 的 tonic 客户端：封装控制面 unary 与心跳双向流，提供类型化远端失败、单次 RPC deadline 与统一预算内的重试执行器，并定义协议无关的心跳输入 DTO；它只依赖 proto/tonic 与自有类型，不依赖 node/peer/raft。TSO 以 Clone 窄句柄提供 allocate/peek：同一共享流至多一个未完成 exchange、有界序列化，取消已发出的 exchange 时废弃整条未完成流，不将迟到响应留给后续请求；运行期只使用调用方原 deadline。Server 采集 `HeartbeatSnapshot` 并显式转换为该 DTO，scheduler 模块只做网络编码。

Router 及其供 node 调用的方法使用 `pub(super)`，不从 node 根导出；内部只依赖 peer、command 和节点共享上下文，按请求只读 `command_timeout_ms`，不调用节点装配。Router 另提供 `pub(super)` 的只读 Peer 出口（仅返回已登记 Peer 的克隆，供 `NodeStorage::heartbeat_snapshot` 汇集快照），不改变注册语义，出口可见性与 Router 其余方法同级。

Raft 状态机的读能力经 `StateMachine::reader(&self) -> ViewReader` 创建；`StateMachine::new() -> Self` 只构造状态机，不同时返回 reader。RaftGroup 的 Raft/reader 字段私有，仅通过 `raft()` / `reader()` 提供借用，不开放跨模块重新配对的构造接口；Peer 只持有 RaftGroup，不另持 reader。

`Peer::new(region_id, ctx, raft_group)` 只构造执行句柄，并在构造时核对 Region 描述中的 peer_id、入参 peer_id 与新建 Raft metrics 身份三方一致；`Peer` 以 Scheduler 分配的 peer_id 作为 OpenRaft NodeId，`store_id` 只标识承载节点。`Peer::start` 以自身 peer_id 初始化唯一 voter，经 `raft::start_single_voter` 完成初始化、Leader 等待和线性读就绪，成功返回前复核同一三方一致。`NodeStorage::create_peer` 只创建组和 Peer，不调用 start、不等待就绪、不登记；调用方必须独立 start 后再 add_peer。start 无重试或幂等处理，重复初始化保留 OpenRaft 原生失败。

`SharedStorage` 定义于 raft 的内部 `log_store` 子模块，经 raft 根导出供 node 持有；各 Region 的 LogStore 复用同一数据库，底层引擎是共享机制 crate 的 `kubemeta_rocksdb::Db`。共享 crate `kubemeta-rocksdb` 拥有打开、全部 CF 禁用压缩、同步批量写、pinned 点查与迭代机制，是 workspace 内唯一直接依赖 `rust-rocksdb` 的 package；server 与 scheduler 只经 `kubemeta_rocksdb::Db` 消费该机制，业务 CF 名称、key 布局与编码分别留在 server/scheduler，不能下沉到共享 crate。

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
node/raft/mvcc → 网络客户端    node 只做 TSO 句柄装配注入；raft/mvcc 无网络依赖；心跳状态只经 node 根 HeartbeatSnapshot 出口由 server 采集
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
- 现行启动错误归属：client bind、目录创建、DB 打开、Region 启动/超时、网络配置拒绝与 Scheduler 控制面失败统一归唯一 `BootstrapError`，具名变体为 `BindClient`/`PrepareDirectory`/`RocksDb`/`Region`/`RegionTimeout`/`Network`/`Scheduler`：`Network` 覆盖 peer_url 端口 0 与非 http scheme 等具名网络配置拒绝，`Scheduler` 覆盖发现、发号、注册、Bootstrap 请求失败与响应协议错误（保留 operation 与来源），均归 bootstrap 拥有；`RaftStartError` 是 Region 变体的来源；归属细节见[错误处理约定](../conventions/error-handling.md)。Scheduler 已有 Bootstrap 记录属不变量破坏，按[系统不变量](invariants.md) fail-fast，不产生错误变体。公共错误类型由 crate 根最小导出。
- 写结果三分支：成功 → outcome；未入队/原生确定拒绝 → `NotAdmitted`；admission 后超时/回执丢失 → `OutcomeUnknown`（不可区分已提交与否）。`RevisionReject` 是 Raft 围栏的内部无效果回执：允许同一逻辑请求在原 deadline 内换号替换提案，首次之外至多 3 次；取消、过期或次数耗尽后确定未生效归 `NotAdmitted`。读等待/屏障失败 → `ReadUnavailable`。
- Go 兼容映射：`client/go/internal/compat` 先按类型化 kind 做确定性分类（NoEffect/ReadOnly/Unknown × None/RefreshMetadata/Temporary），再把明确变体映射为 etcd sentinel/status；未知或不相容错误保守处理，不重放未知写。
