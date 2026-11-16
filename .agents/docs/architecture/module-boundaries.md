# 模块边界：封装单元与依赖禁令

**最后核实**：2026-12-10

## 核心规则

- 顶层业务模块（如 `service`、`node`、`peer`、`raft`、`mvcc`、`command`）是封装边界；通过模块根的声明或 re-export 明确对外出口。
- 内部子模块由所属顶层模块管理，可以按内部职责协作；禁止其他顶层模块经内部子模块路径依赖其实现。
- 可见性默认 `pub(crate)`，但它只表示 Rust 可见范围，不自动授予对外 API 身份；当前 crate 对外入口经 `lib.rs` 导出 `Config`、`CONFIG_FILE`、`ConfigLoadError`、`Server`、`BindError`、`RunError`。
- 返回值及其公开字段/方法也是出口契约的一部分；允许消费不透明返回值，消费方仅限于公开出口契约，不得访问其私有实现。
- 封装同时限定功能、错误暴露与处理责任；读取内部实现的任务授权不改变代码依赖边界。

## 允许依赖与装配白名单

下表限定 `server` 生产代码的封装边界与依赖方向；协议/框架的专用例外同时列明。模块内部子模块协作通过所属模块根组织，测试装配不能扩大生产权限。

| 调用/使用方 | 允许依赖的顶层模块 | 范围 |
|---|---|---|
| `service` | `context`、`node`、`command`、`raft`（仅 `wire` 与 `TypeConfig`）、`kubemeta-proto`、`tonic` | `service/kv` 内部拥有业务 wire 纯编解码、完整性/表示性校验与类型化错误信封拼装，取得真实身份上下文后经 `NodeStorage` 执行；`RaftService` 验证 `RaftEnvelope`、解码 `wire` 并路由到 `NodeStorage` 复制入口 |
| `context` | `config`、`command`、`raft`（仅 `AddressBook`）、`scheduler`（仅 `Client`） | 不可变静态上下文、`StoreMeta` 聚合校验与共享控制面/地址句柄；不含生命周期方法 |
| `peer` | `context`、`raft`、`command`、`scheduler`（严格仅 `SchedulerError` 错误归约） | 持有 `RaftGroup` 与动态 peer 身份；执行范围门禁、`Semaphore` 准入、TSO 取号（含至多 3 次 `RevisionReject` 重试）、Raft 提案/读屏障，并以 `command::RegionHeartbeat` 采集心跳快照 |
| `raft` | `mvcc`、`command`、`codec`、`config`（仅 `RaftConfig`）、`scheduler`（仅 `Client` 用于 `AddressBook`）、`storage`、`kubemeta-proto`/`tonic`（仅 Raft 数据面） | 封装同源 `RaftNode`/`ViewReader`、日志存储、快照存储与安装、`AddressBook`（`store_id -> (addr, Channel)` 缓存与失败驱逐）、`start_bootstrap` / `start_wait_ready` |
| `mvcc` | `command` | 纯领域数据与状态机执行，不依赖 raft 或协议层 |
| `storage` | `kubemeta-rocksdb` | 共享 `SharedStorage`（封装 `META_CF` 与 `LOG_CF` 打开及同步写入） |
| `codec` | 无其他顶层业务模块 | 轻量 bincode 序列化封装，供 `node` 本地元数据与 `raft` 日志存储使用，无业务依赖 |
| `command` | 无其他顶层业务模块（亦无 `kubemeta-proto` / `openraft` 依赖） | 仅拥有协议无关的纯领域模型（含 KV 命令/结果、`command/meta` 唯一正本、`StoreHeartbeat`/`RegionHeartbeat`）与 `ExecutionError`，不带 wire 字段，无运行实例依赖 |
| `config` | 无其他顶层业务模块 | 配置 schema 与校验 |
| `scheduler`（客户端模块） | `command`、`kubemeta-proto`、`tonic` | 内部拥有控制面 proto 转换、`Client`（全部 unary RPC）、`TsoStream`（`allocate_revision` / `peek_revision`）与 `RegionHeartbeatSession`，通信或协议失败返回 `SchedulerError` |
| `node` | `context`、`peer`、`raft`、`scheduler`、`storage`、`codec`、`command`、`config` | `OpenedNode` / `RunningNode` Typestate 生命周期、共享存储与元数据持久化、唯一 `Router`、事件驱动后台心跳与健康检查；打开与启动失败以 `thiserror` 类型化错误（`NodeOpenError`）汇入 `RunError` |
| `server` | `config`、`node`、`service`、`raft`（仅 `RaftStartError`） | 双 socket 绑定、`OpenedNode -> RunningNode` 启动装配、原生 `TcpIncoming` 双服务运行与统一停止 |

`mvcc` 无协议或网络运行依赖；独立 `scheduler` crate 只作为 `server` 的测试依赖，生产经 `scheduler::Client` 通信。

`context.rs` 是节点静态上下文正本：`StoreMeta` 聚合既有 Region，拥有描述发布前的校验；发布后不可变，不含执行 Peer 表、启动方式或生命周期方法。领域值以 `command/meta` 为正本。

`Router` 及其供 `node` 调用的方法使用 `pub(super)`，不从 `node` 根导出。Router 内部唯一 `PeerState { peer, ready }`：`stage` 核对静态描述/本地身份/Store 归属后发布 `ready = false` 复制视图；`register` 核对实际完整 membership 后发布业务 ready。复制查找忽略 ready，业务 `txn`/`range` 要求 ready 且 epoch 严格相等；重复 `stage`/`register` 与未 `stage` `register` 均 fail-fast，不覆盖旧 Peer。Router 另提供全部 Peer 快照供停止与健康检查。

`raft` 模块拥有 `SnapshotManager` 与 per-Region `SnapshotStore`；`StateMachine` 使用 `SnapshotStore` 恢复/持久化 `current`，并拥有 MVCC、Raft applied state 与完整 `AppliedView` 发布。`RaftGroup` 的 `RaftNode`/`ViewReader` 同源且私有；对外窄能力包含初始化事实、`metrics`、`metrics_watch`、写提案、复制 RPC 与停止，测试 raw 能力仅经 `cfg(test)` 的 `raft_for_test` 链取得。

`Peer` 构造、`start` 返回与 `register` 三阶段复核身份；单组首次成形或恢复等待由 `Peer::is_bootstrap_leader()`（`peers[0]`）与真实 Raft 初始化状态决定。已创建资源由 `Router` 持有并纳入 `NodeStorage::stop`。`Peer::close` 与 `Semaphore`/执行门禁共用状态，`Peer::stop` 只停本组。

- `SharedStorage` 定义于 `server/src/storage.rs`；本地元数据及各 Region 的 `RaftLogStore` 共用同一数据库，按 `region_id` 大端前缀隔离。底层引擎是共享机制 crate 的 `kubemeta_rocksdb::Db`；共享 crate 拥有打开、全部 CF 禁用压缩、同步批量写、pinned 点查与迭代机制，是 workspace 内唯一直接依赖 `rust-rocksdb` 的 package，业务 CF 名称、key 布局与编码留在 `server`/`scheduler`。`node` 与存储层的全部同步目录创建、RocksDB 打开/读写及快照文件操作均位于受控阻塞执行段（`spawn_blocking`），并对内部 panic 执行 `resume_unwind` 保持 fail-fast。

MVCC 根出口包含候选恢复所需的 `RestoreError`，持有纯领域 revision 与诊断，不携带 Raft/Region 概念。Raft 在快照边界消费恢复结果，持有 metadata、水位与持久提交/发布责任。`tracing` 是两个 Rust crate 的事件依赖，`tracing-subscriber` 只在可执行入口安装。

## scheduler crate 模块边界

`scheduler` 是独立元数据服务 crate，顶层模块依赖白名单：

| 调用/使用方 | 允许依赖 | 范围 |
|---|---|---|
| `service` | `metadata`、`allocator`、`tso`、`config`（`CanonicalAddress`）、`model`、`error`、`kubemeta-proto`、`tonic` | tonic 适配：decode/encode/错误信封、11 个 unary、RegionHeartbeat 双向流每流一任务（mpsc 容量 1）、Tso 双向流（逐请求顺序响应、模式非法走 `InvalidRequest` 信封不改状态）；不含业务条件与锁 |
| `allocator` | `metadata`、`meta_store`（`AllocatorRecord`）、`model`、`error` | 统一 ID 序列：state 锁贯穿计划→`Metadata::persist_allocator`→发布，每批 `issued_end` 先持久化；不持有 `MetaStore` 实例 |
| `tso` | `metadata`、`meta_store`（`TsoRecord`）、`error` | 全局 C/H 发号状态：窗口计算、受检算术与计算时溢出 fail-fast、先持久化后发布；硬状态提交经 `Metadata` 协调，不直接持有 `MetaStore` 实例 |
| `metadata` | `meta_store`、`allocator`（仅 `bootstrap` 按借用参数申请 ID）、`config`（`Config`、`CanonicalAddress`）、`model`、`error` | 硬状态唯一提交/发布协调者（含基于 `bootstrap_peers` 的静态协同首建 `Metadata::bootstrap` 与内部 `join_commit` 防取消落盘收束）及软状态/区间查询；`bootstrap` 按借用参数 `&Arc<Allocator>` 申请 Region/Peer ID，`Metadata` 结构体自身不反向持有 `Allocator` 实例 |
| `meta_store` | `kubemeta_rocksdb`、`model`、`error` | `meta` CF 固定 key/version/bincode 布局；全部同步 DB 操作位于 `spawn_blocking` |
| `server` | `service`、`metadata`、`allocator`、`tso`、`config`、`error`、`kubemeta-proto`（`SchedulerServer` 注册）、`tonic` | `TcpSocket` 两阶段 `start`/`serve`（构造 `Metadata`、`Allocator` 与 `TsoAllocator`）及 tonic `Server` 收束 |
| `config`、`model`、`error` | 三者内部协作及边界错误源（`kubemeta_rocksdb::Error`、`tonic::transport::Error`、`bincode`/`toml`/`tokio`） | 三者内部协作完成 `CanonicalAddress`、受检 ID 与配置解析校验；`error` 封装启动/存储与服务边界的 `kubemeta_rocksdb::Error`、`tonic::transport::Error` 及 `FatalState`，`service`/`metadata`/`allocator`/`tso` 业务状态层不直接操作 `kubemeta_rocksdb::Db` |

crate 根导出 `CONFIG_FILE`、`CanonicalAddress`、`Config`、`AddressError`、`ConfigError`、`ConfigLoadError`、`ServeError`、`StartupError`、`Server`、`start`。禁止：`metadata`/`allocator`/`tso` 依赖 tonic/`kubemeta-proto`；`service`/`metadata`/`allocator`/`tso` 直接操作 `kubemeta_rocksdb::Db`；`Metadata` 反向持有 `Allocator` 实例；业务 CF 名称/key 布局下沉共享 crate。

## client/go 顶层产物边界

Go module `client`（`client/go/`）分三个子域，依赖方向单向：`client/v3`（含 `client/v3/kubernetes` 包装）依赖生成层 `api/**` 与 `internal/compat`；`internal/compat` 只依赖生成层 `api/**`，禁止 import `client/v3`（防 facade↔compat 循环）。`kubernetes` 包装除 `client/v3` 根类型外还消费 `api/v3/mvccpb` 结果类型。`api/**/*.pb.go` 全部由 `generate.sh` 从 `protos/` 唯一源生成（native 现代插件 + compat gofast），不手改生成物；`api/v3/v3rpc/rpctypes` 是维护的兼容代码（etcd 派生，来源与许可见 [docs/proto.md](../../../docs/proto.md)），不属生成物。可用运行入口为 `New`/`KV.Get`/`Txn.Commit`/`Close`/`Ctx`/`Endpoints`（经 Scheduler 发现与路由的真实运行时）；`internal/compat` 拆为不依赖身份的参数正规化与路由发现后的身份绑定两阶段。`cmd/devstart` 一键拉起 1 Scheduler + 3 Server 验证集群。其余未实现的公开能力（`KV.Compact`、Watcher、Lease、Maintenance）保持显式 panic。

```rust
// service/kv.rs：请求经节点入口执行，领域命令来自 command。
use crate::command::{RangeCommand, TxnCommand};
use crate::node::NodeStorage;

// raft/state_machine.rs：raft 消费 MVCC 对外能力。
use crate::command::{RaftCommand, RaftOutcome, RangeCommand, RangeOutcome, TxnOutcome};
use crate::mvcc::{MvccSnapshot, MvccStateMachine, MvccView};
```

禁止的依赖（机械检查清单）：

```text
command → kubemeta-proto/openraft 或任何其他业务模块  command 仅保留协议无关的纯领域模型与 ExecutionError
command → mvcc 内部 backend    command 只定义数据形状，不触碰状态实现
codec   → 任何业务模块         codec 仅为无业务依赖的 bincode 序列化机制
peer    → scheduler 传输/客户端实现（SchedulerError 除外）  心跳快照使用 command::RegionHeartbeat
mvcc    → proto/tonic          状态机不感知 RPC 层
mvcc    → 具体 Raft 库          mvcc 不依赖 openraft；apply 由 raft 层驱动
mvcc    → raft 概念            mvcc 不感知 raft_term（见下方裁定案例）
backend/key_index → service    mvcc 内部实现对上层完全隐藏
server、scheduler → rust-rocksdb  共享 RocksDB 机制的唯一直接依赖方是 kubemeta-rocksdb
internal/compat → client/v3    Go compat 禁止反向依赖 facade（防循环）
scheduler 模块 → node/peer/raft  Client 只消费 command 领域合同与传输原语
mvcc → scheduler模块           mvcc 无网络或控制面依赖
raft → node/service            raft 的网络例外只允许 Raft 数据面与 AddressBook，禁止上层依赖
```

对应出口示例：`mvcc.rs` 隐藏内部模块，只导出 writer、不可变读取视图与快照恢复接口：

```rust
// mvcc.rs
mod backend;
mod key_index;
mod revision_value;
mod state_machine;

pub(crate) use backend::RestoreError;
pub(crate) use state_machine::{MvccSnapshot, MvccStateMachine, MvccView};
```

外部模块无法获取 `PrefixBackend`、`DualTree`、`KeyIndex`、`RevisionValueStore` 或内部 generation/revision 索引结构。

## 裁定案例：mvcc 不得感知 raft_term

应然计划最初让 mvcc 构造完整 outcome、由 raft 补填字段。用户裁定：mvcc 不得感知 `raft_term`。

实然边界：

```rust
// mvcc 返回不含 raft_term 的纯领域结果
impl MvccStateMachine {
    pub(crate) fn apply_txn(&mut self, txn: TxnCommand, revision: i64) -> TxnResult { ... }
}
impl MvccView {
    pub(crate) fn range(&self, command: &RangeCommand, read_revision: i64) -> RangeResult { ... }
}

// raft 层在 apply 臂与 AppliedView 读取出口组装完整 outcome 并补填 raft_term
RaftOutcome::Txn(TxnOutcome { revision, raft_term: entry.log_id.leader_id.term, result })
RangeOutcome { revision: response_revision, raft_term, result: self.mvcc.range(command, read_revision) }
```

同类概念照此处理：下层模块返回纯领域结果，上层（更靠近调用方的层）负责组装含自身概念的完整结果。

## 错误的统一暴露

- 共享 `ExecutionError` 由 `command` 定义，经 `peer`/`router`/`node` 传递，不为纯透传额外套同义错误层。
- `service/kv` 拥有业务 wire 纯编解码并拼装类型化 native 错误信封，取得真实上下文后经 `NodeStorage` 执行。错误响应无 execution/result，业务拒绝 gRPC OK；结构错误与领域拒绝的具体协议由[API 子集](api-subset.md)维护。
- `raft`/openraft 原生请求错误在 `Peer` 边界收敛，不直接漏给 `service`；`config` 暴露 `ConfigLoadError`，按类型保留配置文件读取的 `std::io::Error`、TOML 解析的 `toml::de::Error` 或部署值非法的具名错误。
- 启动与运行错误按生命周期分层：库模块不使用 `anyhow`，统一用 `thiserror` 定义类型化错误；网络配置与 bind 失败进入公开不透明 `BindError`；`node` 打开与启动失败（`NodeOpenError`）、控制面发现/首建、peer/client listen、Region 启动、后台心跳/健康检查失败与停机收尾失败进入公开不透明 `RunError` 并保留 source 链。具体行动模式见[错误处理约定](../conventions/error-handling.md)，装配不变量见[系统不变量](invariants.md)。
- 写结果分类：成功 → outcome；未入队/原生确定拒绝 → `NotAdmitted`；admission 后超时/回执丢失 → `OutcomeUnknown`（不可区分已提交与否）。取号后的本地非 leader 检查确定未提交，返回 `NotLeader`；写回执的 `ForwardToLeader` 归入 `OutcomeUnknown` 并保留 leader hint，读 `Advance` 的同类错误仍可返回 `NotLeader`。`RevisionReject` 是 Raft 围栏的内部无效果回执：允许同一逻辑请求在原 deadline 内换号替换提案，首次之外至多 3 次；取消、过期或次数耗尽后确定未生效归 `NotAdmitted`。读等待/屏障失败 → `ReadUnavailable`。
- Go 兼容映射：`client/go/internal/compat` 先按类型化 kind 做确定性分类（NoEffect/ReadOnly/Unknown × None/RefreshMetadata/Temporary），再把明确变体映射为 etcd sentinel/status；未知或不相容错误保守处理，不重放未知写。
