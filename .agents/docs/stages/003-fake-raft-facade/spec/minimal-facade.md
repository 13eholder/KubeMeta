# 规格：Server、Router、Peer 最小门面

**日期**：2026-09-07
**状态**：已完成
**所属 Stage**：[003-fake-raft-facade](../STAGE.md)
**架构决策**：[ADR-008：当前阶段采用 Server、Router、Peer 最小门面](../docs/adr/ADR-008-minimal-server-router-peer-facade.md)

## 已确认假设

1. 本规格只覆盖真实可启动 Server 与 KV `Txn`/`Range` 端到端路径，不实现 Watch、Lease、Compact 业务语义。
2. 当前只有一个 Peer；不存在 Region、Peer ID、leader、term、Raft log、snapshot 或全局 revision 协议。
3. Router 将所有请求投递给唯一 Peer，不制造路由元数据。
4. revision 继续由单个 Peer 内的 `MvccStateMachine` 分配。
5. Peer 直接持有 `Mutex<Option<MvccStateMachine>>`，同步串行执行写入，不引入 owner task 或请求队列。
6. Server 注册 KV、Watch、Lease、Maintenance 四类 tonic Service；未实现 RPC 返回 `UNIMPLEMENTED`，不得 panic。
7. binary 使用 clap 解析参数，并把 shutdown future 传给 library Server。
8. 本规格实现期间不使用 sub-agent；各切片共享类型和调用边界，按依赖顺序串行执行。

## 目标

构建最小但真实工作的服务门面：`server/src/bin/server.rs` 启动 library 提供的具体 `Server`，Server 组装唯一 Peer、Router 与 tonic Services；KV `Txn`/`Range` 请求经 Router 到 Peer，再由现有内存 MVCC 状态机执行。

目标用户是 KubeMeta 开发者。完成后无需 Raft、Region 或持久化即可通过真实 TCP gRPC 验证 Service 转换、单 writer apply、快照读取和 response revision 契约。

### 用户可观察行为

- `cargo run -p server --bin server -- --listen-address 127.0.0.1:2379` 启动真实 tonic 服务；
- Kubernetes 支持形态的 Txn 可以创建、更新、删除 key，并返回正确分支；
- Range 可以读取单点或当前已支持的 Kubernetes 单资源范围；
- 已返回成功的 Txn 对后续 Range 可见；
- compare 失败和删除不存在 key 不推进 revision；
- Range future revision 返回 etcd v3.6.5 一致的 `OutOfRange` 与消息；
- 尚未实现的 RPC 返回 `UNIMPLEMENTED`，进程保持可用。

## 范围

### 本规格包含

- `ServerConfig`、`Server::bind`、`Server::local_addr`、`Server::serve`；
- clap binary 参数与 Ctrl-C shutdown future；
- 唯一 Peer及其 owner 生命周期；
- 只持有唯一 Peer 的具体 Router；
- KV Txn/Range handler 与 proto response 转换；
- 四类 tonic Service 注册；
- 所有未实现 RPC 的安全 `UNIMPLEMENTED` 返回；
- 单元测试、Peer 行为测试和真实 TCP gRPC smoke test。

### 本规格不包含

- Raft、Region、leader、term、quorum、日志、HardState、snapshot；
- global revision 或多 Peer revision 协议；
- Fake 类型、虚假 ID、no-op storage、未来能力占位对象；
- Watch 事件流、Lease TTL/到期、Compact 水位/物理裁剪；
- TLS、认证、授权、metrics、动态配置、滚动升级协议；
- 性能参数调优和持久化恢复。

## 技术栈

| 能力 | 选择 |
|---|---|
| 语言 | Rust 2024 edition |
| 异步运行时 | Tokio 1，启用 `macros`、`rt-multi-thread`、`net`、`signal` |
| gRPC | tonic 0.14 |
| Protobuf | prost 0.14，复用 `proto` crate 生成的 etcd v3.6.5 client/server 类型 |
| CLI | clap 4，启用 `derive` |
| 错误定义 | thiserror 2，复用workspace依赖 |
| 状态发布 | arc-swap 1 |
| 内存持久数据结构 | imbl 7 |
| 二进制数据 | bytes 1 |

不得为本规格引入 Raft、存储引擎、通用 actor framework 或 thiserror以外的新错误/RPC框架。

## 命令

```bash
# 构建 library 与 binary
cargo build -p server --bin server

# 运行全部 server 测试
cargo test -p server

# 运行真实 TCP 集成测试
cargo test -p server --test server

# 格式检查
cargo fmt --all -- --check

# 静态检查
cargo clippy -p server --all-targets -- -D warnings

# 开发启动
cargo run -p server --bin server -- --listen-address 127.0.0.1:2379

# 查看参数
cargo run -p server --bin server -- --help
```

## 项目结构

```text
Cargo.toml                                      → workspace 依赖与 Tokio/clap feature
server/Cargo.toml                               → server crate 依赖
server/src/bin/server.rs                        → CLI、日志、退出信号、进程错误
server/src/lib.rs                               → 仅公开 Server、ServerConfig 与 ServerError
server/src/server.rs                            → bind、tonic 组装、serve、关闭
server/src/router.rs                            → 唯一 Peer 请求投递
server/src/peer.rs                              → owner 队列、MVCC apply/read、关闭
server/src/command/result.rs                    → 跨层领域结果与 outcome
server/src/mvcc/{state,state_machine,...}.rs    → 现有 MVCC，实现结果契约迁移
server/src/service/{kv,watch,lease,maintenance}.rs
                                                → RPC 边界、响应转换、UNIMPLEMENTED
server/tests/server.rs                          → 真实 TCP gRPC smoke test
```

不新建 facade、region、storage、runtime、manager 或 coordinator 目录。

## 接口与数据契约

### Server

```rust
pub struct ServerConfig {
    pub listen_address: SocketAddr,
}

pub struct Server {
    // 字段私有，由 Server 独占生命周期。
}

impl Server {
    pub async fn bind(config: ServerConfig) -> Result<Self, ServerError>;

    pub fn local_addr(&self) -> SocketAddr;

    pub async fn serve<F>(self, shutdown: F) -> Result<(), ServerError>
    where
        F: Future<Output = ()> + Send + 'static;
}
```

- `bind` 必须在返回前完成 socket bind；绑定失败直接返回错误；
- `local_addr` 返回实际地址，允许测试使用端口 `0`；
- `serve` 注册全部四类 Service并响应 shutdown；
- shutdown 后停止接收请求，等待在途 Peer 调用结束并关闭状态机；
- Server 不暴露 Router、Peer、MVCC 或 tonic builder。

### CLI

```text
server [--listen-address <IP:PORT>]
```

- `--listen-address` 类型为 `SocketAddr`；
- 默认值为 `127.0.0.1:2379`；
- 无效地址由 clap 拒绝并以非零状态退出；
- binary 捕获 Ctrl-C，构造 shutdown future传给 `Server::serve`；
- binary 不读取或修改 MVCC 状态。

### 结果类型

跨 Service、Router、Peer、MVCC 使用的领域结果位于 `command/result.rs`：

```rust
pub(crate) struct TxnOutcome {
    pub(crate) revision: i64,
    pub(crate) result: TxnResult,
}

pub(crate) struct RangeOutcome {
    pub(crate) revision: i64,
    pub(crate) result: RangeResult,
}
```

`KeyValue`、`TxnResult`、`RangeResult` 同时迁入该模块，保持依赖方向：

```text
service/router/peer/mvcc → command
command ↛ mvcc
```

契约：

- `TxnOutcome.revision` 是 compare 和 success/failure 分支执行完成时的状态机 revision；
- compare 失败与空删除返回当前 revision，不分配新 revision；
- `RangeOutcome.revision` 和 `RangeResult` 来自同一个 `MvccSnapshot`；
- Service 禁止在结果返回后重新加载最新快照补 response header。

### Peer

Peer 是唯一状态写入入口，对外只提供当前所需能力：

```rust
pub(crate) fn txn(
    &self,
    command: TxnCommand,
) -> Result<TxnOutcome, PeerError>;

pub(crate) fn range(
    &self,
    command: RangeCommand,
) -> Result<RangeOutcome, PeerError>;

pub(crate) fn begin_shutdown(&self);

pub(crate) fn shutdown(&self) -> Result<(), PeerError>;
```

写请求在 `Mutex<Option<MvccStateMachine>>` 临界区内同步 apply；锁竞争序决定并发写入顺序，不承诺 FIFO。锁内不得出现 await 点。

Range 在确认 Peer 仍接收请求后加载一次已发布快照，先用该快照 revision 判定 FutureRev，再读取数据。当前没有 ReadIndex、leader lease 或 applied index。

`begin_shutdown` 或 `shutdown` 通过 `Option::take` 停止接收新请求；`shutdown` 获取锁时等待在途 Txn 释放，形成 drain。锁中毒和关闭后的请求均映射为可重试的 gRPC `UNAVAILABLE`，不得 panic 或静默返回空结果。

### Router

Router 是具体类型，只持有唯一 Peer。它暴露 `txn`、`range`、`shutdown` 并原样转发，不解析 key、不维护 route table、不生成 ID。

Service 只依赖 `Arc<Router>`。不得从 Service 导入 `Peer`、`MvccStateMachine`、`MvccReader`、`MvccSnapshot` 或 Backend。

### tonic Service

Server 注册：

- `KvServer<KvStore>`；
- `WatchServer<WatchStore>`；
- `LeaseServer<LeaseStore>`；
- `MaintenanceServer<MaintenanceStore>`。

本规格只实现：

- `KV/Txn`；
- `KV/Range`。

以下方法统一返回 `Status::unimplemented`：

- `KV/Put`、`KV/DeleteRange`、`KV/Compact`；
- Watch 全部方法；
- Lease 全部方法；
- Maintenance 全部方法。

源码中不得保留 `unimplemented!()`。

### ResponseHeader

KV 响应 header：

- `revision` 使用对应 outcome revision；
- `cluster_id = 0`；
- `member_id = 0`；
- `raft_term = 0`。

零值表示当前没有这些真实语义，不生成虚假 ID 或 term。Txn 外层响应及其嵌套 Put/Delete/Range response 必须使用同一个 outcome revision。

### 错误契约

| 条件 | gRPC code | 消息 |
|---|---|---|
| Range revision 大于快照 revision | `OutOfRange` | `etcdserver: mvcc: required revision is a future revision` |
| 客户端请求结构不受支持 | `InvalidArgument` | 使用现有明确校验消息 |
| Peer 已关闭或状态机锁中毒 | `Unavailable` | 稳定、非空且不泄露内部锁实现的消息 |
| 尚未实现的 RPC | `Unimplemented` | 明确指出对应 RPC 尚未实现 |

原始 proto 标量字段和依赖 Kubernetes key 布局的范围形态统一在 Service→`RangeCommand` 转换边界校验：revision 保持 i64，但下游信任其非负；limit 在边界转换为 usize；key/range_end 正则化为 `ValidatedRange`。Backend、State 与 Snapshot 只接收已验证范围且不再返回形状错误；FutureRev 仍在掌握快照 revision 水位的 Peer 边界判定。不得复制范围算法，客户端输入不得触发 Backend 的 `assert!`。

## 代码风格

遵循现有 Rust 2024、rustfmt 与项目测试命名约定。使用具体类型和领域名称，不为单实现创建 trait。

```rust
impl Router {
    pub(crate) fn txn(
        &self,
        command: TxnCommand,
    ) -> Result<TxnOutcome, PeerError> {
        self.peer.txn(command)
    }
}
```

约定：

- 类型：`ServerConfig`、`TxnOutcome`；
- 方法与字段：`listen_address`、`local_addr`；
- 错误通过 `Result` 传播，不在 RPC 路径 panic；
- 不复制 key/value 内容，继续使用 `Bytes`；
- 不保留注释掉的旧实现或“以后实现”的 TODO；
- Rust 测试名采用 `test_<场景>_<行为>`；测试按领域置于 `tests` 子模块，不直接堆在根测试模块。

## 测试策略

### 单元测试

保留并迁移当前 Backend、State、StateMachine 和 proto command 转换测试。新增：

- Txn create/update/delete 返回准确 outcome revision；
- compare failed、空删除不推进 revision；
- historical/current Range 的 outcome revision 与数据来自同一快照；
- future revision 返回领域错误；
- Peer 并发 Txn 经唯一 owner 串行执行；
- Peer shutdown 完成已接收请求并 join；
- Router 的 Txn/Range 只投递给唯一 Peer。

### Service 行为测试

- Txn success/failure 分支构造正确 `ResponseOp`；
- Range 返回 kvs/count/more 和正确 header；
- Txn 外层与嵌套 response revision 一致；
- 不受支持方法返回 `Code::Unimplemented`；
- 非法 Range 经唯一fallible normalizer返回 `InvalidArgument`，不触发 panic。

### 真实 TCP 集成测试

`server/tests/server.rs`：

1. 使用 `127.0.0.1:0` bind Server；
2. 启动 `serve` 并连接生成的 `KvClient`；
3. 发送 create Txn；
4. Range 读取写入值；
5. 发送 compare-failed Txn并验证 revision 不推进；
6. 请求 future revision并验证 code/消息；
7. 调用至少一个未实现 RPC并验证 `UNIMPLEMENTED`；
8. 触发 shutdown并等待 Server/Peer task退出。

测试必须确定性执行，不使用固定端口、sleep 等待或真实时间超时作为正常同步机制。

## 边界

### 始终做到

- Service 只调用 Router；
- Peer 保持唯一状态 writer；
- Txn/Range 结果绑定同一 revision 点；
- 原始proto字段在RPC边界验证，范围语义由Peer调用唯一fallible normalizer验证；
- 未实现 RPC 返回 `UNIMPLEMENTED`；
- 所有后台任务都有 shutdown 与 join；
- 每个实现任务运行其聚焦测试，最终运行完整门禁。

### 先询问

- 添加 clap、Tokio feature以外的新依赖；
- 改变 protobuf 或生成配置；
- 改变现有 Kubernetes Txn/Range 支持子集；
- 引入 TLS、认证、持久化或新的配置文件；
- 改变 revision 分配语义；
- 增加任何 Region/Raft/Log/Snapshot 抽象。

### 永远不做

- 创建 Fake 类型、虚假 Region/Peer ID、term 或 Raft 状态；
- 创建 no-op Log/Snapshot storage或无行为 manager；
- 让 Service 直接访问 Peer/MVCC/Backend；
- 为 Peer 状态机所有权引入 owner task、请求队列或退出遥测；
- 从 response 构造阶段重新读取最新 revision；
- 在 RPC handler 使用 `unwrap`、`expect`、`panic!` 或 `unimplemented!()`；
- 编辑 vendor proto、生成文件、构建产物或报告。

## 成功标准

- [x] `cargo build -p server --bin server` 成功；
- [x] `--help` 展示 `--listen-address`，默认值为 `127.0.0.1:2379`；
- [x] Server 可绑定端口 0并通过 `local_addr()` 返回实际监听地址；
- [x] KV、Watch、Lease、Maintenance 四类 Service 均完成注册；
- [x] 真实 TCP client 可执行 create Txn并由 Range 读回；
- [x] compare failed 和空删除不推进 revision；
- [x] Txn/Range header 与嵌套响应使用准确的同点 revision；
- [x] future revision 返回 `OutOfRange` 和 etcd v3.6.5 精确消息；
- [x] 所有未实现 RPC 返回 `Unimplemented`，源码无 `unimplemented!()`；
- [x] 非法客户端范围不会触发 Backend assertion；
- [x] shutdown 后 tonic server 和 Peer 状态机均关闭，无遗留任务；
- [x] `cargo test -p server` 通过；
- [x] `cargo fmt --all -- --check` 通过；
- [x] `cargo clippy -p server --all-targets -- -D warnings` 通过。

## 待解决问题

无。规格内容来自已批准的 ADR-008 执行方案；任何新问题必须先回到本规格记录并经人工审查，之后才能进入实现。
