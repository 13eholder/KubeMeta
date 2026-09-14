# 规格：ADR-013～015 当前接口与装配改造

## 状态与授权

2026-09-14，主代理根据用户授权制定并冻结。用户明确选择“当前接口与装配改造”：完成协议扩展、NodeStorage 集成和静态配置；不新增分布式路由、Go 客户端、真实 Raft 或未实现业务。执行者只拥有各自 Task Contract 授予的实现权限，规格与架构只能由主代理调整。

本轮修订：用户要求 RequestHeader 成为请求的第一个字段，proto 目录不放置测试，代码阅读与问题定位仅由 Main 完成。以下新规则取代先前 header=100 和 proto 独立测试方案；sub-agent 仅执行 Main 给定的修改。

二次修订：用户验收要求 ResponseHeader 的身份字段 cluster_id、member_id、region_id 连续声明，顺序与 RequestHeader 一致；region_id 保持编号 5、位于 member_id 声明的下一行。该约束仅涉及源码声明位置，不改变任何字段编号、类型、presence 或 wire 格式。

三次修订（2026-09-14）：用户人工修正 proto——RequestHeader 与 ResponseHeader 的身份字段改为非可选标量，0 表示未指定；ResponseHeader 身份三元组占据编号 1～3，revision=4、raft_term=5。同时用户要求：config.toml 固定路径改为进程工作目录下 `server/config/config.toml`；config 测试聚焦有意义的可观测行为（含真实监听正向路径），而非退出耗时；`node_storage.rs` 重命名为 `node.rs`，类型名 NodeStorage 不变。以下规则取代先前冲突条款。

四次修订（2026-09-14）：用户矫正设计——所有 Peer 的生命周期由 Router 承载，Node 不承载；Node→Peer、Peer↔Peer 的通信一律由 Router 转发。用户已同步修改两个结构体的注释；本节相关条款随之更正。当前代码的关闭路径仍由 NodeStorage 直接作用于其持有的 Peer，与矫正后设计的对齐待后续实现。

## 目标及范围

1. ADR-013：给全部 RPC 入口请求加入身份元数据，扩展响应 Region 字段，迁移全部现有 Rust 调用点。
2. ADR-014：Server 面向 NodeStorage，Router 保留在 NodeStorage 内部；NodeStorage 管理现有本地 Peer 的生命周期。
3. ADR-015：用固定工作目录 config.toml 替换 clap，当前只有 listen_address。

不实现 RegionMeta、节点身份分配、远端转发、Go 客户端、RocksDB、快照、OpenRaft 或 Watch/Lease/Maintenance 业务。它们没有现成实现，不能用空 map、虚假 ID、假网络或占位服务冒充。ADR-013/014 的长期方向不等同于本轮完成范围。

## 协议契约

### 字段

在 `proto/protos/etcd/api/etcdserverpb/rpc.proto` 新增：

```protobuf
message RequestHeader {
  uint64 cluster_id = 1;
  uint64 member_id = 2;
  uint64 region_id = 3;
}
```

- ResponseHeader 的身份三元组 cluster_id=1、member_id=2、region_id=3 连续声明且与 RequestHeader 顺序一致；revision=4、raft_term=5 依次随后。响应字段编号重排是用户直接修订的 wire 不兼容切换，客户端必须使用同版生成代码。
- 该文件中每一个 `rpc` 声明的输入 message（含流式输入），第一个字段必须为 `RequestHeader header = 1;`。放在 message 的 option 之后、业务字段及 oneof/enum 声明之前；原业务字段编号统一加 1。WatchRequest 的 oneof 成员编号也加 1，但 enum 数值不变。
- 非 RPC 输入的辅助 message 不新增 header，例如 WatchCreateRequest、WatchCancelRequest、WatchProgressRequest、LeaseCheckpointRequest；RangeRequest、PutRequest 等因同时是 RPC 输入而在嵌套 Txn 中也具有 header。
- 身份字段为非可选标量：0 即未指定，显式 0 与缺省在 wire 上不可区分。RequestHeader 自身字段编号、辅助 message 以及服务名不变；不保留 header=100 兼容别名。
- 持续使用 proto/build.rs 的生成流程；不手工修改生成物。

### 当前运行语义

现有服务没有真实 Cluster/Member/Region 身份，现有响应 cluster_id/member_id/raft_term=0 本轮保持，region_id=0 表示无逻辑 Raft group 身份。不能把常数 1 当成已建立的 RaftGroup 身份，也不能回显请求里的 ID 充当执行身份。

- 缺失 header 或三字段全零的 header：保持现有请求行为；这只是当前无定向能力的接口契约，不是原生 etcd 客户端长期兼容承诺。
- Range/Txn 中任一身份字段非零：在执行业务前返回 `Unimplemented`，消息固定为 `explicit routing metadata is not supported`；不能忽略定向约束后执行。
- Txn 的整个请求树都遵守该规则，包括成功与失败分支中的 Range/Put/Delete/Txn 请求。校验在 Service 协议边界完成，优先于业务转换；使用迭代遍历避免新添递归栈风险。MVCC、Peer、Router 不重复校验 proto 元数据。
- 未实现 RPC 维持现有 Unimplemented 行为、消息和校验优先级，不新增 trivial 的 unimplemented 测试。
- 普通 KV 语义、revision、Range 校验、错误码以及关闭语义均保持。

## NodeStorage 契约

私有模块 `server/src/node.rs`（`mod node;`），类型 `pub(crate) NodeStorage`。

- NodeStorage::new() 构造内部 Router；所有 Peer 的生命周期由 Router 承载，NodeStorage 不直接持有或管理 Peer。
- NodeStorage 持有 Router 与全局共享数据；Router 不删除、不重命名，也不暴露成与 NodeStorage 并列的 Service 入口。
- `txn(TxnCommand) -> Result<TxnOutcome, PeerError>`、`range(RangeCommand) -> Result<RangeOutcome, PeerError>` 通过 Router 执行；Node→Peer、Peer↔Peer 的通信一律由 Router 转发。
- `begin_shutdown()`、`shutdown() -> Result<(), PeerError>` 由 NodeStorage 委托 Router 对其承载的 Peer 执行；生命周期职责属于 Router。
- Server 持有 Arc<NodeStorage>，其取消保护及正常关闭均走 NodeStorage。
- KvStore::new 接收 Arc<NodeStorage>，不接触 Router/Peer；协议错误转换继续使用现有 PeerError 语义。
- ServerConfig 的公开形状、Server::bind、local_addr、serve 接口不变。
- Watch/Lease/Maintenance 目前没有存储实现，保留原状，不为了表示未来共享关系添加未使用的 Arc 字段。实际实现这些业务时必须从同一 NodeStorage 获取共享能力。
- 不搬动 MVCC 发布根，不修改 Peer 并发/错误/所有权语义，不增加常驻任务、消息队列、trait 框架或全局资源容器。

## 静态配置契约

- 启动二进制只读取进程工作目录下固定相对路径 `server/config/config.toml`。
- 唯一字段 `listen_address: SocketAddr`，使用 serde derive Deserialize 与 deny_unknown_fields，TOML 反序列化直接得到合法 SocketAddr，再构造既有 ServerConfig。
- 必填，无默认值、环境变量覆盖、路径参数、热加载。文件缺失/无法读取、格式错误、未知或重复字段、缺失字段、非法 IP/端口必须非零退出，且在 bind 前失败。
- 不再解析命令行配置。任意额外参数明确非零拒绝，避免旧 `--listen-address` 被静默忽略；不是重新实现 CLI 框架。
- workspace 添加 serde 1（derive）与 toml 0.9.8 系列依赖；移除仅 server 使用的 clap。Cargo.lock 由主代理统一构建时更新，不并发生成。
- 配置类型及读取 helper 位于 `server/src/bin/server.rs`；只有二进制读文件，库 API 保持独立。
- 仓库内配置示例位于 `server/config/config.toml`，内容为 `listen_address = "127.0.0.1:2379"`。这是可直接启动的示例，不是解析器 fallback。

## 文件与依赖边界

- 协议适配执行者：`server/src/service/kv.rs`（含 `crate::node::NodeStorage` 导入行）、`server/tests/server.rs`、`rpc.proto` 的 RequestHeader 过时 presence 注释修正。
- 模块改名执行者：`server/src/node_storage.rs` → `server/src/node.rs`、`server/src/lib.rs`、`server/src/server.rs`；不改类型名与任何行为，不触碰 service/**。
- 配置执行者：`server/src/bin/server.rs`、根 `config.toml` → `server/config/config.toml`、`server/tests/config.rs`。
- 主代理：规格、计划、契约、Stage/ADR/验收文档、Cargo.lock、统一格式化与最终审阅。无执行者拥有 spec/contract 编辑权。

## 代码风格与已有模式

Rust edition 2024，沿用 thiserror、Result、Arc 和当前同步 Peer 调用；不新增抽象层来掩盖错误。参考现有调用：

```rust
pub(crate) fn range(&self, command: RangeCommand) -> Result<RangeOutcome, PeerError> {
    self.router.range(command)
}
```

测试函数采用 `test_<场景>_<行为>`，测试外部行为而不是 getter、源码文本或 unimplemented 本身。

## 验收与命令

并行编辑期间所有 agent 禁止构建、lint、格式化和测试。主代理在落盘后统一执行：

```sh
cargo fmt --all -- --check
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo build --workspace --all-targets
```

- proto 目录不放置测试，不把原六个 wire 测试搬到其他目录凑数。编译通过正式 build.rs 生成协议；Main 逐项核对 41 个 RPC 请求的首字段及编号。只在现有 server/tests/server.rs 的真实 RPC 行为测试中增加固定 field-1 请求解码/拒绝场景，确保真实消费者遵守新字段编号。
- 现有 KV、Range、Txn、取消和 Unimplemented 回归必须通过。
- 真实 TCP 请求验证非零身份被拒且没有副作用，含 Txn 未执行分支内的定向字段；无 header 或全零 header 请求仍能读写，响应 region_id 为 0。
- 配置测试在独立临时目录启动真实 server 二进制，不改变测试进程工作目录；拒绝场景断言非零退出码、诊断类别与未进入监听；正向场景断言真实监听在所配置地址且可建立 TCP 连接。有界等待仅作挂起保护，不以退出耗时作为通过条件。
- 主代理额外启动真实二进制，观察 server/config/config.toml 的监听地址、TCP 可连接、SIGINT 正常退出；启动前错误场景不得绑定监听端口。
- 校验所有权：Server/KvStore 不直接调用 Router；Router 仍存在并由 NodeStorage 使用；Peer 与 MVCC 的行为未变。

## 官方来源

- TOML 0.9.8 from_str：https://docs.rs/toml/0.9.8/toml/fn.from_str.html
- Serde deny_unknown_fields：https://serde.rs/container-attrs.html#deny_unknown_fields
- Protobuf presence：https://protobuf.dev/programming-guides/field_presence/

## 完成状态口径

完成本规格后，ADR-015 可标记已实现；ADR-013/014 标明“本轮接口/装配范围已实现，分布式及共享设施方向尚未实现”。Stage 004 不封版，不声称完成整个 OpenRaft 接入。已封版 Stage 002/003 文档不改；最新启动与行为证据写在本轮 verify 文档。
