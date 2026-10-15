# ADR-051：共享基础 crates 与 Server Bootstrap

## 状态

已接受。2026-10-15 用户逐项批准本 ADR 与配套 Spec；源码实施仍须遵循 Stage 011 的 READY Task Contract。

## 日期

2026-10-15

## 上下文

当前根 `proto/` 同时保存语言无关 protobuf 源、Rust `build.rs` 和 Rust 导出 crate；Go 生成脚本也从 `proto/protos/` 读取。这让 schema 所有权与某一种语言的生成机制混在同一目录。

当前 Server 的 RocksDB 封装同时持有通用机制与 Server 专属 schema：DB 打开、压缩配置、同步 WriteOptions、点查和迭代属于可复用机制；`meta`／`log` Column Family、Region key 编码与 Raft LogStore 属于 Server 业务。Stage 011 的 Scheduler `MetaStore` 同样需要同步 RocksDB 机制，但不应复制一份封装，也不应把 Scheduler key layout 放进通用库。

Scheduler 设计（ADR-050）要求 Store 最终通告 `client_url` 与 `peer_url` 两类 URL，但真实 Raft transport 尚无已接受合同。当前 Server 只有单个 socket，`server::reserve` 先 bind、`Server::serve` 再 listen；根 `StartupError` 只包裹网络 `io::Error` 和 `node::BootstrapError`。目标是让构造器保持纯净，把 I/O、持久资源、并发启动、超时和取消集中在 bootstrap 编排中：本 ADR 只落地 client 端点，peer 端点（配置、第二个 listener、双服务生命周期）随真实 transport 合同由后续 ADR 冻结，同时守住 fresh-start 与“Peer 就绪后登记”不变量。

## 决定

### D1：schema 与 Rust 生成 crate 分离

目标布局：

```text
protos/                         唯一 protobuf schema 源
  kubemeta/
  etcd/
  gogoproto/
crates/
  kubemeta-proto/               Rust tonic/prost 生成与导出
  kubemeta-rocksdb/             同步 RocksDB 机制
server/
scheduler/
```

- `protos/` 不含 Cargo manifest、Rust `build.rs`、Rust `src` 或生成物；来源／许可材料若存在仍与 schema 一起保留。
- Rust package 名为 `kubemeta-proto`，crate 名为 `kubemeta_proto`，导出 `kubemeta_proto::kubemeta`。
- `crates/kubemeta-proto/build.rs` 以 `CARGO_MANIFEST_DIR/../../protos` 为唯一输入根，只编译 Rust 生产路径实际消费的 `kubemeta/*.proto`。
- `client/go/generate.sh` 改从仓库根 `protos/` 读取 native 与 etcd 派生源。
- 不保留旧 `proto` crate、dependency alias、re-export 或双生成入口；所有 Rust 消费者一次迁移到新 crate 名。
- ADR-001 保留历史，不原地改写；本 ADR只取代其“schema 与 Rust crate 位于同一 `proto/` 目录”的位置决定，不改变“共享生成 crate、构建期生成、不提交 Rust 生成物”的核心决定。

### D2：共享 RocksDB crate 只拥有机制

`kubemeta_rocksdb::Db` 只负责：

- 按调用方给出的固定具名 CF 列表打开数据库；调用方负责只传具名 CF，RocksDB 内建 default CF 仅为引擎内部结构；
- 引擎 default CF 与调用方声明的全部具名 CF 均显式禁用压缩；
- 持有固定 `sync=true` 的 WriteOptions；
- 同步原子 WriteBatch；
- pinned get 与同步迭代。

它不拥有：

- `meta`／`log` 或 Scheduler key 名称；
- Region、Raft、Allocator、Store、Bootstrap 编码；
- bincode/prost 业务 schema；
- CAS、事务条件、后台任务、`spawn_blocking`；
- 可替换存储 trait。

Server 继续以 `SharedStorage` 和 `RaftLogStore` 拥有 Raft CF 与 key layout。Scheduler 继续以私有 `MetaStore` 和具名 `meta` CF 拥有硬状态 key、编码、提交顺序和 poison 语义；其底层改为 `Arc<kubemeta_rocksdb::Db>`。

### D3：Column Family 缺失是内部不变量破坏

`Db::open` 对真实引擎 I/O 返回 `Result`，并为调用方给出的固定具名 CF 开启 `create_missing_column_families(true)`；共享 crate 不重复校验这组编译期常量。打开成功后，`Db::column_family(&'static str)` 找不到名称时直接 panic，不返回可恢复错误。

理由：CF 名称只来自业务模块的编译期常量和已核验装配，不是外部请求；default 是 RocksDB 引擎内部实现，不承载业务数据。句柄缺失表示代码声明、DB schema 与调用路径不一致。把它作为普通错误向上传播会允许实例在 schema 已损坏时继续运行。

### D4：Server 启动统一归 `bootstrap` 模块

不新增 `startup.rs`、`Startup`、`BootstrapPlan`、`NodeStartError` 或 `RegionStartError`。目标布局：

```text
server/src/bootstrap.rs          总体顺序与唯一 BootstrapError
server/src/bootstrap/node.rs     目录、共享存储、Node 装配与多 Region 协调
server/src/bootstrap/region.rs   单 Region create → start → add
```

- `server::start(config)` 的实现移入 `bootstrap::start`，crate 根只 re-export。
- 删除只做一层包装的 `StartupError`；扩充并移动现有 `BootstrapError`，统一承载 client/peer bind、目录、RocksDB、Region 启动和超时错误。
- `ConfigLoadError` 保持独立，因为配置读取／解析发生在 bootstrap 之前，调用方需区分输入错误与资源启动失败。
- `NodeStorage::new`、`Peer::new`、`KvStore::new`、`Server::new` 保持纯构造：不执行 I/O、不 spawn、不 await、不等待 readiness。

### D5：Client 端点配置与监听；Peer 端点延后

`NetworkConfig` 以两个字段替换现有 `listen_address`：

- `client_listen_address`：本机数据面监听地址；
- `client_url`：通告给客户端／Scheduler 的数据面 URL。

listen address 不从 URL 推导；NAT、容器网络和反向代理允许两者不同。

`peer_listen_address`／`peer_url` 与第二个 listener 不在本 ADR 落地：Peer transport 没有已接受合同前，配置里不存在无法绑定的字段，也不产生“只校验、不绑定”的中间态。后续 transport ADR 引入 peer 端点时，沿用本 ADR 既定约束——先于任何持久状态 bind、与 client listen address 互异、双服务共同生死。

bootstrap 对 client 端点使用一次 `TcpListener::bind`，同时完成 bind/listen。bind 成功后才允许创建 data/snap 目录、打开 RocksDB 或初始化 Raft；bind 失败不留下半成品 Server 或非空数据目录。

不新增 `BoundListeners` 等网络资源包装类型：

1. “bind 失败自动释放”由 Rust 所有权与 `?` 免费提供，不需要类型表达；
2. 实际监听地址随时经 `TcpListener::local_addr()` 查询，不需要在 bind 时快照；
3. 角色区分由 `Server::new(client_listener, …)` 的命名参数承担，其唯一调用点在 bootstrap 内；
4. etcd embed 同样直接在 `Etcd` 上持有 peer/client listener 字段，无包装类型。

### D6：持久化前先监听，但不宣称服务已 ready

顺序固定为：

```text
配置／本地身份读取与纯描述构造
→ bind+listen client
→ 创建目录／打开 DB
→ NodeStorage 纯构造
→ 各 Region create_peer → Peer::start → add_peer
→ Server 纯构造
→ serve 驱动 client 数据面服务
```

先 bind 的一般理由是 fail-fast：端口占用是最廉价、最易配错的资源，应先于一切昂贵或带副作用的初始化完成验证。etcd `StartEtcd` 同样先 bind peer/client listener，再由 `etcdserver.NewServer` 创建数据目录、WAL 与 backend，最后才 servePeers/serveClients——而 etcd 支持非空目录恢复，说明该顺序不依赖 fresh-start 前提。对本项目还有一层额外理由：当前 Store 不支持非空数据目录恢复；若在 DB/Raft 初始化之后才发现端口冲突，会留下不能按现行合同重启的目录。未来引入 peer listener 时遵循同一顺序。

该顺序改变旧行为：bootstrap 尚未完成时 TCP 握手可能进入内核 backlog，但 RPC 不会被消费；bootstrap 失败时 listener drop，连接关闭。旧 `test_start_before_serve` 对 `ConnectionRefused` 的断言不再是合同，应删除而非重写成新的 wiring 断言。端口冲突不创建 data/snap 目录的验收必须保留。

### D7：不发布假 Peer 能力；双服务约束随 transport 生效

- Client listener 只注册原生数据面服务。
- 在真实 Peer handler 和协议合同落地前，不引入 peer 端点配置、不绑定空 peer 端口、不注册 no-op 服务、不向 Scheduler `PutStore` 假 `peer_url`。
- peer 端点引入时的既定约束：peer listener 只注册真实 Raft transport 服务；任一服务循环失败都触发整个 Store 关闭，并等待另一个循环退出；不支持只剩 Client 或只剩 Peer 的降级状态。
- Store 身份文件、Scheduler 发现、PutStore 与双服务 readiness 的完整顺序仍由后续 Server 身份／启动阶段冻结；本 ADR 只规定其硬前提：两个 endpoint 已绑定、两个真实 handler 可构造后，才允许发布双 URL。

### D8：新类型预算

只增加具有不可替代不变量的类型：

| 类型 | 决定 | 必要性 |
|---|---|---|
| `kubemeta_rocksdb::Db` | 增加 | 使原始 DB 与 sync=true 写策略不可分离，禁止调用方绕过持久写入口 |
| `BoundListeners`／`BoundEndpoint` | 不增加 | 所有权与 `?` 已提供失败释放，`local_addr()` 随时可查，`Server::new` 命名参数承担角色区分 |
| `ColumnFamilySpec` | 不增加 | 全部 CF 使用同一无压缩选项，名称切片足够 |
| `Startup`／Builder／DI 容器 | 不增加 | 只有一条生产装配路径，普通函数更清楚 |
| `StartupError`／NodeStartError／RegionStartError | 不增加 | 单一 BootstrapError 能保留实际来源 |
| `DbError` | 不增加 | 可直接保留 rust_rocksdb::Error；CF 缺失 fail-fast |
| 通用 MetaStore trait | 不增加 | 当前只有一个真实 RocksDB 机制 |

## 考虑的替代方案

### 继续使用根 `proto/`

拒绝。schema 与 Rust 生成职责继续耦合，Go/Rust 入口路径语义不清。

### 将当前 Server RocksDb 原样移入共享 crate

拒绝。会把 `meta`／`log` CF 和 Raft schema 错误提升为全局基础库，并把 Server 与 Scheduler 各自的具名业务 schema 耦合在一起。

### Column Family 缺失返回 Result

拒绝。固定 schema 缺失是内部装配错误，不是请求可恢复失败；继续运行会掩盖损坏。

### DB/Raft 初始化后再绑定端口

拒绝。端口冲突会留下非空 Store 数据目录，而现行系统不支持恢复该目录。

### 保留 Bind／Listen 两阶段

拒绝。使用 `TcpListener::bind` 一次完成；不继续维护 `TcpSocket` 预留后延迟 listen 的特殊生命周期。

### 试绑端口后释放，serve 时重新绑定

拒绝。释放与重绑之间存在 TOCTOU 窗口：端口可能在 bootstrap 期间被其他进程占用，最终在 serve 时才失败且数据目录已建，“端口冲突无目录副作用”的验收不再成立。

### `BoundListeners` 包装类型

拒绝。其声称的“原子成功、失败释放、端口 0 实际地址”均由 Rust 所有权和 `TcpListener::local_addr()` 免费提供；防角色互换由 `Server::new` 命名参数承担。多一个类型只多一层概念，不守任何额外非法状态。

### 单 Listener 同时承载 Client 和 Peer 服务

拒绝。两个 URL 和流量角色已经独立，未来 TLS、认证、访问面和故障诊断也不同。

## 后果

- workspace、Rust import、Go 生成脚本和活文档需要一次性路径迁移。
- Server 不再直接依赖 `rust-rocksdb`；Scheduler 通过私有 MetaStore 消费共享 Db。
- `Server::serve` 保持单 client 数据面服务；双服务共同生死与 peer listener 绑定顺序作为既定约束，随真实 Peer transport 合同生效。
- `start` 后、`serve` 前的 TCP 可连接行为变化，旧拒绝连接测试移除；端口冲突无磁盘副作用继续作为硬验收。
- ADR-050 的 MetaStore 字段、proto crate 路径和依赖图已在本 ADR 获接受后同步修订。

## 用户批准记录

2026-10-15 用户接受以下全部决定：

1. package/crate 名为 `kubemeta-proto`／`kubemeta_proto` 与 `kubemeta-rocksdb`／`kubemeta_rocksdb`。
2. 业务调用方显式使用具名 CF，不写 RocksDB default CF；共享 crate 不增加重复校验，以 descriptor 一次打开 default 与全部具名 CF并统一禁用压缩；`column_family` 缺失 panic，`write_sync` 是唯一共享写入口。
3. 删除 `StartupError`，仅保留扩充后的 `BootstrapError`。
4. client listener 在任何 Store 持久状态之前完成 bind/listen；启动期间 TCP 可能进入 backlog。
5. 不新增网络资源包装类型；bootstrap 以命名参数把 client listener 交给 `Server`，实际地址经 `local_addr()` 现取。
6. Peer transport 合同冻结前不引入 `peer_listen_address`／`peer_url` 配置、不绑定 peer listener、不发布 `peer_url`；双 bind 顺序与双服务共同生死随真实 transport 合同落地。