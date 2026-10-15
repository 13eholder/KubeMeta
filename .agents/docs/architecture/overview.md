# 架构总览：分层与依赖方向

**最后核实**：2026-10-17

## 定位

- 当前为原型开发：不做故障注入、系统关闭检测、分布式正确性检测，待对外接口稳定后再实现。
- 唯一上层应用：Kubernetes v1.35.5。
- 协议与行为对标 etcd v3.6.5，实现范围以 Kubernetes 实际使用的 API 子集为准（见 [API 子集](api-subset.md)）。
- 未进入子集的能力不创建空模块、不预设结构；进入对应开发轮次时再追加文件。

## 分层

```text
service        tonic/proto 适配层：wire 解码与 proto ↔ Command 转换、业务错误编码进 ResponseHeader.error（gRPC OK）
  │
node           节点装配层：NodeStorage 持共享 GlobalCtx/SharedStorage/Router，空构造后经 create_peer → Peer::start → add_peer 分步装配
  │
node::router   节点内部派发：HashMap<region_id, PeerState> 注册表，精确匹配 region_id
  │
peer           Region 执行句柄（可 Clone）：范围门禁、admission permit、写提案转交、屏障后同步扫描
  │
raft           共识层：openraft TypeConfig（D=RaftCommand, R=RaftOutcome）、log_store、state_machine
  │
mvcc           确定性内存状态机：MvccStateMachine（唯一 writer）/ MvccView（不可变读取视图）
  │
command        贯穿各层的领域契约：RaftCommand/RaftOutcome、TxnCommand/RangeCommand、TxnResult
```

`config` 与 `server` 为横向模块：config 只做 Serde schema 解析（`deny_unknown_fields`），client 监听地址、通告 URL 与 Scheduler 端点相互独立；server 持有已 bind 未 listen 的 client socket，驱动 gRPC 服务并监督心跳。`scheduler` 模块承载 Scheduler 控制面与心跳 RPC（tonic 客户端、类型化远端失败、单次 RPC deadline 与预算内重试、协议无关心跳输入 DTO），只依赖 proto/tonic 与自有类型。进程启动编排（Scheduler 发现与动态身份 → client 端点 bind → 存储启动 → 组装 Server → 首次心跳 ACK 后 listen）位于顶层 `bootstrap` 模块，crate 根只 re-export `start`。

独立 crate `scheduler` 是单节点元数据服务（与上述 server 内 `scheduler` 模块不同名不同物），顶层模块为 `config`（RawConfig/Config/CanonicalUrl）、`model`（ID newtype 与领域记录）、`error`（Url/Config/ConfigLoad/MetaStore/CorruptState/Startup/Serve/Request/Operation 错误与 FatalState）、`meta_store`（`meta` CF 硬状态布局与同步提交）、`metadata`（硬状态提交/发布与软状态查询的唯一协调者）、`allocator`（统一 ID 序列）、`service`（tonic 适配）、`server`（TcpSocket 两阶段与 tonic Server）。crate 根只导出 `Config`、`CONFIG_FILE`、`ConfigError`、`ConfigLoadError`、`UrlError`、`StartupError`、`ServeError`、`Server`、`start`。调用链为 `service → metadata → meta_store → kubemeta_rocksdb::Db` 与 `service → allocator → metadata`；锁序 `Allocator.state → Metadata.commit → Metadata.published`。

## 调用方向与模块依赖

业务调用主链为 `service → node（内部 Router）→ peer → raft → mvcc`；完整依赖白名单见[模块边界](module-boundaries.md)。

- `command` 定义协议无关领域契约，service/node（含内部 Router）/peer/raft/mvcc 可使用它的公开类型。
- service 经 node 执行请求，并消费 peer 的公开错误类型；不直连 MVCC reader。
- peer 持有 raft 的 `RaftGroup`，从组句柄取得 Raft 与同源 ViewReader；`start` 以 Scheduler 分配的 peer_id 作为 OpenRaft NodeId 初始化唯一 voter 并等待就绪（Region 描述、Peer 与 Raft metrics 的 peer_id 在构造、start 成功与登记前三方核对，错配 fail-fast）。Peer 从 ctx 读本 Region 描述/admission_permits，按后者自建运行 Semaphore，不反向调用节点装配或路由。
- raft 使用 mvcc 的 `MvccStateMachine`、`MvccView`；mvcc 不感知 openraft、raft_term 或 proto/tonic。
- 网络方向单向：`bootstrap` 与 `server` 可依赖 `scheduler` 模块；node/peer/raft 不依赖任何网络客户端。心跳状态经 node 根导出的只读 `HeartbeatSnapshot` 采集，由 server 显式转换为 scheduler 模块的 DTO；StoreHeartbeat 的容量类数据不穿透 Peer/Raft。

顶层业务模块通过模块根声明或 re-export 明确对外出口；内部子模块由所属模块管理。跨顶层模块不得通过内部路径访问实现，`pub(crate)` 只表示 Rust 可见范围，不自动授予对外 API 身份。

## 文件布局约定

- 采用 `模块名.rs + 模块名/`，不使用 `mod.rs`。
- `lib.rs` 声明顶层模块并导出 crate 对外入口（`Config`、`CONFIG_FILE`、`ConfigLoadError`、`start`、`BootstrapError`、`RaftStartError`、`Server`）；顶层模块对 crate 内的能力默认使用 `pub(crate)`。
- `node.rs` 保留 `NodeStorage` 和对外出口（含只读 `HeartbeatSnapshot`）；`node/global_ctx.rs` 保存共享上下文与描述校验，`node/router.rs` 保存内部注册和派发。外部经 node 根使用上下文类型，不访问内部子模块；Router 不导出。
- 启动编排独立为顶层 `bootstrap` 模块：`bootstrap.rs` 保存总体顺序与唯一 `BootstrapError`（含 `Network`/`Scheduler` 类变体），`bootstrap/node.rs` 保存目录、共享存储与并发 Region 启动协调，`bootstrap/region.rs` 保存单 Region 的 create → start → add。
- `scheduler.rs` 是网络客户端模块：Scheduler 控制面 unary 与心跳双向流的 tonic 封装、类型化远端失败、单次 RPC deadline 与预算内重试、协议无关心跳输入 DTO；不依赖 node/peer/raft。
- 单元测试文件不在 src，位于 `server/tests/unit/` 并镜像 src 相对路径；规则见[测试规范](../conventions/testing.md)。

## 运行形态

- 单节点、单 voter 的 Multiple-Raft 骨架：唯一 `StoreMeta`（cluster/store 身份 + Region 描述）与唯一 `Config` 经 `Arc<GlobalCtx>` 共享；各组共享 DB 与 GlobalCtx，不共享 MVCC writer 与 admission permit；业务 revision 由 Scheduler TSO 全局发号（号码可以稀疏，跨 Region 共享同一序列），Region 水位 F 与 MVCC 视图按组独立。Raft log store 落 RocksDB，MVCC 是内存状态。
- 生产装配只有 Scheduler 一种形态（以[系统不变量](invariants.md)为准）：cluster_id 取自 Scheduler 的 GetMembers，store_id、region_id 与 peer_id 由统一 Allocator 分配，Region 范围固定 `[/registry/, /registry0)`、epoch `(1,1)`，单 Store、单 voter；启动分两阶段（先 bind 不 listen → 首次 RegionHeartbeat ACK 后 listen），peer_url 只登记不监听。固定元数据的显式装配只用于 crate 内单元测试。启动流程与请求路径见[请求生命周期](request-flow.md)。
- fresh-start 前提：启动前数据目录须不存在或为空，由操作者保证；每次部署由冷启动入口创建新集群会话（新的非零 cluster_id 与专用目录），旧客户端不能透明绑定新集群；无快照恢复和重启恢复语义，非空目录启动不支持，失败形态未定义（见[系统不变量](invariants.md)受信部署前提）。
- 请求由自研客户端显式指定非零 Region；Region 缺失/0/未注册 → `RegionNotFound`，越界 key → `KeyOutOfRegion`，均为 `ResponseHeader.error` 类型化信封、gRPC 返回 OK。Peer 在 admission 前守住所属有限区间：点查要求 start <= key < end，区间要求完整包含；拒绝时不裁剪、不转发、不推进 revision。
- 显式未覆盖：多节点 Raft RPC 与 Peer transport（peer_url 仅登记）、日志复制与选举故障处理、成员变更、多 Region 调度、性能优化；Compact、Watch、LeaseGrant、Status 的业务实现，详见 [API 子集](api-subset.md)。
- Scheduler 是可独立运行的单节点元数据进程：`start` 只按地址族 bind TcpSocket（bind 失败不创建 data_dir/DB；成功后依次 Metadata::open 三元组、Allocator::new、TsoAllocator::new、Scheduler 构造，尚未 listen），`serve` 才 listen(1024) 并注册真实 SchedulerServer；收束按 Fatal → tonic Serve 失败 → 外部 shutdown 优先级返回。硬状态（cluster/allocator/Store/Bootstrap/TSO 上界）经共享 RocksDB `meta` CF 同步落盘后才发布内存；软状态（心跳统计/Region runtime）重启清空。12 个元数据 RPC 与 Tso 双向流已实现：全局 revision 发号先落盘上界再应答，正常重开从上界继续。Server 数据面经该 Scheduler 完成动态身份装配并持有 TSO 窄句柄取号，Go Client 经 Scheduler 发现路由到 Store；装配形态见[系统不变量](invariants.md)受信部署前提。
