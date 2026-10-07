# 架构总览：分层与依赖方向

**来源**：提升自 Stage 002 `MODULE-LAYOUT-DESIGN.md`、Stage 005 冻结契约
**最后核实**：2026-10-07（node 拆出 global_ctx、bootstrap、router 内部子模块，保持模块根出口和运行行为；单元测试按源文件路径镜像组织）

## 定位

- 当前为原型开发：不做故障注入、系统关闭检测、分布式正确性检测等，待对外接口稳定后再实现。
- 唯一上层应用：Kubernetes v1.35.5。
- 协议与行为对标 etcd v3.6.5，实现范围以 Kubernetes 实际使用的 API 子集为准。
- 不以覆盖 etcd 全部通用能力为目标；未进入子集的能力不创建空模块、不预设结构。

## 分层

```text
service        tonic/proto 适配层：协议级校验、proto ↔ Command 转换、错误映射为 tonic::Status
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

`config` 与 `server` 为横向模块：config 只做 Serde schema 解析（`deny_unknown_fields`）；server 承载网络资源与 gRPC 服务（reserve 只预留不 listen，serve 才监听）。进程启动编排（固定描述 → 端口预留 → 存储启动 → Server 组装）位于 crate 根普通函数 `start`。

## 调用方向与模块依赖

业务调用主链为 `service → node（内部 Router）→ peer → raft → mvcc`，不是完整的 Rust import 白名单；Router 不再构成独立顶层封装边界。

- `command` 定义协议无关领域契约，service/node（含内部 Router）/peer/raft/mvcc 可使用它的公开类型。
- service 经 node 执行请求，并消费 peer 的公开错误类型；不直连 MVCC reader。
- peer 持有 raft 的 `RaftGroup`，从组句柄取得 Raft 与同源 ViewReader；独立 `start` 从 ctx 读 store_id 完成单 voter 初始化与就绪等待。Peer 从 ctx 读本 Region 描述/admission_permits，按后者自建运行 Semaphore，不反向调用节点装配或路由。
- raft 使用 mvcc 的 `MvccStateMachine`、`MvccView`；mvcc 不感知 openraft、raft_term 或 proto/tonic。
- 装配白名单：crate 根 start → config/node/server；server → node/service；node → config/peer/raft/command；raft → mvcc/command。白名单只允许通过对外出口装配资源，不开放内部实现。

顶层业务模块通过模块根声明或 re-export 明确对外出口；内部子模块由所属模块管理。跨顶层模块不得通过内部路径访问实现，`pub(crate)` 本身不等于批准为对外 API。完整依赖许可见[模块边界](module-boundaries.md)。

## 文件布局约定
- 采用 `模块名.rs + 模块名/`，不使用 `mod.rs`。
- `lib.rs` 声明顶层模块并导出 crate 真实外部入口（当前为 `Config`、`CONFIG_FILE`、`ConfigLoadError`、`start`、`StartupError`、`BootstrapError`、`RaftStartError`、`Server`）；顶层模块对 crate 内的能力默认使用 `pub(crate)`。
- `node.rs` 保留 `NodeStorage` 和对外出口；`node/global_ctx.rs` 保存共享上下文与描述校验，`node/bootstrap.rs` 保存启动编排，`node/router.rs` 保存内部注册和派发。外部经 node 根使用上下文类型与启动入口，不访问内部子模块；Router 不导出。
- 单元测试文件不在 src：位于 `server/tests/unit/` 并镜像 src 相对路径，源文件尾以 `#[cfg(test)] #[path] mod tests;` 引用；规则细节见[测试规范](../conventions/testing.md)的位置与布局小节。
- 尚未实现的领域不创建空业务模块；进入对应 Stage 时再追加文件。

## MVCC 核心不变量

- 每个写事务最多产生一个 keyspace change；revision 使用 `i64`，与 keyspace change 一一对应。
- `State`/`KeyIndex` 完全隐藏在 `mvcc/` 内部；模块根导出 `MvccStateMachine`（独占 writer）、`MvccView`（不可变读取视图）。
- MVCC 无发布职责；raft 层在 apply 批次末无条件经 ArcSwap 发布包含 MVCC 视图、last-applied 与 membership 的完整 `AppliedView`，发布先于 apply 返回。
- revision 仅随 keyspace change 推进；Blank、Membership 或未修改 keyspace 的 Txn 仍需发布应用进度，不能把完整视图发布条件绑定到 revision 变化。

## 当前实现边界

- 单节点、单 voter 的 Multiple-Raft 骨架已可用：唯一 `StoreMeta`（cluster/store 身份 + Region 描述）与唯一 `Config` 一起经 `Arc<GlobalCtx>` 共享；crate 根 `start` 建立生产固定 Region 1（范围 [/registry/, /registry0)）后按"预留端口 → bootstrap → Server 组装"编排。`node::bootstrap` 一次准备节点级共享资源，再为每个已描述 Region 提交独立启动 task（提交前记录固定 10 秒 deadline），task 内显式执行 `create_peer`（`raft::create_raft` 返回 RaftGroup → `Peer::new`，只构造）→ 独立 `Peer::start`（初始化并等待就绪）→ `add_peer` 登记；创建与启动共用原组 deadline，全部组成功才返回。首个失败/超时请求取消其余 task 后立即返回。测试可用同一管理 API 装配多个不重叠组，不开放生产多组配置。
- 各组共享 DB 与 GlobalCtx，不共享 MVCC writer、revision 与 admission permit；revision 按组独立，不能跨组比较。Raft log store 落 RocksDB，MVCC 是内存状态。
- 启动装配中的目录、DB、Raft 等运行操作失败直接返回错误，已创建资源随句柄释放；进程退出只停 gRPC 服务，节点资源靠句柄 drop 回收，不做收束等待。描述与登记的不变量破坏（重复/非法/重叠描述、重复登记）与 `create_peer` 收到未描述 Region 均按[系统不变量](invariants.md) fail-fast；`Config::load`/`start` 返回薄包装具名错误（`ConfigLoadError`/`StartupError`，下层为 `BootstrapError`/`RaftStartError`），按实际可达底层类型保留来源，同源 I/O 不拆阶段变体，CLI 启动失败立即终止并输出 source 链。
- 请求由自研原生客户端显式指定非零 Region；请求头纯转换，Region 缺失/0/未注册统一精确匹配失败 → `Unavailable`，cluster/member 与嵌套操作头未读即忽略。Peer 在 admission 前守住所属有限区间：点查要求 start <= key < end，区间要求完整包含，越界拒绝 → `FailedPrecondition`、不裁剪、不转发、不推进 revision。这里描述当前行为，不扩大长期兼容性承诺。
- fresh-start 前提不变：启动前数据目录须不存在或为空，由操作者保证；无快照恢复和重启恢复语义，旧目录启动不支持且不承诺友好失败形态。日志落盘不等于已实现 MVCC 持久恢复。
- 显式未覆盖：多节点 Raft RPC、日志复制与选举故障处理、成员变更、多 Region 调度、性能优化；Compact、Watch、LeaseGrant、Status 的业务实现。目标调用面与转换器不代表 RPC 已可用，详见 [API 子集及实现状态](api-subset.md)。
