# 架构总览：分层与依赖方向

**最后核实**：2026-12-10

## 定位

- Beta 单 Region 静态 3 节点 + Multiple-Raft 骨架；功能通过真实 Raft、RPC 与进程路径验收，部署与故障边界由[系统不变量](invariants.md)维护。
- 唯一上层应用：Kubernetes v1.35.5。
- 协议与行为对标 etcd v3.6.5，实现范围以 Kubernetes 实际使用的 API 子集为准（见 [API 子集](api-subset.md)）。
- 未进入子集的能力不创建空模块、不预设结构；进入对应开发轮次时再追加文件。

## 分层

业务领域表达、状态所有权、通信与生命周期按以下分层协作。

```text
service        tonic入口：获取真实上下文，service/kv完成业务wire编解码与错误信封拼装，经node执行
  │
context        节点静态上下文：NodeContext、StoreMeta、scheduler::Client 与 AddressBook；发布后不可变
  │
node           节点资源与Typestate生命周期（OpenedNode -> RunningNode -> shutdown）：持有共享存储、Router 与单后台心跳/健康循环
  │
node::router   唯一 Peer 注册表：stage 发布复制视图，register 发布业务 ready，精确匹配 region_id
  │
peer           Region 执行句柄（可 Clone）：范围门禁、Semaphore准入、TSO取号、Raft提案/屏障、心跳采集与单组 start/stop
  │
raft           共识与复制层：OpenRaft组句柄窄能力、AddressBook数据面网络、日志存储、逻辑快照与完整视图发布
  │
mvcc           确定性内存状态机：MvccStateMachine（唯一 writer）/ MvccView（不可变读取视图）
  │
command        零协议依赖的纯领域模型（KV、meta、StoreHeartbeat/RegionHeartbeat）与 ExecutionError
```

`config` 与 `server` 为横向职责：`config` 解析一次；`server` 拥有双 socket 预绑定、`OpenedNode -> RunningNode` 启动编排、原生 `TcpIncoming` 双服务托管与统一停机；具体顺序由[请求生命周期](request-flow.md)维护。peer 数据面与 client 业务面是独立端点。`storage` 与 `codec` 为底层共享机制：`storage` 封装共享 RocksDB 实例与具名 CF 同步读写，`codec` 提供无业务依赖的 bincode 序列化封装（供 `node` 本地元数据与 `raft` 日志存储使用）。

server 内 `scheduler` 客户端模块封装控制面协议转换、`Client`、`TsoStream` 与 `RegionHeartbeatSession`；独立 `scheduler` crate 拥有硬元数据、静态 N 节点协同首建与 TSO 发号。数据面通过共享 `scheduler::Client` 与 `AddressBook` 交互，不共享独立服务内部状态。

## 调用方向与模块依赖

业务调用主链为 `service → node（内部 Router）→ peer → raft → mvcc`；完整依赖白名单见[模块边界](module-boundaries.md)。

- `command` 仅拥有零协议依赖的纯领域模型（KV 命令/结果、meta 领域模型、`StoreHeartbeat`/`RegionHeartbeat`）与 `ExecutionError`，不依赖 `kubemeta-proto`、`openraft` 或其他业务模块。完整依赖限制由[模块边界](module-boundaries.md)维护。
- `service` 从上下文取得真实值，由 `service/kv` 完成业务 wire 纯编解码与类型化错误信封拼装后经 `NodeStorage` 执行，不消费 peer 错误定义。
- `peer` 持有同源 Raft/ViewReader 的 `RaftGroup`，守住范围、Semaphore 准入与 TSO 取号；OpenRaft 错误在 peer 归约为中立执行错误，身份与发布约束见[系统不变量](invariants.md)。
- `raft` 经 `mvcc` 根消费确定性状态机与不可变视图；MVCC 不感知 Raft 或网络协议。
- `Peer` 采集领域心跳与 metrics watch，`RunningNode` 的后台循环驱动 `StoreHeartbeat`、事件驱动 `RegionHeartbeat` 与健康检查；`Server` 监督后台循环与双 gRPC 服务，具体状态与时序见[请求生命周期](request-flow.md)。

顶层业务模块通过模块根声明或 re-export 明确对外出口；内部子模块由所属模块管理。跨顶层模块不得通过内部路径访问实现，`pub(crate)` 只表示 Rust 可见范围，不自动授予对外 API 身份。

## 文件布局约定

- 采用 `模块名.rs + 模块名/`，不使用 `mod.rs`。
- `lib.rs` 声明顶层模块并集中最小公共入口/错误出口；跨模块能力经所属模块根导出，Rust 可见性与架构权限分开。
- `context` 保存静态上下文；`node` 保存 `OpenedNode` / `RunningNode` / `NodeStorage`、共享资源准备与后台循环，内部 `router` 保存唯一注册表和派发；`server` 负责双 socket 绑定与 tonic 原生 `TcpIncoming` 服务托管。
- `scheduler` 模块保存控制面协议转换、`Client`、`TsoStream` 与 `RegionHeartbeatSession`；`command` 保存零协议依赖的纯领域模型与 `ExecutionError`；`storage` 与 `codec` 保存底层存储与 bincode 序列化共享机制。独立 Scheduler 服务的持久化协调与客户端职责分离。
- 单元测试文件不在 `src`，位于 `server/tests/unit/` 并镜像 `src` 相对路径；规则见[测试规范](../conventions/testing.md)。

## 运行形态

- 同一 Region 由多个 Store 副本承载（默认静态 3 节点）。节点内共享 DB 与不可变上下文，各 Raft 组独立拥有 MVCC writer、发布视图与 Semaphore 准入；全局 revision 由 Scheduler TSO 发号，Region 水位与版本视图按组维护。
- 冷启动由 Scheduler 凑齐 `bootstrap_peers` 个已登记 Store 后原子生成权威 `Region`，`peers[0]` 执行一次 `raft.initialize(all_peers)`，其余副本通过 `Raft::new` 等待复制成形；同一 Store 重启复用持久身份与本地快照/日志；启动与业务开门时序由[请求生命周期](request-flow.md)维护。
- 日志与 Raft 元数据位于 RocksDB，MVCC 保持单一 `PrefixBackend` 内存模型，快照与日志恢复完整业务视图；同步 DB、目录和快照编解码经受控阻塞执行段，不在 runtime worker 执行；部署前提和错误边界见[系统不变量](invariants.md)。
- 业务请求经 `service` 适配为协议无关 Command；路由、范围与参数拒绝使用类型化结果，合同由[API 子集](api-subset.md)维护。
- Region 边界与静态成员由首次启动确定；运行期没有在线 Region 分裂/合并或成员变更。Watch/Lease/Compact 等业务能力按 API 子集的当前支持面提供。
- Scheduler 作为独立元数据进程维护集群身份、硬元数据、协同首建拓扑与 TSO 上界，leader 心跳维护路由运行态；其元数据恢复合同与 Store 业务状态冷启动分开。客户端经 Scheduler 发现后直接访问 Store 业务端点。
