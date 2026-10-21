# 架构总览：分层与依赖方向

**最后核实**：2026-10-22

## 定位

- Beta Multiple-Raft 骨架；功能通过真实 Raft、RPC 与进程路径验收，部署与故障边界由[系统不变量](invariants.md)维护。
- 唯一上层应用：Kubernetes v1.35.5。
- 协议与行为对标 etcd v3.6.5，实现范围以 Kubernetes 实际使用的 API 子集为准（见 [API 子集](api-subset.md)）。
- 未进入子集的能力不创建空模块、不预设结构；进入对应开发轮次时再追加文件。

## 分层

```text
service        tonic/proto 适配层：wire 解码与 proto ↔ Command 转换、业务错误编码进 ResponseHeader.error（gRPC OK）
  │
context        节点静态上下文：NodeContext、StoreMeta、RegionMeta、PeerNode 与描述校验；发布后不可变
  │
node           节点资源与生命周期：持有共享存储、TaskSet 与 Router；start(plan) 创建并成形全部 Peer，stop 聚合收尾
  │
node::router   唯一 Peer 注册表：stage 发布复制视图，register 发布业务 ready，精确匹配 region_id
  │
tasks          节点级数据任务集合：纳管写/读队列驱动、写回执与读批次，支持完成流与稳定归零
  │
peer           Region 执行句柄（可 Clone）：范围门禁、admission permit、写提案转交、屏障后同步扫描、单组 start/stop
  │
raft           共识与复制层：OpenRaft组句柄窄能力、数据面网络、日志存储、逻辑快照与完整视图发布
  │
mvcc           确定性内存状态机：MvccStateMachine（唯一 writer）/ MvccView（不可变读取视图）
  │
command        贯穿各层的领域契约：RaftCommand/RaftOutcome、TxnCommand/RangeCommand、TxnResult
```

`config`、`server`与`bootstrap`为横向职责：config解析一次后进入NodeContext；server先bind双端点，run内装配、启动peer listener、监督心跳/client/数据任务并执行统一收尾；bootstrap只做控制面发现、资源构造与启动计划，不启动Peer、不操作Raft、不拥有停止流程。peer数据面与client业务面是独立端点，生命周期由Server::run统一监督。

server内的`scheduler`模块是控制面/TSO网络客户端；独立`scheduler` crate是元数据服务进程，拥有身份分配、持久元数据和路由运行态。硬状态提交与发布由服务端自身协调；数据节点通过RPC与窄句柄消费它，不共享其内部Metadata/Allocator。

## 调用方向与模块依赖

业务调用主链为 `service → node（内部 Router）→ peer → raft → mvcc`；完整依赖白名单见[模块边界](module-boundaries.md)。

- `command` 定义协议无关领域契约，service/node（含内部 Router）/peer/raft/mvcc 可使用它的公开类型；`context` 持有配置与不可变拓扑描述，不依赖运行时上层。
- service 经 node 执行请求，并消费 peer 的公开错误类型；不直连 MVCC reader。
- peer持有同源Raft/ViewReader的完整RaftGroup，守住范围与admission；`PeerStartMode` 仅作为 `Peer::start` 参数表达 Initialize/Join，完整身份/发布约束由[系统不变量](invariants.md)裁定。
- raft只经mvcc根消费确定性状态机、不可变视图和opaque快照出口；生产代码经RaftGroup窄能力使用OpenRaft，raw能力仅存在于测试编译入口；MVCC不感知Raft或网络协议。
- 控制面网络由scheduler客户端模块拥有；node/peer仅消费TSO窄句柄。raft的网络用于组复制，server经node复制入口提供peer入站适配；协议无关心跳经node根采集后由server转换，依赖权限只在[模块边界](module-boundaries.md)维护。

顶层业务模块通过模块根声明或 re-export 明确对外出口；内部子模块由所属模块管理。跨顶层模块不得通过内部路径访问实现，`pub(crate)` 只表示 Rust 可见范围，不自动授予对外 API 身份。

## 文件布局约定

- 采用 `模块名.rs + 模块名/`，不使用 `mod.rs`。
- `lib.rs`声明顶层模块并集中最小公共入口/错误出口；跨模块能力经所属模块根导出，Rust可见性与架构权限分开。
- `context.rs`保存NodeContext、StoreMeta、RegionMeta、PeerNode与描述校验；`tasks.rs`保存节点级TaskSet；`node.rs`保留NodeStorage与生命周期，`node/router.rs`保存唯一注册表和派发。Router不导出，心跳DTO归属peer。
- `bootstrap.rs`负责控制面发现与装配结果，`bootstrap/node.rs`负责目录、共享存储、NodeStorage构造与`region_has_state`启动计划；Server与NodeStorage的生命周期步骤见[请求生命周期](request-flow.md)。
- `scheduler.rs`封装控制面/TSO RPC及协议无关输入；服务端持久化协调在独立crate，二者职责独立。
- 单元测试文件不在 src，位于 `server/tests/unit/` 并镜像 src 相对路径；规则见[测试规范](../conventions/testing.md)。

## 运行形态

- 同一Region由多个Store副本承载。节点内共享DB与不可变上下文，各Raft组独立拥有MVCC writer、发布视图与admission；全局revision由Scheduler TSO发号，Region水位与版本视图按组维护。
- 冷启动通过Scheduler形成完整peer/Store地址映射；bootstrap依据`config.cluster.bootstrap`与`SharedStorage::region_has_state`构造Initialize/Join计划。NodeStorage.start先stage全部复制视图，再按Region顺序成形并register业务ready，client门禁在全部ready后开放。
- 日志与Raft元数据位于RocksDB，MVCC保持内存模型，逻辑快照提供运行中复制/追赶与恢复基线。同一Store保留data_dir/snap_dir时按持久日志/快照恢复身份与进度；节点重入和滚动升级不在能力范围，前提及错误边界见[系统不变量](invariants.md)。
- 业务请求经service适配为协议无关Command；路由、范围与参数拒绝使用类型化结果，合同由[API子集](api-subset.md)维护。
- Region边界与目标成员由冷启动确定；运行期没有在线扩缩容、分裂或Store重入入口。Watch/Lease/Compact等业务能力按API子集的当前支持面提供。
- Scheduler作为独立元数据进程维护集群身份、硬元数据与TSO上界，leader心跳维护路由运行态；其元数据恢复合同与Store业务状态冷启动分开。客户端经Scheduler发现后直接访问Store业务端点。
