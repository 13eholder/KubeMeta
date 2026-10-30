# 架构总览：分层与依赖方向

**最后核实**：2026-10-30

## 定位

- Beta Multiple-Raft 骨架；功能通过真实 Raft、RPC 与进程路径验收，部署与故障边界由[系统不变量](invariants.md)维护。
- 唯一上层应用：Kubernetes v1.35.5。
- 协议与行为对标 etcd v3.6.5，实现范围以 Kubernetes 实际使用的 API 子集为准（见 [API 子集](api-subset.md)）。
- 未进入子集的能力不创建空模块、不预设结构；进入对应开发轮次时再追加文件。

## 分层

业务领域表达、状态所有权、通信与生命周期按以下分层协作。

```text
service        tonic入口：获取真实上下文，调用command codec，经node执行并封装传输响应
  │
context        节点静态上下文：NodeContext、StoreMeta、RegionMeta、PeerNode 与描述校验；发布后不可变
  │
node           节点资源与生命周期：持有共享存储、TaskSet 与 Router；start(plan) 创建并成形全部 Peer，stop 收束资源并报告真实运行失败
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
command        贯穿各层的领域模型、执行错误与纯协议codec；领域类型保持协议无关
```

`config`、`server`与`bootstrap`为横向职责：config解析一次；server拥有启动与停止监督，bootstrap拥有本地身份/地址预检、控制面发现、资源和计划构造；具体顺序由[请求生命周期](request-flow.md)维护。peer数据面与client业务面是独立端点。

server内`scheduler::Client`封装与独立Scheduler服务的全部通信；独立scheduler crate拥有元数据和TSO。数据层通过command定义的中立channel交接领域值，不共享独立服务内部状态。

## 调用方向与模块依赖

业务调用主链为 `service → node（内部 Router）→ peer → raft → mvcc`；完整依赖白名单见[模块边界](module-boundaries.md)。

- command拥有领域模型、ExecutionError与纯codec；领域类型不带wire字段，codec允许依赖proto。完整依赖限制由[模块边界](module-boundaries.md)维护。
- service只从上下文取得真实值、调用command转换并经node执行，不消费peer错误定义。
- peer持有同源Raft/ViewReader的RaftGroup，守住范围与admission；OpenRaft错误在peer归约为中立执行错误，身份与发布约束见[系统不变量](invariants.md)。
- raft经mvcc根消费确定性状态机与不可变视图；MVCC不感知Raft或网络协议。
- Peer采集领域心跳、Node发布本地观察，Client消费并完成全部通信；Server监督这些长驻任务，具体状态与时序见[请求生命周期](request-flow.md)。

顶层业务模块通过模块根声明或 re-export 明确对外出口；内部子模块由所属模块管理。跨顶层模块不得通过内部路径访问实现，`pub(crate)` 只表示 Rust 可见范围，不自动授予对外 API 身份。

## 文件布局约定

- 采用 `模块名.rs + 模块名/`，不使用 `mod.rs`。
- `lib.rs`声明顶层模块并集中最小公共入口/错误出口；跨模块能力经所属模块根导出，Rust可见性与架构权限分开。
- context保存静态上下文；tasks保存通用数据TaskSet与固定worker收尾；node保存资源与观察/生命周期，内部router保存唯一注册表和派发；server/io保存client/peer共享连接IO。
- bootstrap/node负责资源与启动计划；bootstrap身份模块负责本地身份的真实I/O，恢复/启动流程由[请求生命周期](request-flow.md)维护。
- scheduler模块保存Client及通信worker；command保存领域模型与纯codec。独立Scheduler服务的持久化协调与客户端职责分离。
- 单元测试文件不在 src，位于 `server/tests/unit/` 并镜像 src 相对路径；规则见[测试规范](../conventions/testing.md)。

## 运行形态

- 同一Region由多个Store副本承载。节点内共享DB与不可变上下文，各Raft组独立拥有MVCC writer、发布视图与admission；全局revision由Scheduler TSO发号，Region水位与版本视图按组维护。
- 冷启动通过Scheduler形成完整成员映射，同一Store重启复用持久身份与原实际地址；启动与业务开门时序由[请求生命周期](request-flow.md)维护。
- 日志与Raft元数据位于RocksDB，MVCC保持单一PrefixBackend内存模型，快照与日志恢复完整业务视图；同步DB、目录和快照编解码经受控阻塞执行段，不在runtime worker执行；部署前提和错误边界见[系统不变量](invariants.md)。
- 业务请求经service适配为协议无关Command；路由、范围与参数拒绝使用类型化结果，合同由[API子集](api-subset.md)维护。
- Region边界与目标成员由冷启动确定；运行期没有在线扩缩容、分裂或Store重入入口。Watch/Lease/Compact等业务能力按API子集的当前支持面提供。
- Scheduler作为独立元数据进程维护集群身份、硬元数据与TSO上界，leader心跳维护路由运行态；其元数据恢复合同与Store业务状态冷启动分开。客户端经Scheduler发现后直接访问Store业务端点。
