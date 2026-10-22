# ADR-063：Client 通信封装、中立通道与统一监督

## 状态

已接受（2026-10-22，用户授权采用设计；新的 StageDesignGateReview 对 R1 明确 AGREE，实施前）。

## 日期

2026-10-22

## 输入版本

本文修订号 R1；依据为用户三条边界裁定、[问题报告 D-02～D-06/D-08](../../../../design/server-scheduler-boundary-review-plan.md) 和 [Spec](../../spec/server-scheduler-boundaries.md)。

## 上下文

现有 Client 暴露心跳流，Server 维护通信状态机，Node/Peer 持具体 TsoClient，Store 心跳循环还兼任本地健康监督。把循环移到 server/heartbeat.rs 只改变文件，不改变 owner。通道化也不能丢掉调用取消、原 deadline 或远端 ACK 的含义。

## 决定

### D1：Client 完整拥有通信，不持 Node

scheduler::Client 拥有 unary、Store 心跳、Region 心跳、TSO 的连接、流、deadline、重连和退避；Client 完成发现后固定 cluster 身份。控制面每次调用显式传绝对期限，不在 Client 长期保存启动预算。bootstrap 保留首启/恢复/拓扑政策，Node 保留状态与资源。

通信 driver 由 Server 在 Node.start 成功后启动；assemble 只构造 Client/通道/配置。Client 内心跳和 TSO 独立驱动，不能由一个等待心跳 ACK 的串行 loop 处理全部消息。禁止输出 RegionHeartbeatStream 等流句柄。

### D2：心跳是完整最新状态

Node 仅持 `watch::Sender<Arc<HeartbeatState>>`。Pending 不等于 follower-ready；全部描述 Peer 已 register 才发 Active。Active 是完整 Store 快照，不是最后一个 Region 的增量。Peer 直接采集 command 模型，Node 用装配给定观察间隔发布 leader/follower/unknown，健康检查不依赖网络。

角色/term/成员身份变化推进进程内 observation_generation；普通 F/index/progress 不推进该代际。Client 在建流、ACK、退避和周期等待中仍处理新观察；同代际进度更新不得取消交换、重置期限或饿死 ACK/定时器。watch guard 不跨 await。只保留当前快照及有界在途状态。

### D3：ACK 关联与启动门禁

一条 Region 流至多一个在途 exchange。ACK 用在途保存的 region/local-peer/observation-generation/stream-generation 关联；wire 仍只含 cluster/region。代际变化取消旧交换并丢整条流，旧响应不能满足当前门禁。入队/发送成功不是 ACK。

Client readiness 表示已消费观察的门禁；Server 必须在 listen 前将 readiness 携带的 observation identities 与 Node 最新发布快照核对，不匹配则继续等，不能用无身份 true 或陈旧 oneshot 开门。该核对只消费 command 状态，不读 Raft 或执行转换。角色观察本身是周期性的，不宣称零延迟感知。门禁只在启动时开放一次，不新增换届关监听功能。Active follower（含无已知 leader）保留直接就绪，Active 本地 leader 需要有效 ACK。

### D4：revision 使用独立有界请求—响应端口

PeerExecution 持 command 的 RevisionRequest sender，Client 的单 TSO worker 独占 receiver 与网络流。Node 删除长期 tso 字段，只在 start 调用帧将 sender 传到 Peer。队列容量为本地已描述 Region admission_permits 之和，受检求和，不新增队列配置。

入队、排队、RPC、退避、回执等待受原 deadline；过期/取消的排队请求不发送。worker 同时观察 reply.closed、期限、stop，取消未完成 exchange 丢整条流。网络重试只用于取号，不重放未知业务写；废号合法，无本地回退或旧 peek。

写取消按实际取号批次关联，正常完成及其他批次取消不能中断本批；不能只加 completed 而仍保留全局广播。

### D5：Server 唯一拥有启动与退出监督

从启动入口监督 shutdown；可取消步骤的资源 owner 不丢失。同步/阻塞工作有实际完成凭证，不能用 abort 证明结束。Node.start 先 stage 全部 Peer 再逐组 start/register；创建中的组也须纳入实际所有者，未转移资源先完成转移/收尾再响应取消。

停止顺序：停止业务接入并 begin_stop（关闭 admission、TaskSet 外部生产者）→停止 Node 观察与 Client driver（心跳关闭，revision receiver 关闭、reply 结清、在途取号丢流）→Node.stop 停 Raft、等已 admission 回执和 TaskSet→关闭并等待 peer listener→finish_stop 清 Router。不能先等可能阻塞的 client graceful drain；不能把长驻 loop 放入 TaskSet.wait 而不先停止。

Node.begin_stop 必须幂等；Node.stop 必须在 begin_stop 后仍执行实际清理，不能复用现有 stopping.swap 的早退逻辑跳过首次清理。TaskSet.next_completed 与 wait 保持单消费者交接。通信/Node 运行错误返回类型化结果保留来源；不变量仍 fail-fast。Client/Node driver 的 stop 和 join 是显式能力，不能只 drop JoinHandle。

### D6：标准依赖与切换边界

保持 IPv4，使用 SocketAddrV4；独立 scheduler 服务 crate 从 server 生产依赖移到 dev-dependencies。bootstrap 不依赖 server，不新增 trait 框架、Any 总线、依赖包或兼容 alias。

ADR-061 的 Router/Context/组内职责保留；固定 Store 心跳检查 fatal、Server 心跳状态机与 Node 构造器注入 TsoClient 等具体条款由本决定替代。实际函数和共享消息冻结在 Spec I4～I7。

## 替代方案与后果

- 一个 FIFO 承载心跳与 revision：保存义务不同且产生队头阻塞，拒绝。
- Client 持 Arc<NodeStorage>：反向依赖且资源生命周期耦合，拒绝。
- 动态 async trait 抽象全部控制面：单实现不值得增加装箱与泛型面，拒绝。
- 盲目沿用 oneshot ready：不能检出陈旧代际，采用带身份最新 readiness 核对。

增加标准 channel/oneshot 调度开销，换取明确 owner、背压、取消与关闭合同；不据此声称性能提升。实现依然需要状态转移与真实 RPC 验证，不把静态审查当作一致性证明。
