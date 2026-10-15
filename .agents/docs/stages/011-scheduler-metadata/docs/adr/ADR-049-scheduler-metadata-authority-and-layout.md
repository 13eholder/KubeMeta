# ADR-049：Scheduler 元数据权威、协议与实现布局

## 状态

已被 [ADR-050](./ADR-050-scheduler-runtime-identity-and-persistence.md) 取代。本文记录 2026-10-13 已接受的历史设计：配置身份、单次 Peer 发号和拒绝地址变更；这些决定不再是实施合同，当前行为以 ADR-050 与 [Spec](../../spec/scheduler-metadata.md) 为准。

## 上下文

[原设计](../../../../design/multiple-raft-scheduler-v2.md) 将集群身份生成、Store 身份分配、元数据管理、TSO 和后续调度放在同一目标架构内。本轮交付单节点 Scheduler 的元数据管理，按用户最终裁定分离配置身份、Store 上报和 Scheduler 发号；TSO、Server 真实接入与 Go 客户端网络接入沿用独立阶段安排。

当前实现仍受[系统不变量](../../../../architecture/invariants.md)约束：单 Store、单 voter、初始 Region 1、有限区间 `[/registry/, /registry0)`、fresh-start。初始 epoch `(1,1)` 沿用[数据面合同](../../../../architecture/api-subset.md)。本轮设计与这些规则一致，动态 Region 与恢复能力由各自阶段裁定。

## 决定与验收边界

### D1：配置身份与发号权威

- Scheduler 与 Store 从各自配置读取 cluster_id，默认 `1`。GetMembers 用于核对 Scheduler 身份；Store 核对通过后才注册和开放数据面服务。Scheduler 发现接口先启动，其余业务请求严格校验 cluster_id。
- store_id 由 Store 配置决定，Scheduler 只检测注册冲突，不分配 Store 身份。
- 初始 region_id 由 Store 构造并提交 Bootstrap，本轮仍为 Region 1；后续 Region ID 的来源为未来 AskSplit 中的 Scheduler 分配。本轮只记录来源，不增加 AskSplit／ReportSplit 协议、Region 分配序列或 Split 流程。
- peer_id 由 Scheduler Allocator 分配。AllocId 每次返回一个号码；内部窗口预分配只持久化上界。实际发号水位与预留上界分开，预留但未消费的号码不能被当作已发号。
- StoreId、RegionId、PeerId 是不同身份域，数值相同可以共存，不能互相代替。

### D2：注册记录与冲突

- Store 注册资料为 store_id、client_url、peer_url；client_url 供客户端访问，peer_url 供后续 Raft 通信。通告 URL 与本地监听地址区分。
- 同 ID、同双 URL 注册幂等成功；同 ID、不同任一 URL 返回 StoreConflict，不覆盖已有资料。
- 不同 ID 占用已有任一通告 URL 返回 AddressOccupied；比较覆盖 client／peer 两种角色，按通告字符串精确相等判断。
- 注册成功须先完成 StoreState 的持久化及内存索引发布。本轮无地址变更或注册释放操作。
- 注册检查检测元数据冲突；URL 别名、完全相同配置的重复进程及进程唯一性由部署方保证。本轮不引入会话、租约或进程 fencing。

### D3：唯一 Bootstrap 与可见性

- Bootstrap 引用已注册 store_id，携带 Store 构造的完整 Region 描述；本轮描述为 Region 1、默认有限区间、epoch `(1,1)`，且仅有一个属于该 Store 的、经 AllocId 获得的 Peer。
- MetaStore 的条件检查、同步持久化和初始视图发布位于同一提交串行化边界。唯一获胜记录不可覆盖；同一完整记录重试成功，其他记录返回 AlreadyBootstrapped。
- Bootstrap 的线性化点为持久化后的原子内存发布。IsBootstrapped 与初始 Region 描述从同一已发布快照读取；成功响应之后必须可见。与提交重叠的读可以看到新状态，不以响应送达时间限制合法可见性。
- 获胜记录表示获准创建。Store 收到成功后装配 Region；静态路由可先发布，但 leader 只能由合法 RegionHeartbeat 填入，不以 Bootstrap 成功伪造实际就绪。

### D4：心跳与持久化分工

- StoreHeartbeat 只上报 Store 存活与容量／副本数统计。RegionHeartbeat 是 Region 描述、Peer 归属、leader／term 等信息的唯一上报入口。
- StoreState 持久化注册资料及注册状态，不另存 Region／Peer 库存清单。Region 与 Store 的关联从 RegionView 派生；本轮不增加 inventory_version 或清单同步协议。
- MetaStore 本轮只持有 Bootstrap 记录、peer_id 窗口上界、Store 注册记录。RegionView 是内存路由缓存，由 Bootstrap 发布初始描述，再由心跳更新；不新增 Region 缓存落盘、TSO／时钟上界或压缩点。
- 心跳软状态更新由 RegionView 自身同步，不进入全局数据库写锁。Store 心跳时间与统计保留在内存，scheduler_time_unix_ms 返回当前墙钟值。
- 本轮单 voter 的合法 Region 心跳也来自持有该 Region 的 Store；多副本的逻辑成员列表不能证明各 Store 已完成物理副本创建。

### D5：协议与边界

- Store.address 更名为 client_url，新增 peer_url；RegionRange 更名为 Interval，两个端点为普通 bytes，有限且 `start < end`；数据面 KeyInterval／KeyRange 语义保持。
- AllocId 删除请求与响应 count，响应 first_id 更名为 id；删除字段编号／名称 reserved。Bootstrap 删除整份 Store 字段，改用新编号的 store_id，不复用原消息字段编号为整数。
- 新增 StoreNotFound 与 StoreConflict，避免将未注册 Store 当作成功空结果，或将同 ID 资料变化谎称为其他 Store 占用地址。业务错误继续使用 ResponseHeader.error；详细规则与字段编号由 Spec 统一维护。
- 本轮实现 12 个元数据 RPC；Tso schema 保留，能力入口维持 UNIMPLEMENTED。没有 AskSplit、ReportSplit、RemoveStore、补副本、Compact／Lease／Watch 业务化。
- proto 实施时全量再生成 Rust／Go 产物并迁移受影响消费者，不保留旧字段、类型或兼容别名。

### D6：失败与受信前提

- 真实数据库同步写失败时，该 Scheduler 实例停止业务服务，错误出口保留实际来源。客户端可能观察到流／连接终止或超时，结果按未知处理；不能返回确定未生效，也不能将 DB 业务错误直接映射为非 OK gRPC status。
- PutStore／Bootstrap 的同请求重试由幂等合同约束；AllocId 的号一经分配即消费，回执丢失不回收。进程诊断保留来源，不承诺向客户端传递来源链。
- 保留 fresh-start，硬状态先落盘再应答；本轮不实现或验收非空目录启动、恢复、故障注入或存储故障模拟。持久化要求不能被写成恢复承诺。

### D7：布局与依赖

- scheduler crate 的 Scheduler 包含 Config、MetaStore、Allocator、StoreState、RegionView，并由本体实现生成的 tonic service trait。service.rs 保存适配实现，不另建业务服务对象。
- 同 crate main.rs 只处理配置读取、库入口调用与错误报告；库提供可供真实 RPC 集成测试使用的入口。
- 复用 workspace 的 Tokio、tonic/prost、Serde/TOML、rust-rocksdb；不新增通用存储 trait、公共共享 crate 或后续调度模块。
- Server 的配置 store_id／cluster_id 核对和双 URL 属于后续接入合同，本轮不提前改其启动编排；受 Interval 类型变化影响的数据面错误编码仅做机械迁移。

## 替代方案

- Scheduler 生成 cluster_id 与 store_id：配置身份与运行期裁定混合，改为配置来源及注册检查。
- 普通注册隐式覆盖同 ID 地址：不能区分合法迁移与配置冲突，采用明确拒绝；地址变更需后续独立合同。
- StoreHeartbeat 再上报完整 Region 清单：重复权威上报和索引维护，当前由 RegionHeartbeat 单一路径完成。
- 将预留窗口上界当作已发号证明：会接纳尚未消费的号码，保留独立实际发号水位。
- DB 失败后继续服务或返回确定未生效：可能暴露与硬状态不一致的内存视图，采用实例停服和结果未知。

## 后果与取代范围

- 本轮取代原设计 §3／§4／§5.1／§9.3 中随机 cluster_id、Scheduler 分配 store_id、单 address、批量 AllocId、初始全 keyspace、隐式地址变更，以及本轮实现 TSO／时钟上界／Region 缓存恢复的口径；后续架构章节保留为各自阶段的参考。
- 保留并完整承接原设计 U7 的 fresh-start 裁定。原稿引用但当前缺失的 ADR-048 不作为本轮依据；本记录采用 ADR-049，避免复用该编号。
- 两个 URL 及拒绝隐式更新意味着本轮不能在线迁移 Store 地址；注册记录没有释放路径。部署需按当前 fresh-start 前提准备新集群，不能直接改已有登记并继续服务。
- API 类型变化要求更新 `KeyOutOfRegion.current_range` 的 Rust 编码及相关回归测试，但不改变数据面区间门禁或业务行为。

## 实现与验证

本次交付最终设计文档，不修改生产代码或 schema。审查最终共识是：配置身份、唯一 Bootstrap、单次 Peer 发号、硬状态提交后原子发布、单一 Region 心跳来源、失效实例停服和当前阶段范围可以一致实现；线性化验收以发布点而不是响应送达为界。

文档检查与最终审查证据见 [Stage 验证结果](../../STAGE.md)。运行期成功标准及命令由 Spec 定义，尚未作为已通过结果登记。
