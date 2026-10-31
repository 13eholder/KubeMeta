# 启动与身份重构规格

**版本**：R4
**状态**：R4设计、实现与行为验收完成，两条reviewer AGREE实施R4；2026-11-01经用户批准封版
**日期**：2026-10-31

## S1：目标与边界

依据为 [ADR-070](../docs/adr/ADR-070-persistent-identity-runtime-address.md)、[ADR-071](../docs/adr/ADR-071-phased-startup-and-retry.md) 和[系统不变量](../../../architecture/invariants.md)。系统尚未运行；本轮只定义当前元数据/RPC 模型、首次启动及当前实现自己的重启。全部代码和消费方一起修改，不设计历史兼容、历史识别、专用拒绝或迁移。

保留 N Store、单固定范围 Region、最终 N voter，验收 N=1/N=3。不增加调度、认证/fencing、地址 TTL、通用重试、成员修复协调或为未来规模准备的管理层。

必要约束：已有当前 Region/Raft 数据缺身份即 fail-fast；元数据先同步提交再启动组；地址不持久化；启动分阶段可见，过渡错误正常返回，调用方按原预算重试；已发送未知写不重放。当前请求的身份、Region/epoch、范围、admission 和读屏障检查是执行安全，不是历史请求过滤。

## S2：领域描述

- `context::StoreMeta` 保留 cluster_id/store_id 与私有 `BTreeMap<u64, command::Region>`；add_region 消费完整 Region，发布前检查当前身份、有限区间、唯一性、重叠和本地归属。
- Region/Peer/Store 复用 command/meta 的现有类型。Region.peers 正规化，本地 peer 由本地 store_id 唯一导出；执行 Peer 可持有该身份，不另存一份持久 local_peer_id。
- BootstrapInput 组合 `store_id + Region`。删除 AllocatedIdentity、BoundIdentity、IdentityPeer、StoreIdentity、RegionMeta、DiscoveredRegion、PreparedBind 重复表达。
- Store 作为运行注册/发现值保留地址；只把所需身份标量持久化，不整值落盘，不强制改动其 serde 派生。
- NodeContext 仍是配置与静态元数据的不可变正本。Raft NodeId 为 peer_id，Node 使用已有 command::Peer，补足库要求的 Default；实际成员提供完整身份 map，保留 key/target/本地 Peer 三方核对。
- 不预定新增 PeerConnections 管理类型或根出口；运行状态由现有 NetworkFactory/Network 的最小共享结构拥有。代码迁移原样保留已有注释，不新增注释。

## S3：SharedStorage 与当前编码

### S3.1 就地复用

在 `raft/log_store.rs` 的既有 SharedStorage 上增加必要能力，维持当前 DB owner、具名 meta/log CF 和模块根出口；不强制拆 `raft/storage.rs`，bootstrap 不拿原始 Db/CF。

必要能力为打开资源、扫描当前 StoreMeta 与 Raft Region ID、同步提交身份、原子提交新增 Region 集合及取得 per-Region LogStore。使用已有 StoreMeta/Region、标量和标准集合作为输入输出，不增加持久 DTO。

### S3.2 单一当前布局

| 记录 | 当前表示 |
|---|---|
| 本地身份，meta `[0x02, 0x01]` | 直接 bincode standard 编码 `(cluster_id, store_id)` |
| 本地 Region，meta `[0x02, 0x02, region_id_be]` | 直接编码已有 Region，key/value ID 一致 |
| Raft `0x01` namespace | 沿现有 vote/committed/purged/log 编解码，Node 值使用 Peer |
| Scheduler Store | 复用现有 `0x04 + store_id_be` 键和编码 helper，持久值为 Store ID；不新增替代前缀 |

不增加本地版本字节、模型判别、文件残留探测或旧请求分派。移除现有 BOOTSTRAP_LEGACY_KEY、BootstrapV1 分类、bootstrap_legacy 扫描/拒绝及对应历史输入测试；不为 V1/V2 名字另开重命名或重编号现行键。

当前格式的正常解码、完整消费及既有 CRC 错误继续传播。快照仅承接 Node 泛型值变化，文件封装、records、CRC、构建、传输和安装流程保持；不主动改写 snapshot/format.rs。

### S3.3 扫描与先序

资源准备一次取得当前身份、Region、Raft Region ID 与必要快照 inventory。引擎文件和空目录不是业务状态；日志按 Region 前缀跳读去重，不逐条解码全量日志，也不漏掉未描述的实际组。快照 owner 复用自身扫描职责，后续阶段不重复探测目录。

成功读取发现必要身份/描述缺失即 fail-fast；I/O/解码失败不当作无记录。身份同步提交后才登记，完整 Region 同步提交后才创建 Raft。元数据已提交而 Raft pristine 是本实现的合法中间态。

复用 Db 同步 WriteBatch 与既有目录持久性约定；阻塞工作完成前不假报取消完成，失败不发布该批候选，不回滚之前真实提交，不清空用户目录。

## S4：单一启动流程

```mermaid
flowchart TD
    B["配置 / 双socket本次bind"] --> I["run监督 / 当前元数据扫描"]
    I --> S["复用或分配身份 / 同步提交 / 本次地址登记"]
    S --> R["复用或发现Region / 新描述同步提交"]
    R --> N["冻结上下文 / Node装配"]
    N --> D["受监督Client driver / Pending发现可运行"]
    D --> L["peer listen / 当前组创建与stage"]
    L --> G["首次成形或恢复等待 / register"]
    G --> A["Active观察 / 本地readiness / client listen"]
```

阶段间复制/业务调用可收到连接、未 stage/ready、选主或发现暂不可用错误，不建立跨 Store 原子开门。未知 Region 不隐式创建组。

Server::bind 只依赖本次配置，不读身份、不开 DB、不触碰 Scheduler。assemble 经 SharedStorage 扫描当前记录，复用持久身份与已有 Region；首次无状态才分配，身份已存在而 Region 未取得则继续发现。AlreadyBootstrapped 的匹配采纳服务当前并发启动和幂等调用，保留。

删除 AssembledNode.plan、BTreeMap 启动计划与 PeerStartMode 的外部分流。Node.start 从 StoreMeta.regions 枚举组，像 revision sender 一样透传地址 sender 给 create_raft；Factory 持端口和缓存，Node 不长期持具体 Client 或全局连接管理器。

AssembledNode 将本次 Store、地址 sender/receiver、revision/heartbeat 资源交给 Server。Client driver 先于 Node.start；Pending 地址查询/登记不等待 Node observer、Active 或业务 ready。先构造/stage 本地集合再逐组启动，资源只创建和接管一次。

## S5：首次成形与自然恢复

使用真实 Raft 初始化事实，而不是 Region 是否存在或简单持久痕迹布尔值。

| 当前状态 | 动作 |
|---|---|
| pristine 且有 bootstrap 权限 | 复用现有 singleton initialize、添加 learner、追平、全 voter 与完整应用门禁 |
| pristine 但无 bootstrap 权限 | 不 initialize，等待合法复制与当前就绪条件 |
| 已初始化 | 不再 initialize；由现有快照/日志恢复、选主和复制推进，复用 start_join 的完整成员/applied LogId 等待 |
| vote-only、成员未齐、learner/joint 或无 quorum | 保留 vote/log/成员，不覆盖、不补造身份；原期限内未满足门禁则等待到期失败 |

不新增角色驱动的自动补 learner/续 joint 循环或任意中断点恢复保证；首次成形中断后可能再次等待失败，不把 OpenRaft 自然恢复写成必然补完应用目标成员。Fatal/I/O 与现有成员操作失败保留来源；不吞作成功。完整 membership/applied LogId 门禁和三阶段身份核对保留。

## S6：Scheduler 的当前身份与发现

持久化 Store ID claim、Region/Bootstrap、allocator、TSO。恢复后运行地址登记和 address_owner 为空，已 claim 未登记合法；首次 claim 先持久再发布，重登/改址只更新运行态，地址冲突拒绝不部分修改映射。

GetStore 无运行登记返回已有 StoreNotFound，GetAllStores 只列当前登记，不造空地址。首次 Bootstrap 要求参与者已登记；已有 Region 的身份恢复不要求所有地址齐全。RegionHeartbeat 按持久身份验证，不以地址尚未重登单独拒绝；TSO/allocator 不加登记门禁。

沿用现有 RPC 是因为足够表达本次需求，不保留历史客户端适配层。现有 Go Kubernetes/etcd 业务语义是当前目标，不属于待删除的历史兼容。

## S7：Client 与中立地址端口

GetStore 复用既有 unary/codec；command 提供 store_id、原绝对 deadline、oneshot reply 的有界请求—响应端口。PeerAddressFailure 区分超时、关闭、未登记、暂不可用和当前响应无效，不带具体 Client/Channel/tonic。

Client.run 取得本次 Store 与地址 receiver。地址请求在 Pending 可处理，与 TSO 分队列；排队、unary、应答共用原期限，取消或 stop 结清 reply。Store worker 在 Pending 按原周期 PutStore，Active 对 StoreNotFound 按同一交换预算重登，保留原失败阈值，不造虚假 heartbeat。

assemble 内首次登记后 Scheduler 重开仍可按原装配期限失败；不另建后台 driver，不扩大恢复承诺。

## S8：Factory 内共享缓存

现有 NetworkFactory 的 Network 共享成功 Channel；只覆盖当前真实工厂调用路径，不要求跨未来多组共连接。new_client 只构造句柄，RPC miss 时再解析，不强制合并并发 miss 或新增 single-flight；不持全局锁 await。

排队、查询、连接和 RPC 消耗同一个 hard_ttl 绝对期限，Network 不自行循环重放。缓存遵守当前运行并发安全：

- 数据面 Unavailable/连接拒绝/reset 条件失效实际实例；外层 TTL 丢弃 future 时也同步、无 await 失效，不依赖正常返回。
- 有效完整响应（含 RemoteError）解除取消 guard；尚未取得实例不清缓存。
- 迟到失败/取消不能清除新实例；允许并发 miss 后，先发后回的查询也不能覆盖已换代缓存，失效不丢刷新顺序水位。
- 下一次 OpenRaft 尝试重新发现，成功路径复用连接，不逐 RPC 查询控制面。

这些约束是同次运行的并发正确性，与历史版本或历史请求拒绝无关。

## S9：Go 当前请求行为

storeClient 内部向调用方提供实际使用 target 实例/代际。GetStore 的 StoreNotFound 仅在发现侧按现有 context、次数与退避预算等待；Close 可取消，不负缓存、不泛化 KV 写重放授权。

Range 地址失败可条件失效并再发现；调用方主动 context.Canceled 只终止该调用，不能据此关闭共享连接，deadline 恢复规则保持。已发送 CompareAndMutate 的 transport 错误立即返回，只为之后独立调用更新地址。保留刷新水位，迟到响应/失败不影响新 target；新地址发布时锁外退休旧实例，仍被其他当前 target 引用的实例保留，同地址重发现保持实际连接归属。同地址被新连接复用时，旧失败也不能关闭新实例。leader hint 仍指向本次使用的 Store 时刷新该地址，避免陈旧但可达端点造成自重试循环。当前 cluster mismatch、leader hint 与未知写规则保持；不添加请求版本识别或历史客户端拒绝。

## S10：监督与收尾

Node.start 期间同时消费 driver/peer 失败；保存首因、发 stop、等待 start 创建资源并交给 Router，再统一 finalize_stop。不得 drop/abort 创建 future 假报完成，不重复消费结果。

地址 worker 主动 close receiver、取消 unary、结清排队/reply，不等待 Network sender 全 drop。保持现有 begin_stop、driver/observer 结束、数据任务归零、停 Raft、transport 结束及 finish_stop 顺序；库 worker 完成凭证不扩大。

当前 I/O/codec/控制面/启动失败保留来源；内部缺身份 fail-fast；正常阶段拒绝交调用方重试。当前请求执行安全、结果确定性和资源生命周期不因删除历史逻辑而放宽。

## S11：最小改动边界

就地扩充 SharedStorage；领域值、bootstrap、Factory/Network、Client 及直接消费者同步修改。不强制拆新存储文件、移除无关 serde 派生、新建连接管理层、合并 miss 或增加成员修复器。快照只验证必要类型联动与既有恢复，未受影响文件不写。

删除重复身份存储与现有历史识别/拒绝代码，以及仅固定其行为的测试，不改针到另一种历史行为。当前缺身份、损坏、范围、路由、确定性、复制和关闭行为保留；不加生产 test hook。

## S12：当前行为验收

只使用实际 Db/Raft/Scheduler/RPC/进程路径，不新增注入/模拟/冒烟框架。V06 撤销且编号不复用；其余 11 项是当前有效验收，设计共识不计运行通过。

| 编号 | 有效验收 |
|---|---|
| V01 | N=1/N=3 首次形成目标并完成真实 CAS/Range；阶段错误可重试，不要求零错误或全局同时开门 |
| V02 | 完整成形后的当前实现原目录重启保留身份、历史业务值、revision/F/应用点，本次地址与登记一致 |
| V03 | 当前真实持久记录缺身份/描述时 fail-fast；当前 I/O/解码/CRC 损坏保留错误，不当空库、不清目录 |
| V04 | 元数据已提交而 Raft pristine 可首次成形；已初始化不重复 initialize；成员未满足时保留状态并按原等待/失败机制结束，不验收新增成员修复 |
| V05 | 当前日志/快照恢复保留成员身份，同身份当前进程换端点后 append/snapshot 发现新地址；快照机制不扩展 |
| V07 | 当前 Scheduler 重开保留 claims/拓扑/allocator/TSO，地址登记为空；登记后可见，地址冲突不部分修改映射 |
| V08 | 当前 Store 报告循环在 Pending/Active 恢复登记；RegionHeartbeat 不因地址重登竞态失败，TSO 不复用号码 |
| V09 | 同一 Factory 创建的 Network 复用缓存；不可达/外层取消后可重新发现；并发 miss 的迟到查询及失败不影响新实例；所有等待用原预算 |
| V10 | 同一预热 Go Client 跨当前 Store 停止/换端点恢复，迟到查询/失败隔离，未登记时有界等待，Close 取消 |
| V11 | 已发送写 transport/未知结果不重放，保留真实 RPC 接收次数断言；当前确定未生效请求仍按原合同重试 |
| V12 | 当前创建/等待期间 shutdown 后真实收束，端口与同目录可再打开，首因不被取消覆盖；不暗含中断成形必然补完 |

V06 为已撤销的历史识别/拒绝验收，不再被实现任务引用。既有历史输入/纯 serde 回显测试删除，当前行为测试按必要消费者迁移；不以重建客户端、修改私有缓存或源码文本代替恢复证据。

命令和文件 owner 由 [Plan](../tasks/plan.md) 维护。当前正常重启与文档审查不构成任意故障点或密码学安全证明。
