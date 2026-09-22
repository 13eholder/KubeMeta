# ADR-032：固定装配、范围边界与节点关闭

## 状态

已接受，修订 r4。2026-09-22 用户明确审阅通过并授权执行全部任务，接受本篇 D1—D4；ADR-033/034 的已接受原则继续适用。实现仍须逐任务 READY 门禁，不自动授权提交或封版。

## 日期

2026-09-22。

## 上下文

在 ADR-031 基础上核对代码：command 已导出 KeyRange/ValidatedRange；资源解析固定 /registry；Config 为可信部署输入；Router 注册会覆盖旧实例；Server::serve 仅停止 gRPC；StoreIdentity 被 Service 缓存。

## 决定

### D1：最小类型与固定启动源

- 元数据定义在 node.rs，经 node 模块根暴露。复用 command::KeyRange，不新增同名结构或新的顶层 metadata 模块。
- StoreMeta 包含 cluster_id: u64、store_id: u64 与私有 regions: BTreeMap<u64, RegionMeta>；RegionMeta 只有 key_range: KeyRange。StoreMeta::new 只建立身份和空 map，add_region 是描述唯一修改入口，regions() 只读访问。
- Region 描述只允许有限、非空 Interval；Point 和无界上限不作为本轮 Region 描述。
- Server::bind 在共享前完成 StoreMeta 描述添加，并将 Config 与 StoreMeta 一起移入 GlobalCtx；NodeStorage、Router、Peer 共享 Arc<GlobalCtx>。发布后两者不可变，无配置副本或缓存字段；详见 ADR-034。
- 生产固定 Region 1，范围 [/registry/, /registry0)，由 Server 启动编排逐项 add_region；测试也通过管理 API 添加描述。此范围覆盖当前支持的 Kubernetes 存储前缀，不新增自定义前缀配置或全范围 LIST。
- 保留现有 TOML node.member_id 与协议 member_id，初始化 StoreMeta 时映射 store_id；运行身份统一消费 StoreMeta。Config 仅解析一次，默认值留在 config；不迁移配置键或 proto。
- 去除 NodeStorage 单独的 region_id、next_region_id、alloc_region_id 和 StoreIdentity。ID 使用现有 u64，不在本轮引入跨模块 ID newtype 迁移。
- Config 仍只解析 schema，不增加部署配置验证。StoreMeta::add_region 拒绝重复 ID、非法 ID（0、u64::MAX）、非法/重叠范围，失败不改变已有描述。下游信任已建立的不变量，不重复检查整份元数据。

### D2：集合装配与身份响应

- 构造、创建、登记分离：NodeStorage::new 只接收 Arc<GlobalCtx> 与 SharedStorage，内部构造空 Router；create_peer 只创建实例，add_peer 只登记。Router 从 Config 私有方法按需读取超时，Peer 自建本组 semaphore，NodeStorage 不透传容量/RouterConfig。无 Region 列表构造器。
- node::bootstrap(ctx) 是显式启动编排函数：从 ctx.config 读目录并打开 SharedStorage，构造空 NodeStorage，再按 ctx.store_meta 的描述逐项 create_peer/add_peer。身份/Region 描述在 Server::bind 共享上下文前准备；Server 仍只依赖 node/config/service，不直接依赖 peer/router/raft。
- 一个描述恰好对应一个 LogStore、StateMachine、Raft 和 Peer；各组共享 DB 与 GlobalCtx，不共享 MVCC writer、revision 或 permit。启动调用方按唯一描述串行创建，每个 ID 只创建一次，不并发/重复创建同 Region 的第二套 writer；这是内部工厂的可信前置条件，不引入动态预留协议。
- Router::new(ctx) 只注入共享上下文，注册表为空。add_peer 借用 Peer，内部克隆给 register，失败调用方仍持原句柄；重复注册不替换或关闭旧实例。登记成功才交接生命周期责任。
- create_peer 成功返回表示本轮单 voter 就绪，但实例仍不可经 Router 派发；完成所有显式添加后 bootstrap 才返回可服务节点。空 NodeStorage 构造成功不表示节点就绪，不以 initialize 返回代替读屏障就绪证明。
- Service 不缓存 StoreIdentity，响应头使用 StoreMeta 的节点身份及已成功精确派发的请求 region_id；Peer 继续校验路由 ID 与自身一致。这里消费已经核对的执行身份，不盲信未经派发的输入。
- Range/Txn outcome、Raft D/R 不增加 Region 字段，不把路由元数据注入 MVCC。

### D3：范围拒绝与版本作用域

- Peer 在 admission 前校验 Txn.key 或 RangeCommand.range().full() 完整包含于自身范围；点查满足 start <= key < end；区间满足 region.start <= request.start < request.end <= region.end。
- 只消费已经正规化的 Command，不重做 service 的业务形状校验，不使用 resource-local 坐标与全局范围比较。Range 的无界 full 上限不属于有限 Region。
- 不自动转发、不裁剪结果。新增 PeerError::KeyOutOfRegion，映射 FailedPrecondition；已有 RegionMismatch 仍表示内部错误。
- 请求根头 cluster/member 与嵌套头继续未读即忽略；缺失/0/未知 Region 仍为 Unavailable。业务转换失败先返回 InvalidArgument。
- revision 仅在所属 Region 内比较；不分配全局 revision，不实现跨组 List/Watch。
- 兼容性变化必须显式接受：/registry/ 外的单点 key（包括 compact_rev_key）会被拒绝。本轮不实现 Compact，也不为特殊 key 添加绕过；若当前接入必须使用它，停止本提议实施并由用户裁定其归属。
- 未来窄 Region 的无尾斜杠资源根 LIST 必须满足完整 full 范围包含；本轮不宣称 [/registry/pods/, /registry/pods0) 会接收 [/registry/pods, /registry/podt)。不得暗中裁剪或改写既有正规化规则。

### D4：启动失败和整体关闭

本节为原 r4 决定记录，保留历史。其后的资源级收束设计（原 ADR-035）未经用户裁定，文件已删除，本节内容不再代表当前实现，也不据此主张任何退出保证。不得继续按下述历史“无遗留任务”字面要求 worker JoinHandle 已 join。

- NodeStorage 组织关闭，Router 负责禁止新派发；Peer 负责其 admission、已接纳工作及 Raft 的关闭。GlobalCtx 不持 Router/mailbox。
- 关闭先禁止新派发与新 admission；关闭 gate 前已接纳的工作等待实际终结，不因调用方取消或 deadline 提前归还 permit。只 resolve/clone 但尚未 admission 的请求可以被拒绝。
- 在途工作收束后 shutdown Raft，等待完成任务退出；成功返回表示没有本节点遗留的 Raft 或完成任务。允许重复关闭；关闭遇错仍尝试其余组并返回错误。不承诺故障条件下有限时间强制退出，不新增关闭超时。
- 启动部分失败由 bootstrap 关闭此前已登记组；create_peer/build_raft 自行收回创建或初始化/就绪失败的当前实例。创建成功但 add_peer 失败时，bootstrap 关闭尚未登记的当前 Peer，再关闭节点已登记组；不把未登记实例交给只遍历 Router 的 shutdown。若测试重复登记同一 Peer 的克隆，失败不能关闭它，因为它与旧实例共享 core；不得通过创建第二个同 Region writer 来测试重复注册。
- 保留端口先预留、编排完成后 listen 的顺序；listen 失败由 Server::bind 调用 NodeStorage::shutdown。node::bootstrap 负责本地 Peer 生命周期，避免扩大 server 的跨模块依赖白名单。
- Server::serve 正常结束或错误结束都显式关闭 NodeStorage；不得以 Drop 一个 Raft clone 代替 shutdown。不增加运行时 remove-region API。

## 考虑的替代方案

- 复制独立 KeyRange：与 command 既有表示竞争，拒绝。
- 全量配置迁移为 store_id：与元数据骨架无关的用户迁移成本，本轮不采用。
- Region catalog 落盘：fresh-start 没有可执行恢复语义，本轮不采用。
- 只删 Router entry 或只 drop Raft：无法证明在途工作结束，不采用。
- 将单组工厂藏在 NodeStorage::new 或 Region 列表构造器：违反构造/添加分离，按 ADR-033 移除。

## 后果

本决定收紧单点 key 范围、重复注册及关闭行为；不修改共识算法或日志格式。共享 DB/runtime 仍是共享性能与故障域，不承诺跨组性能隔离。限定替代 ADR-030 的身份、注册覆盖及无关闭调用方部分；其余异步读写与取消语义保留。

## 依据

- [ADR-031](ADR-031-store-meta-and-region-ownership.md)。
- [ADR-033](ADR-033-construction-and-resource-registration.md)：用户关于构造、资源创建与登记分离的裁定。
- [ADR-034](ADR-034-single-config-in-global-context.md)：单次解析、共享 Config、组件不缓存配置及运行资源例外。
- [OpenRaft 已核实知识 K3—K8](../../../../domain/openraft.md)：取消不撤队、存储/恢复和单 voter 就绪边界。TASK-003 进入 READY 前，由主模型组织独立只读核实固定版本的 shutdown、状态机 worker 及完成通知退出边界，明确授权将影响设计的结论沉淀到该领域文档，并将精确章节/修订登记到契约。此调查不是 TASK-003 实现者在 READY 后执行的自证步骤；源码若不支持 D4，先修改并批准上游设计，不靠 Contract 补定架构。
- 当前代码：server/src/node.rs、router.rs、peer.rs、server.rs、command/kv.rs、service.rs、service/kv.rs。
