# Spec：Multiple-Raft 元数据与装配骨架

**修订**：r6，2026-09-22。**状态**：已批准。用户直接授权移除本轮新增的全量故障注入及相关文档/测试；保留资源级收束、真实错误处理与正常行为保证。r5 的故障注入验收要求撤销，不新增替代注入机制。

## 目标与范围

S1：唯一 StoreMeta 进入共享 GlobalCtx；生产只启动 Region 1，覆盖 [/registry/, /registry0)，保持单 voter 与 fresh-start。一个 Store 对同一 Region 至多一个副本。

S2：启动编排逐项添加 Region 描述，构造空管理对象后显式创建、登记 Peer；共享 DB，独立 Raft/状态机/应用视图/revision/permit。测试允许两个不重叠组；不开放生产多组配置。

S3：按请求 Region ID 精确派发，Peer 守住所属 KeyRange，响应身份与实际执行组一致。

S4：部分启动失败与正常/错误退出均有资源收尾；关闭不破坏已接纳工作的 permit 生命周期。

非目标：动态建删组、Peer 间通信、复制 RPC、成员调整、分裂合并、跨组事务、全局 revision、跨组 List/Watch、元数据持久化及恢复。

## 设计依据

- [ADR-031](../docs/adr/ADR-031-store-meta-and-region-ownership.md)：用户已确认的前提。
- [ADR-032](../docs/adr/ADR-032-bootstrap-routing-and-shutdown.md)：D1—D4 已接受，为本 Spec 具体接口依据。
- [r4 基线](../verify/baseline-spec-r4.txt)：保留 r4 阶段的 Spec 与验收输入快照。
- [ADR-033](../docs/adr/ADR-033-construction-and-resource-registration.md)：构造与被管理资源添加分离的已接受原则。
- [ADR-034](../docs/adr/ADR-034-single-config-in-global-context.md) 与 [Config Spec](shared-config.md)：单次解析、不可变共享与组件按需读取配置。
- [模块边界](../../../architecture/module-boundaries.md)：除 Config Spec CFG-09 明确新增的只读配置数据许可外，保留现有白名单；许可随 TASK-002 同步更新。
- [请求路径](../../../architecture/request-flow.md)：保持 admission、取消与应用视图约束。

## 结构与出口

S5：拟新增元数据类型在 server/src/node.rs 定义，通过 node 模块根供白名单消费者使用。身份字段在 crate 内只读消费，regions 字段私有，仅通过管理 API 添加并只读查询；共享 Arc 发布后不提供可变访问。元数据不复制到其他常驻对象。

```rust
pub(crate) struct StoreMeta {
    pub(crate) cluster_id: u64,
    pub(crate) store_id: u64,
    regions: BTreeMap<u64, RegionMeta>,
}
pub(crate) struct RegionMeta {
    pub(crate) key_range: crate::command::KeyRange,
}
pub(crate) struct GlobalCtx {
    pub(crate) config: crate::config::Config,
    pub(crate) store_meta: StoreMeta,
}
```

RegionMeta.key_range 仅允许 KeyRange::Interval { start, end: Some(end) } 且 start < end；map 的 key 是唯一 Region ID，不在 value 重复保存。复用现有 command::KeyRange，不改变它的 Point/Interval 语义或序列化。

StoreMeta::new 建立空 map；add_region 是共享前唯一添加入口，regions() 只读。Server::bind 由传入 Config 初始化身份并添加固定描述，再将 Config/StoreMeta 一起移入 GlobalCtx；上下文是共享依赖，不是运行资源集合。Config 不额外套 Arc/锁，组件不存配置副本。

NodeStorage 持 ctx: Arc<GlobalCtx>、SharedStorage、Router 及必要生命周期资源；删除独立 region_id、计数器与 StoreIdentity。Peer 保留自身 region_id 与 ctx: Arc<GlobalCtx>，从 ctx 查询描述；缺少自身描述属于装配不变量破坏，不是可重试客户端错误。

## 目标接口

下表为拟定出口；普通私有 helper 不冻结。未列出的既有业务签名保持不变。

| 文件／符号 | 目标签名或变化 |
|---|---|
| node.rs / StoreMeta::new（拟新增） | fn new(cluster_id: u64, store_id: u64) -> Self；只建立身份与空 Region map |
| node.rs / StoreMeta::add_region（拟新增） | fn add_region(&mut self, region_id: u64, region_meta: RegionMeta) -> anyhow::Result<()>；描述唯一添加入口 |
| node.rs / RegionMeta::interval | fn interval(start: bytes::Bytes, end: bytes::Bytes) -> Self；仅包装有限区间值，不添加资源、不校验范围；server 与 Kv 测试经 node 出口构造描述，避免 server → command 依赖 |
| node.rs / StoreMeta::regions（拟新增） | fn regions(&self) -> &BTreeMap<u64, RegionMeta>；不提供可变访问 |
| node.rs / NodeStorage::new | fn new(ctx: Arc<GlobalCtx>, storage: SharedStorage) -> Self；空节点、空 Router；无子配置/容量参数 |
| node.rs / NodeStorage::create_peer（拟新增） | async fn create_peer(&self, region_id: u64) -> anyhow::Result<Peer>；只创建已描述的本地实例，成功时就绪但未登记 |
| node.rs / NodeStorage::add_peer（拟新增） | fn add_peer(&self, peer: &Peer) -> Result<(), RegisterError>；只克隆句柄并经 Router 登记，不创建、不关闭 Peer |
| node.rs / bootstrap（拟新增自由函数） | async fn bootstrap(ctx: Arc<GlobalCtx>) -> anyhow::Result<NodeStorage>；读取目录，消费已添加完成的描述并显式 create_peer/add_peer |
| node.rs / NodeStorage::store_meta（拟新增） | fn store_meta(&self) -> &StoreMeta |
| node.rs / NodeStorage::identity、alloc_region_id | 删除，无别名或兼容 shim |
| node.rs / build_raft | async fn build_raft(store_id: u64, log_store: RaftLogStore) -> anyhow::Result<(Raft, ViewReader, tokio::sync::oneshot::Receiver<()>)>；私有构造透传状态机释放通知，TASK-003 迁移 |
| peer.rs / Peer::new | fn new(region_id: u64, ctx: Arc<GlobalCtx>, raft: Raft, view_reader: ViewReader, sm_released: tokio::sync::oneshot::Receiver<()>) -> Self；容量仍取 Config，receiver 是运行生命周期依赖；TASK-002 暂保留前四参，TASK-003 迁移 |
| peer.rs / Peer::region_id（拟新增） | fn region_id(&self) -> u64，供 Router 取得注册身份 |
| router.rs / Router::new | fn new(ctx: Arc<GlobalCtx>) -> Self；空表；删除 RouterConfig 与 command_timeout 字段，通过私有 command_timeout() 按需读取 |
| router.rs / Router::register | fn register(&self, peer: Peer) -> Result<(), RegisterError>；移除独立 region_id 参数；拟新增 RegisterError::DuplicateRegion(u64) |
| node.rs / NodeStorage::shutdown（拟新增） | async fn shutdown(&self) -> anyhow::Result<()> |
| router.rs / Router::close（拟新增） | fn close(&self) -> Vec<Peer>；原子标记所有已注册组 closed，返回句柄供关闭；无动态删除接口 |
| peer.rs / Peer::shutdown（拟新增） | async fn shutdown(&self) -> anyhow::Result<()>；clone 共享关闭状态，重复调用安全 |
| service.rs / response_header | fn response_header(store_meta: &StoreMeta, region_id: u64, revision: i64, raft_term: u64) -> ResponseHeader |
| service/kv.rs / range_response、txn_response | 分别接收 &StoreMeta、region_id: u64、既有 outcome；KvStore 只持 Arc<NodeStorage> |
| peer.rs / PeerError | 新增 KeyOutOfRegion；service::peer_status 映射 FailedPrecondition |
| raft/state_machine.rs / StateMachine::new | fn new() -> (Self, ViewReader, tokio::sync::oneshot::Receiver<()>)；worker 持有释放 guard，不能由 Reader/Peer clone 代发通知 |
| node.rs / test_support::raft_and_reader | 返回上述三元组；TASK-003 同步 node/peer 测试及 StateMachine 文件内 new 调用 |

上述跨模块操作均为 pub(crate) 模块出口，不从 lib.rs 导出。无批量 Region 构造器/测试替身。create_peer/add_peer 由 bootstrap 与 crate 内测试调用；Server::bind 构造上下文后调用 bootstrap(ctx)。新增 router → node::GlobalCtx 只读配置数据许可，按 Config Spec CFG-09 在 TASK-002 更新白名单；其余装配依赖不扩大。

S6：node.member_id 配置与 proto member_id 字段不改名；分别在装配和服务适配边界与 store_id 映射。CommandMeta 不更名、不新增身份检查。内部变量更名用可用 LSP；修改出口前核对 references。

## 装配与输入

S7：StoreMeta::add_region 在写入 map 前校验：ID 不是 0/u64::MAX、尚不存在；范围有限、非空且与已有描述不重叠。失败不覆盖原条目。全部描述添加完成后才共享 GlobalCtx；其他组件消费这些保证，不重验描述。Config 仍为可信部署 schema，目录 fresh 由操作者保证。

S8：NodeStorage::new 返回空节点，此时即使元数据存在 Region，路由仍未命中。启动调用方按唯一描述串行调用 create_peer，再调用 add_peer；不得对同一 ID 重复或并发创建 writer，也不得添加其他 NodeStorage 创建的 Peer。create_peer 完成单 voter 初始化与读屏障就绪，不登记；add_peer 只登记，不初始化 Raft。仅全部描述均已登记且可服务时 bootstrap 才成功，Server 才 listen。重复登记返回错误，旧实例继续存在且可服务。

## 请求行为

S9：转换失败保持 InvalidArgument；缺失/0/未知 Region 保持 Unavailable。已解析 Peer 首先守住 route.region_id == self.region_id，再在 admission 前检查范围。路由不一致继续 RegionMismatch/Internal。

S10：Txn 使用 command.key；Range 使用 command.range().full()，而非 local()。有限区间要求完整包含，点查要求 start <= key < end。拒绝越界、不裁剪、不跨组转发；被拒写不推进业务 revision。业务请求形状仍只由现有转换器/Command 构造负责。

S11：响应 cluster_id/store_id 来自共享 StoreMeta，wire member_id=store_id。响应 region_id 来自成功精确派发且被 Peer 核对的 CommandMeta；Range、Txn 外层及嵌套结果头保持一致。没有成功结果时不构造成功响应头。MVCC 与 Raft outcome 不增加路由身份。

S12：revision 按组独立，不能跨组比较。保留读屏障、apply 前后可见性和 admission 后 OutcomeUnknown 语义，不因元数据改造引入全局锁或节点级写序列。

## 生命周期

S13：NodeStorage::shutdown 关闭 Router 派发与所有 Peer admission，等待项目完成任务实际终结。成功创建组随后等待 OpenRaft core/tick、StateMachine 释放通知，并以关闭后的 is_initialized() 观察 core 停止原因；Stopped 为预期，其他可观察 Fatal 返回错误。不得因一组错误跳过其余组。不承诺库 SM worker JoinHandle 已 join，不声称捕获全部内部错误。

S14：重复/并发 shutdown 等待同一个完整关闭结果，发起等待者取消不能丢失收束能力。guard 属于 worker 持有的 StateMachine，通知发生在独占 writer 与自身引用释放后；外部 Reader 持有不可变视图可以继续存在。Raft::new 返回 Err 时内部 tick 只有库 Drop 取消保证，不声称已 join；initialize/就绪失败时已持 Raft，必须显式关闭并等状态机释放。bootstrap 收回新建未登记实例及已登记组，Server::bind 处理最终 listen 失败；重复登记已登记 clone 不能关闭旧 core。DB 释放须额外 drop NodeStorage/SharedStorage 等持有者，无目录删除或恢复承诺。

S15：关闭前已 resolve 但未 admission 的请求可被拒绝；已入队请求仍由完成任务持 permit，不以超时/取消或 drop clone 冒充排空。关闭只读探测限于库 shutdown 之后，不能向运行中 core 增加业务命令；不新增超时/强杀/依赖或全局 runtime 追踪器。

## 兼容性与限制

- 本轮 /registry/ 范围包含健康检查 key /registry/health，不包含 compact_rev_key；后者拒绝，不设置特殊路由。
- 上述对既有任意单点 key 行为的收紧已经随 ADR-032 获用户批准；不据此宣称 Kubernetes 全调用面已验证兼容。
- 已有 Command 只支持单资源范围；一个大 Region 不代表新增全 /registry/ LIST。
- 未来窄 Region 对不带尾斜杠的资源根 LIST 是否包含，由 full 区间决定；不更改 command 正规化来掩盖不匹配。
- RocksDB 共享造成共享性能/故障域；不宣称两组性能独立。

## 文件落点与职责

- server/src/node.rs：GlobalCtx 中 Config/StoreMeta、StoreMeta 添加 API、空节点/创建/登记、按已给描述 bootstrap 与收尾；不访问 raft 内部。
- server/src/peer.rs：元数据消费、边界检查、组关闭；不改 MVCC。
- server/src/router.rs：注册唯一性、派发关闭；不按 key 重路由。
- server/src/service.rs、service/kv.rs：响应身份和错误映射。
- server/src/server.rs：bind 由 Config 准备 StoreMeta/GlobalCtx、预留端口、调用 node::bootstrap(ctx)；服务结束及 listen 失败后关闭节点，不直接管理 Peer。
- server/src/command/kv.rs：只读依据，复用 KeyRange、ValidatedRange::full、TxnCommand::key。
- server/tests/server.rs 与上述模块内 tests：有行为价值的回归；不为字段拷贝/getter 添加测试。

## 技术栈、命令与风格

Rust 2024；OpenRaft =0.9.25（storage-v2、serde）；现有 Tokio/tonic/rust-rocksdb，不新增依赖。保留模块名.rs、中文文档、test_<场景>_<行为> 命名。最终 Peer::new(region_id, Arc::clone(&ctx), raft, view_reader, sm_released) 注入运行依赖，不注入容量或服务定位器。

仓库根执行：

```sh
cargo check -p server
cargo test -p server --lib
cargo test -p server --test server
cargo fmt --all -- --check
cargo clippy -p server --all-targets -- -D warnings
cargo run -p server
```

运行 server 前按 server/config/config.toml 准备空或不存在的数据目录；不得对用户既有目录执行清理。验证需使用唯一临时目录与端口，并显式关闭服务。

## 验收与门禁

[任务表](../tasks/todo.md) 是 AC 唯一正文来源，各 Contract 映射 S1—S15 到具体行为证据。必须有单组真实 gRPC smoke、两组组内 revision/路由隔离、范围拒绝、重复注册以及部分失败/关闭证据。字段值和 Arc 地址断言不能替代行为证明。

生命周期仍按 S13—S15 实现；保留正常退出、重复/并发关闭、取消等待者、状态机释放及真实端口冲突等行为验证。用户已撤销本轮通过人为制造创建/初始化/应用/登记/listen/serve 错误实现全分支故障覆盖的要求；删除对应专用开关与测试，不将此前覆盖结果冒充当前保留测试。既有并发时序 gate 不制造错误，不属于本次新增故障计划。

新增构造/添加验收：空 NodeStorage 对已描述 ID 返回 Unavailable；create_peer 后仍不能路由；add_peer 后才可真实写读。重复登记用同一实例的克隆验证原实例仍可服务；不得仅断言 map 长度或函数调用次数。

TASK-001 元数据、TASK-002 Config/管理接口均沿 r4 阶段输入；TASK-003 按 r5 增加生命周期 receiver 并迁移全部调用。原输入见基线快照；TASK-002 不提前实现 TASK-003。后续验证消费最终五参数 Peer 与资源级保证。

始终：复用既有范围与完成任务语义；串行代码写入。先批准：ADR-032、本文、Plan/Task；随后逐份 Contract 核验 READY。永不：动态 Peer 通信、恢复兜底、静默裁剪、跨模块内部依赖、修改封版历史以伪造当前设计。
