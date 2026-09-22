# Task Contract：集合装配与范围约束

## Status

COMPLETED

修订 r4；2026-09-22 ConfigAssemblyWriter 完成并修正同任务偏离，ConfigAssemblyReviewer 独立复核代码正确，Main 聚焦验证通过。代码写权限交回，临时 smoke 已移除。生命周期仍由 TASK-003 按用户 ADR-035 实现；不提交。

## Task

- ID：TASK-002
- Source：[父 Task r5](../tasks/todo.md)，TASK-002 AC-01—04 未随生命周期修订改变，沿已批准 r4 阶段接口执行。
- Result：交付 AC-01—04；共享 Config 与分离构造在本任务一次迁移，不另建重叠写权限。

## Authority Sources

- Repository policy：仓库已加载规则；[模块边界](../../../architecture/module-boundaries.md)、[委派规范](../../../conventions/delegation.md)、[测试规范](../../../conventions/testing.md)。
- ADR：[ADR-031 r1](../docs/adr/ADR-031-store-meta-and-region-ownership.md)、[ADR-033 r1](../docs/adr/ADR-033-construction-and-resource-registration.md)、[ADR-034 r1](../docs/adr/ADR-034-single-config-in-global-context.md)、[ADR-032 r4](../docs/adr/ADR-032-bootstrap-routing-and-shutdown.md) 均已接受；本任务不实现 D4 的生命周期细节。
- Spec：[主 Spec r4 阶段快照](../verify/baseline-spec-r4.txt) S2、S7—S10、S12；[Config Spec r1 阶段快照](../verify/baseline-config-r1.txt) CFG-01—09。主 Spec r5 的生命周期 receiver 由 TASK-003 迁移，不扩大本任务。
- 接口补齐：Main 根据既有 server 白名单确认 RegionMeta::interval(Bytes,Bytes)->Self 值构造出口，见主 Spec r5 表；此补齐不引入 r5 的生命周期 receiver。执行者原先未请求即新增已记录为过程偏离，后续不得自行扩大接口。
- Depends on：TASK-001 已 COMPLETED，Main聚焦测试及独立审阅通过；其证据见前序 Contract。
- Input Revisions：ADR-031/033/034 r1，ADR-032/主 Spec/Plan/父 Task r4，Config Spec r1，2026-09-22 用户批准。基线 SHA-256（相对 server/src）：node.rs=`87fe8d0294180f5e768784c73147affee3ef53eafdf5638d982bf12b8f2d1556`；router.rs=`fcabce9476a6820d996406fd57f430915d47055693c5950568b4599b81147138`；peer.rs=`7cf270625b702bc8b8ca46b75118af35729ed2f3b3d2d1dad2c41ccc67e9e53b`；service.rs=`1499978984c5d2651a38ed414ea7d6f40a8f0996c0a3e266499e8be0a37c01a9`；server.rs=`0e116694994ed24a44958550864285a95d099d5189b246ce187262bfd5dea0d6`；service/kv.rs=`82584575c6d958363b3778d92e1e5e1745071c068e3af723251a4ac2d8b130ec`；module-boundaries.md=`45c5310feb1c3e914ab9ecfd1e7ab83789be2f491d6dc5ec0ea44fe4df3ef557`。
- 阅读顺序：适用仓库规则 → 上述 architecture/conventions → ADR → Spec → 父 Task → 本 Contract → Change Targets。内部只读授权：command/kv.rs、raft.rs、raft/state_machine.rs、raft/rocksdb.rs、raft/log_store.rs、现有 service/kv/convert.rs；仅用于理解边界，不允许跨模块调用这些内部路径。
- 配置专属只读授权：server/src/config.rs、server/src/bin/server.rs，核对 schema/default 与唯一 load；不修改解析器或进程 CLI。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-002/AC-01 | C1、C2 / P1 | V1、V3 |
| TASK-002/AC-02 | C3 / P2 | V2 |
| TASK-002/AC-03 | C1、C2、C4 / P3 | V3 |
| TASK-002/AC-04 | C1、C2、C4、C5 / P4 | V4 |

## Change Targets

### C1：构造、创建与登记分离
- File：server/src/node.rs（修改）。
- Type / Structure：NodeStorage、GlobalCtx、RegionMeta；消费 StoreMeta。
- Function / Method：NodeStorage::new；拟新增 create_peer、add_peer、自由函数 bootstrap、RegionMeta::interval；test_support::configs/raft_and_reader。
- Current Behavior：NodeStorage 构造隐式装配单组。
- Target Behavior：GlobalCtx 新增完整 Config；new 仅接收 ctx/storage 构造空 Router，不存容量/子配置。bootstrap(ctx) 从唯一 Config 读取目录，消费共享前已完成的 Region 描述；create_peer 只创建，add_peer 只登记。test_support::configs 改为返回 Config，调用方同步迁移。
- Interface：I1。

### C2：注册唯一性
- File：server/src/router.rs、server/src/peer.rs（修改）。
- Type / Structure：Router、Peer；删除 RouterConfig 与 Router.command_timeout 字段；拟新增 RegisterError。
- Function / Method：Router::new/register/txn/range；拟新增私有 Router::command_timeout；Peer::new、拟新增 region_id；全部 node/test 调用方。
- Current Behavior：独立 region_id 参数，重复插入覆盖旧实例。
- Target Behavior：Router::new(ctx) 空构造；私有 command_timeout() 按需读 Config，两条派发路径保留原 deadline 起点；Peer::new 从 Config 自建独立 semaphore，不接收容量或 permit；register 取 Peer ID 拒绝重复、不覆盖旧实例。
- Interface：I2。

### C3：范围拒绝
- File：server/src/peer.rs、server/src/service.rs（修改）。
- Type / Structure：PeerError。
- Function / Method：Peer::txn、Peer::range、service::peer_status。
- Current Behavior：仅检查 Region ID，不检查 key 所属范围。
- Target Behavior：按 S9/S10 在 admission 前检查 full key/区间；KeyOutOfRegion 映射 FailedPrecondition；不重做 Command 正规化、不裁剪。
- Interface：I3。

### C4：构造调用方切换
- File：server/src/server.rs、server/src/service/kv.rs（后者仅 tests::store，修改）。
- Type / Structure：Server；Kv 测试装配。
- Function / Method：Server::bind、service::kv::tests::store。
- Current Behavior：调用旧 NodeStorage::new(NodeConfig, StorageConfig).await。
- Target Behavior：Server::bind(Config) 共享前由 Config 身份构建 StoreMeta 并添加固定描述，然后构造唯一 GlobalCtx，从中读取监听地址；预留端口后调用 bootstrap(ctx)，最后 listen。tests::store 也从完整 Config 构造一致上下文，不 clone 子配置或自行解析文件。
- Interface：I4。

### C5：配置消费依赖许可
- File：.agents/docs/architecture/module-boundaries.md（修改）。
- Type / Structure：不适用；“允许依赖与装配白名单”的 router/peer/node/server 行。
- Function / Method：不适用。
- Current Behavior：router 不允许依赖 node，peer 只消费既有共享数据。
- Target Behavior：按 CFG-09 明确 router → node::GlobalCtx 只读超时与 peer 只读容量/描述，禁止反向装配；删除 RouterConfig 出口描述。与代码同任务更新，不等 TASK-005 再追认。
- Interface：I5。

## Preconditions

- 上游已获用户批准，TASK-001 已验收；本任务只交付配置/管理/范围中间态，不借执行扩展尚未 READY 的生命周期接口。
- 部署配置由部署方保证，目录 fresh；Command 形状由现有转换层建立。执行者不增加重复 validation 或恢复 fallback。

## Postconditions

- P1：父 AC-01 对应 Change Targets 可观察行为成立，证据按映射记录。
- P2：父 AC-02 对应 Change Targets 可观察行为成立，没有扩大接口或改变其他组/层职责。
- P3：构造/创建不产生 Router 可达实例，只有显式添加才改变可派发状态；全部旧调用方已迁移。
- P4：CFG-01—09 的唯一配置、按需读取、独立运行资源和权限成立；无长期配置副本/字段缓存，Config schema 与默认值保持。
- 中间态边界：本任务不交付 S8 的就绪与 S13—S15 的收尾；这些由 TASK-003 验收。本任务完成不等于 Stage 可发布，也不得声称装配失败已完成任务收束。

## Owns

集合装配、共享 Config 的注入与全部消费者迁移、注册唯一性、范围错误和精确配置数据依赖许可。

## Does Not Own

StoreMeta 描述合法性校验（已由 TASK-001 建立）、状态机算法、Command 形状扩大、关闭收尾及恢复。

## Invariants

- ADR-031：唯一 StoreMeta 经 Arc<GlobalCtx> 共享；每 Store 每 Region 至多一个副本；生产一个组，无 Peer 通信。
- Spec S12/S15：组内 revision、线性读及入队后 permit 归属不变；取消不撤销已接纳工作。
- 模块边界：只使用所属模块根出口；内部读取授权不产生依赖许可。

## Interfaces

- I1：GlobalCtx 新增 config: Config；NodeStorage::new(Arc<GlobalCtx>, SharedStorage) -> Self；async create_peer(&self,u64) -> anyhow::Result<Peer>；add_peer(&self,&Peer) -> Result<(),RegisterError>；async bootstrap(Arc<GlobalCtx>) -> anyhow::Result<NodeStorage>；test_support::configs() -> Config。消费 TASK-001 的 StoreMeta 接口，不接受 RouterConfig/容量/Region 列表。
- I1 补充：RegionMeta::interval(start: bytes::Bytes, end: bytes::Bytes) -> Self 仅包装 KeyRange::Interval{start,end:Some(end)}，不校验、不登记。调用方 server.rs::Server::bind 和 service/kv.rs::tests::store；保持 server 不依赖 command，范围不变量仍仅在 add_region 建立。
- I2：Router::new(Arc<GlobalCtx>) -> Self；拟新增私有 command_timeout(&self) -> Duration；register(&self,Peer) -> Result<(),RegisterError> 和 DuplicateRegion(u64)；Peer::new(u64,Arc<GlobalCtx>,Raft,ViewReader) -> Self；region_id(&self)->u64。删除旧配置/permit参数及全部调用，不留兼容构造器。add_peer 仍借用句柄，不关闭调用方 Peer。
- I3：PeerError 新增 KeyOutOfRegion；txn/range 签名及既有错误保持，peer_status 新分支。service/kv.rs 已通过 peer_status 消费，无新增协议结构。
- I4：Server::bind(Config) 公开签名保持；共享前构造 StoreMeta/GlobalCtx 后调 bootstrap(ctx)；tests::store 同步。Config::load/new/from_toml 保持，无新增解析入口，不新增 server → peer/router/raft 依赖。
- I5：CFG-09 的模块数据出口许可；只允许职责相关字段读取，不扩展为任意 node/config 内部访问或反向调用。
- Consumes：TASK-001 的共享元数据；TxnCommand::key 与 RangeCommand::range().full()。
- Produces：可分步管理的空节点/Peer 创建/登记接口、固定组编排与范围拒绝。

## Allowed

- 仅修改 C1—C5：六个代码文件 node.rs、router.rs、peer.rs、service.rs、server.rs、service/kv.rs（仅 tests::store），以及 module-boundaries.md 指定白名单行；允许源文件内相关测试。它们是同一个上下文/构造接口的原子切换，不保留 shim。
- V4 一次性 smoke 仅临时放入已有 server/src/router.rs 的 cfg(test) 内，完成后移除这次新增临时用例并保留输出，不创建额外测试文件。测试专属授权可用 config::Config、node 根的元数据/管理/test_support、raft 根的 SharedStorage、peer 根的 Peer 与明确例外 peer::test_gate；禁止访问其他内部模块或修改 test_gate 实现。
- 函数内部算法、私有 helper 与局部命名由执行者决定；不得以细节自由改变已批准语义。
- 每次只有一个代码写者；跳过格式化器、lint 和项目全量测试，中间只运行 Verification 指定的聚焦验证；TASK-004 由主模型统一执行最终检查。

## Ask First

- 修改 Change Targets 以外路径、修改公开签名或增加依赖；需要额外测试文件/领域知识文档时先申请精确写权限。

## Forbidden

- 自动分配全局 revision、动态 Region RPC、Peer 消息总线、持久目录/恢复、proto/config 兼容 shim。
- 修改 vendor/生成文件或封版历史；把 DRAFT 当 READY；测试失败时削弱断言或吞掉错误。
- 缓存 command_timeout/容量/子配置、组件 Config::load、Config 热更新/全局变量、注入外部 semaphore 绕过 Config、修改 TOML schema/default 或新增配置校验。

## Verification

- V1：C1/C2/P1 → Router 模块拟新增 test_duplicate_region_preserves_peer，以同一已登记 Peer 的克隆重复登记，返回错误后原组仍可读写，不能创建第二套同 Region writer。cargo test -p server --lib router::；cargo test -p server --lib node::。描述拒绝复用 TASK-001 证据，不另写一套验证逻辑。
- V2：C3/P2 → peer 模块新增 test_region_bounds（拟新增）：左边界接受、右边界点拒绝、区间终点等于右界接受、越界区间拒绝；拒绝写后读取证明数据和 revision 未变。cargo test -p server --lib peer::；service 错误映射检查 FailedPrecondition，不钉错误文案。审阅只读取 full，不重做 conversion，不添加特殊 key 绕过。
- V3：C1/C2/C4/P3 → node 内拟新增 test_peer_registration_visibility：元数据已描述但空节点请求 Unavailable；create_peer 后仍 Unavailable；add_peer 后真实写读成功。cargo test -p server --lib node::；cargo test -p server --lib service::kv::tests::test_kv_txn_range；cargo check -p server。前者证明分离，Kv 真实单组写读证明 bootstrap 调用方迁移；检查 new/create_peer 未登记、add_peer 未创建 Raft、无旧构造或批量替身。
- V4：C1/C2/C4/C5/P4 → 在上述授权 cfg(test) 落点用真实 Raft+gate 一次性执行 Config Spec 验收：500ms/20000ms 配置对比各请求起点后 2s 观察界，排除硬编码默认/统一超时；容量 1/2 各挂首笔、比较第二笔 admission。admission/AtDelivery 前置不满足不得算成功；所有结果分支清理 gate/任务，删除临时用例并留存命令输出。cargo test -p server --test server test_bind_conflict 保持；cargo check -p server。另人工核对唯一 load、所有调用迁移、无配置缓存及白名单同步。永久跨实例回归归 TASK-004。

## Required Evidence

已完成 C1—C5：六源码与 module-boundaries 的配置数据白名单；新增/变更 GlobalCtx.config、空 NodeStorage/new/create_peer/add_peer/bootstrap、Router 私有 command_timeout 与拒重复 register、Peer 借用点/范围门禁、自建 semaphore、Server 配置上下文准备与 Kv 测试装配。私有 helper 包括 region_bounds/ensure_point_in_region/ensure_range_in_region；补充值构造 RegionMeta::interval 已由 Main 纳入契约。

Main 实跑：`cargo check -p server` 通过；node:: 2 项、router:: 3 项（含 test_smoke_command_timeout 和 test_smoke_admission_permits）、peer:: 3 项、test_kv_txn_range 1 项、test_bind_conflict 1 项全部通过。删除临时 smoke/helpers/import 后，router:: 永久测试 1 项与 cargo check 再次通过；删除旧 message 文案断言后，service::tests::test_peer_errors_map_to_grpc_status 1 项通过。

AC-01/03：空节点/创建后仍不可路由、添加后真实读写与同 clone 重复拒绝均通过；AC-02：范围上下界/拒绝无 revision 副作用及 FailedPrecondition 通过；AC-04：500ms/20000ms 与容量1/2临时场景实际通过，源码审阅确认无配置缓存/多处解析、全消费者与白名单一致。ConfigAssemblyReviewer 最终 correct；仅 P3 活文档错误映射枚举缺新项，明确交 TASK-005/AC-01 补齐，不阻塞本任务代码验收。

过程偏离：最初额外构造第二个同Region测试实例（已按Main要求删除）；事前未申请新增 interval 出口（Main按既有白名单补齐Spec/Contract后验收）；白名单三行误删（已恢复）、就绪注释夸大（已改为实际初始化）、不必要 Bytes clone（已改借用）、旧文案断言（已删除）。最终代码无未解决偏离，未修改配置schema/依赖/恢复语义。所有临时 smoke 已撤出。

## Stop Conditions

- 上游版本变化、依赖未完成、内部类型/接口与本文不符。
- 必须越权写文件、引入新协议/范围例外、改变用户已确定前提才能完成。
- 无法证明 admission/关闭资源语义，或特殊 key 的真实使用与批准范围冲突；停止并报告具体符号和最小所需裁定。
