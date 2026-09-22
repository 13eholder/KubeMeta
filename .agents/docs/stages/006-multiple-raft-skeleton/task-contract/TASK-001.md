# Task Contract：共享元数据与响应身份

## Status

COMPLETED

修订 r4；2026-09-22 由 MetaIdentityWriter 实现并补强同实例证据，MetaIdentityReviewer 复核通过，Main 完成聚焦测试与编译验收。代码写权限已交回；本完成不授权提交或封版。

## Task

- ID：TASK-001
- Source：[父 Task r4](../tasks/todo.md)，标题 TASK-001：共享元数据与响应身份。
- Result：交付父 Task 的 AC-01、AC-02，不扩展相邻职责。

## Authority Sources

- Repository policy：仓库已加载规则；[模块边界](../../../architecture/module-boundaries.md)、[委派规范](../../../conventions/delegation.md)、[测试规范](../../../conventions/testing.md)。
- ADR：[ADR-031 r1](../docs/adr/ADR-031-store-meta-and-region-ownership.md)、[ADR-033 r1](../docs/adr/ADR-033-construction-and-resource-registration.md)、[ADR-034 r1](../docs/adr/ADR-034-single-config-in-global-context.md)、[ADR-032 r4](../docs/adr/ADR-032-bootstrap-routing-and-shutdown.md) 均已接受。
- Spec：[主 Spec r4](../spec/multiple-raft-skeleton.md)，S1、S5—S7、S11；[Config Spec r1](../spec/shared-config.md) 的最终配置接口由 TASK-002 交付。
- Depends on：无前序实现任务。
- Input Revisions：ADR-031/033/034 r1，ADR-032/主 Spec/Plan/父 Task r4，Config Spec r1，2026-09-22 用户批准。源码 SHA-256：node.rs=`e20cd30ad05ad995e4dbdb7a4450be9587e804573bfae949ceb6dc49343f56ab`；peer.rs=`e6991106aee75e48e1c7fcfd84beb2c3ad5001fb85347895de3642ab25b20098`；service.rs=`0d9c8d88f231804edb59229316310a1ed7af24bf5cac4a7393f5b9e2cbe7b1c9`；service/kv.rs=`92cf6ee0222089973f62a2015ecdb893c6c34277bf4f188706aa3a3c610075f4`（均相对 server/src）。
- 阅读顺序：适用仓库规则 → 上述 architecture/conventions → ADR → Spec → 父 Task → 本 Contract → Change Targets。内部只读授权：command/kv.rs、raft.rs、raft/state_machine.rs、raft/rocksdb.rs、raft/log_store.rs、现有 service/kv/convert.rs；仅用于理解边界，不允许跨模块调用这些内部路径。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-001/AC-01 | C1、C2 / P1 | V1 |
| TASK-001/AC-02 | C3 / P2 | V2 |

## Change Targets

### C1：元数据和节点身份
- File：server/src/node.rs（修改）。
- Type / Structure：GlobalCtx、NodeStorage；拟新增 StoreMeta、RegionMeta；删除 StoreIdentity。
- Function / Method：NodeStorage::new、identity、alloc_region_id、build_raft、test_support::configs、test_support::raft_and_reader；拟新增 store_meta、StoreMeta::new/add_region/regions。
- Current Behavior：节点保存单个 region_id，GlobalCtx 保存独立身份，计数器从 1 开始。
- Target Behavior：按 S5—S7 先创建空 StoreMeta、逐项 add_region 后共享；描述校验只在 add_region 建立，失败不修改 map；去除单 Region 身份与计数器。旧 NodeStorage 构造仅作为本任务中间态保留，TASK-002 替换为分离接口；不得新增批量构造器。
- Interface：I1。

### C2：Peer 消费共享上下文
- File：server/src/peer.rs（修改）。
- Type / Structure：Peer 与 tests 中的 GlobalCtx 构造。
- Function / Method：Peer::new、tests::peer（现有 helper）。
- Current Behavior：ctx 未消费、测试直接构造 cluster/member 字段。
- Target Behavior：共享唯一 StoreMeta，实例 region_id 必须存在；不复制 map，不新增范围检查（交 TASK-002）。
- Interface：I2。

### C3：响应身份
- File：server/src/service.rs、server/src/service/kv.rs（修改）。
- Type / Structure：KvStore（删除 identity 字段）。
- Function / Method：response_header、KvStore::new、Kv::range、Kv::txn、range_response、txn_response。
- Current Behavior：构造服务时缓存固定 Region 身份。
- Target Behavior：从 NodeStorage 借用 StoreMeta，使用成功派发的请求 Region 填写外层/嵌套响应；不改变 outcome 与 proto。
- Interface：I3。

## Preconditions

- 上游文档已获用户批准，无前序实现依赖；本契约 READY 输入已由主模型核验。源码变化与记录不符时先报告，不猜测前置条件。
- 部署配置由部署方保证，目录 fresh；Command 形状由现有转换层建立。执行者不增加重复 validation 或恢复 fallback。

## Postconditions

- P1：父 AC-01 对应 Change Targets 可观察行为成立，证据按映射记录。
- P2：父 AC-02 对应 Change Targets 可观察行为成立，没有扩大接口或改变其他组/层职责。

## Owns

元数据类型、GlobalCtx 注入与响应身份切换。

## Does Not Own

Peer 创建/登记分离及调用方迁移、范围拒绝、整体关闭，分别属于后续任务；本任务拥有 StoreMeta 添加与描述校验，不交给下游重复实现。

## Invariants

- ADR-031：唯一 StoreMeta 经 Arc<GlobalCtx> 共享；每 Store 每 Region 至多一个副本；生产一个组，无 Peer 通信。
- Spec S12/S15：组内 revision、线性读及入队后 permit 归属不变；取消不撤销已接纳工作。
- 模块边界：只使用所属模块根出口；内部读取授权不产生依赖许可。

## Interfaces

- I1：StoreMeta::new(u64, u64) -> Self；add_region(&mut self, u64, RegionMeta) -> anyhow::Result<()>；regions(&self) -> &BTreeMap<u64, RegionMeta>；NodeStorage::store_meta(&self) -> &StoreMeta。字段按 Spec，map 私有。identity/alloc_region_id 删除；本任务暂不切换旧 NodeStorage::new 签名，TASK-002 完成最终签名及调用方原子迁移。受影响调用方：service/kv.rs 的 KvStore::new、Kv::range/txn；peer.rs 的 tests::peer；node.rs 的 test_support，全部使用 StoreMeta 添加 API，不直接注入 map。
- I2：本任务暂保留 Peer::new 的既有 permits 参数和无 Config 的 GlobalCtx 中间态，只迁移 store_meta；TASK-002 原子加入 Config、删除 permits 参数并迁移全部初始化点，不在本任务预置未消费字段。不得加入 Peer 通信接口。
- I3：response_header(&StoreMeta, u64, i64, u64) -> ResponseHeader；range_response(&StoreMeta, u64, RangeOutcome) -> RangeResponse；txn_response(&StoreMeta, u64, TxnOutcome) -> TxnResponse。调用方为 Kv::range/txn 与这两个转换函数。
- Consumes：现有 NodeConfig.member_id、command::KeyRange、RangeOutcome/TxnOutcome。
- Produces：共享元数据与响应身份，无配置/wire 迁移。

## Allowed

- 仅修改 C1—C3 四个文件及其既有 tests；允许新增局部私有 helper。
- 函数内部算法、私有 helper 与局部命名由执行者决定；不得以细节自由改变已批准语义。
- 每次只有一个代码写者；跳过格式化器、lint 和项目全量测试，中间只运行 Verification 指定的聚焦验证；TASK-004 由主模型统一执行最终检查。

## Ask First

- 修改 Change Targets 以外路径、修改公开签名或增加依赖；需要额外测试文件/领域知识文档时先申请精确写权限。

## Forbidden

- 自动分配全局 revision、动态 Region RPC、Peer 消息总线、持久目录/恢复、proto/config 兼容 shim。
- 修改 vendor/生成文件或封版历史；把 DRAFT 当 READY；测试失败时削弱断言或吞掉错误。

## Verification

- V1：C1/C2/P1 → node 内拟新增 test_region_descriptors_invalid，验证 add_region 拒绝重复/非法/重叠描述，失败后已有描述仍能用于合法组装配，不能仅断言字段拷贝。cargo test -p server --lib node::；cargo test -p server --lib service::kv::tests::test_kv_txn_range。审阅只有一个共享 StoreMeta、描述修改经公开 API、没有计数器；不宣称本中间态 NodeStorage 已完成分离。
- V2：C3/P2 → cargo test -p server --test server test_server_routing_header；根头未读字段行为不变，成功响应节点/Region 正确；检查 Txn 嵌套头。cargo check -p server 通过。不得添加 getter/字段拷贝测试。

## Required Evidence

已完成：修改 server/src/node.rs、peer.rs、service.rs、service/kv.rs；新增 StoreMeta/RegionMeta、add_region/regions/store_meta，删除 StoreIdentity/节点单 Region 字段/计数器；响应按成功派发 Region 与共享身份组装。生产私有 helper 为 region_bounds；测试 helper interval/route/far_deadline/put_txn/shared_meta。接口与 Contract I1—I3 一致，最终 Config/空构造仍留 TASK-002。

AC-01/V1：Main 执行 `cargo test -p server --lib node::` 通过 1 项；按 reviewer 意见补同一失败过的 StoreMeta 经 log_store(7)/Peer(7) 真实 Txn/Range 后再次通过。AC-02/V2：`cargo test -p server --lib service::kv::tests::test_kv_txn_range` 1 项通过；`cargo test -p server --test server test_server_routing_header` 1 项通过；`cargo test -p server --lib peer::` 2 项通过；`cargo check -p server` 通过。MetaIdentityReviewer 最终确认 V1 字面证据与实现均通过，未自称运行测试。

代码/接口 deviation：none。执行范围记录：实现者返工报告额外只读 mvcc/backend/prefix.rs、backend.rs 以核对测试 key 的既有行为，超出原列明内部读取范围；无写入/新跨模块依赖，Main记录此偏离，后续委派不得自行扩读。上游假设冲突：none。初次两段式 V1 证据不足已在原任务内修正，不留未验收项。

## Stop Conditions

- 上游版本变化、依赖未完成、内部类型/接口与本文不符。
- 必须越权写文件、引入新协议/范围例外、改变用户已确定前提才能完成。
- 无法证明 admission/关闭资源语义，或特殊 key 的真实使用与批准范围冲突；停止并报告具体符号和最小所需裁定。
