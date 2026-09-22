# Task Contract：多组隔离与端到端验证

## Status

COMPLETED

修订 r5；2026-09-22 TASK-001—003 已验收，上游已获用户批准。Main核验最终生命周期接口、测试权限与输入指纹，允许执行四个测试落点及下述隔离 smoke，不修改生产逻辑、不提交。

## Task

- ID：TASK-004
- Source：[父 Task r5](../tasks/todo.md)，标题 TASK-004：多组隔离与端到端验证；本任务 AC 编号不变。
- Result：交付父 Task 的 AC-01—03，包含配置消费与实例隔离证据，不扩展生产职责。

## Authority Sources

- Repository policy：仓库已加载规则；[模块边界](../../../architecture/module-boundaries.md)、[委派规范](../../../conventions/delegation.md)、[测试规范](../../../conventions/testing.md)。
- ADR：ADR-031/033/034 r1、ADR-032 r4 与 [ADR-035 r1](../docs/adr/ADR-035-resource-level-shutdown.md) 均已接受，生命周期以资源级收束为准。
- Spec：[主 Spec r5](../spec/multiple-raft-skeleton.md) S1—S4、S7—S15；[Config Spec r2](../spec/shared-config.md) 配置规则/场景不变，仅同步 lifecycle receiver。
- Depends on：TASK-003 已 COMPLETED，独立 reviewer 收口与 Main 聚焦/集成验证通过。
- Input Revisions：ADR-035 r1、主 Spec/Plan/父 Task r5、Config Spec r2；源码 SHA-256：node.rs=`97a782d4923d08747de52aeb0383e3526e60b417430621c9109e5130198fd2df`；router.rs=`a5607d9d358e0eb3351fa5284f816d101d25e050909cb7e0d87befdc40b6378b`；service/kv.rs=`de4d3741667939fc8596c9c66a42bf93775f38e1c61e8b5508d9f2b123db6106`；server/tests/server.rs=`47fa50ce6fe1da19207310bfe9c4bf82b19be4fbae50400b9ca839f0dc4186b7`；只读 peer.rs=`c1efd69ffb7b70077efc2d7db20c846b459b10abd0bad0738280aa9158756cac`、raft/state_machine.rs=`e254c97791ed1479a937d5b745dad0f58312c9c3a1f39fd2c7125085ce4a963a`。
- 阅读顺序：适用仓库规则 → 上述 architecture/conventions → ADR → Spec → 父 Task → 本 Contract → Change Targets。内部只读授权：command/kv.rs、raft.rs、raft/state_machine.rs、raft/rocksdb.rs、raft/log_store.rs、现有 service/kv/convert.rs；仅用于理解边界，不允许跨模块调用这些内部路径。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-004/AC-01 | C1 / P1 | V1、V3 |
| TASK-004/AC-02 | C2 / P2 | V2、V3 |
| TASK-004/AC-03 | C2、C3 / P3 | V2、V4 |

## Change Targets

### C1：两组行为证明
- File：server/src/node.rs、server/src/service/kv.rs（只修改 cfg(test)）。
- Type / Structure：现有 tests/test_support；拟新增行为用例。
- Function / Method：拟新增 test_multiple_regions_isolated、test_multiple_regions_response_identity。
- Current Behavior：现有验收主要覆盖单 Region。
- Target Behavior：完整 Config 构造每节点唯一 GlobalCtx，StoreMeta 共享前添加两个不重叠描述；用空 new(ctx,storage) 后逐项 create_peer/add_peer。验证独立 revision、错投无污染及响应身份；显式关闭。不注入子配置、permit、批量 Region 列表。
- Interface：I1。

### C2：真实 gRPC 与回归
- File：server/tests/server.rs（修改现有受影响用例，必要时添加行为边界用例）。
- Type / Structure：现有服务集成测试，不新增外部 API。
- Function / Method：test_server_txn_range、test_server_routing_header、start_server 及拟新增 test_server_region_bounds。
- Current Behavior：单组读写、请求头、并发已有覆盖。
- Target Behavior：保留现有已承诺语义，更新本轮批准的范围错误与关闭断言；执行真实单组 gRPC smoke 并保存实际输出，不以纯 mock 或字段拷贝断言代替。
- Interface：I1。

### C3：共享配置行为回归
- File：server/src/router.rs（仅 cfg(test) 修改），配合 C1/C2 测试落点。
- Type / Structure：拟新增 router::tests；不修改生产结构。
- Function / Method：拟新增 test_config_deadline、test_config_instances_isolated；复用 peer::test_gate 与 node::test_support 公开测试辅助。
- Current Behavior：尚未验证 Config 经共享上下文控制真实 deadline/admission。
- Target Behavior：遵循 Config Spec CFG-03/04 的 gate 场景，非默认超时/容量实际生效，不同上下文互不影响；取消入队请求不提前归还容量。不比较缓存字段、Arc 地址或源码。
- Interface：I1，不新增生产接口。

## Preconditions

- 上游与前序已经批准并验收，当前 READY 只开放测试与独立运行验证；生产问题必须回报 Main，不能借测试任务修改生产实现。
- 部署配置由部署方保证，目录 fresh；Command 形状由现有转换层建立。执行者不增加重复 validation 或恢复 fallback。

## Postconditions

- P1：父 AC-01 对应 Change Targets 可观察行为成立，证据按映射记录。
- P2：父 AC-02 对应 Change Targets 可观察行为成立，没有扩大接口或改变其他组/层职责。
- P3：配置变化只由各实例自己的构造输入决定，行为受对应超时/容量/目录/监听配置控制；无热更新、全局污染或缓存分歧。

## Owns

双组隔离与真实服务验证。

## Does Not Own

修复生产代码的权限。发现问题由主模型新增稳定 ID 的修复 Task/Contract 并关联原证据；不得重开已 COMPLETED/CANCELLED 的前序契约。修复契约完成并重跑受影响验证后，本任务才能完成；不能在测试任务顺手改实现。

## Invariants

- ADR-031：唯一 StoreMeta 经 Arc<GlobalCtx> 共享；每 Store 每 Region 至多一个副本；生产一个组，无 Peer 通信。
- Spec S12/S15：组内 revision、线性读及入队后 permit 归属不变；取消不撤销已接纳工作。
- 模块边界：只使用所属模块根出口；内部读取授权不产生依赖许可。

## Interfaces

- I1：无生产接口变化；消费 TASK-001—003 的最终 r5 接口，Peer::new(region_id,ctx,raft,view_reader,sm_released)，其余 new(ctx,storage)/bootstrap(ctx)/Server::bind(Config) 保持；测试必须保留并消费真实状态机通知，不伪造已关闭通道。
- 测试专属依赖授权：上述 cfg(test) 可使用 config::Config、node 根的元数据/管理/test_support、raft 根的 SharedStorage、router 根的 Router 与 peer::test_gate；仅 test_gate 属明确内部测试辅助，其他不得访问内部子模块。不改变生产 service/server 白名单。
- Consumes：已验收实现及现有 protobuf 客户端。
- Produces：可重复行为证据，不产生生产功能。

## Allowed

- 仅修改 C1—C3 四个测试落点（node.rs、service/kv.rs、router.rs 的 cfg(test)，server/tests/server.rs）；可运行并移除自身临时 smoke，不能删除用户目录。需要改 peer::test_gate 或生产代码时先申请权限，不自行扩大。
- 真实二进制 smoke 专属权限：在自己创建的 `/tmp/kubemeta-stage006-smoke-<唯一后缀>/` 写 `server/config/config.toml` 和输出/一次性脚本，使用其为 cwd，严禁用仓库默认 data_dir；允许构建 `cargo build -p server --bin server`，经 hub 启动绝对路径 target/debug/server，观察监听就绪后用已安装 grpcurl 与仓库 proto/protos 静态描述调用真实 Txn/Range。结束发送 SIGINT 并等待退出码，停止/释放自己启动的进程，删除自己的临时文件；不创建永久 example/测试新文件或修改仓库配置。
- 函数内部算法、私有 helper 与局部命名由执行者决定；不得以细节自由改变已批准语义。
- 每次只有一个代码写者；跳过格式化器、lint 和项目全量测试，中间只运行 Verification 指定的聚焦验证；TASK-004 由主模型统一执行最终检查。

## Ask First

- 修改 Change Targets 以外路径、修改公开签名或增加依赖；需要额外测试文件/领域知识文档时先申请精确写权限。

## Forbidden

- 自动分配全局 revision、动态 Region RPC、Peer 消息总线、持久目录/恢复、proto/config 兼容 shim。
- 修改 vendor/生成文件或封版历史；把 DRAFT 当 READY；测试失败时削弱断言或吞掉错误。

## Verification

- V1：C1/P1 → cargo test -p server --lib test_multiple_regions；以独立读写/revision 与拒绝副作用证明隔离，不断言 Arc 地址或私有字段。
- V2：C2/P2 → 在唯一临时目录/端口启动真实 Server，经 KvClient 做合法 CAS、资源 Range、错误 Region、越界请求并关闭；允许一次性 smoke 脚本，结束移除，原始命令/结果归档。最终 cargo test -p server；cargo fmt --all -- --check；cargo clippy -p server --all-targets -- -D warnings。
- V3：检查测试名称、无全局故障开关、无不稳定睡眠判断；测试调用与生产相同的分步 API，没有批量资源构造替身；本轮触及的纯文案/字段拷贝测试删除而非重新钉死。
- V4：C2/C3/P3 → cargo test -p server --lib test_config_deadline；cargo test -p server --lib test_config_instances_isolated。严格消费 Config Spec 验收的 500ms/20000ms 对比及各请求起点 2s 观察界，不能只等待最终错误；未满足 Admitted/AtDelivery 前置不算通过。容量用 1/2 且各只挂首笔，匹配一次性 gate。所有分支释放 gate、shutdown 实例；与 V2 目录/监听 smoke 合并证明配置生效。另人工核对无重复 load、缓存/子配置副本/全局配置，不断言精确延迟、默认值、字段拷贝或源码文本。

## Required Evidence

2026-09-22 用户确认“验证通过，允许直接进入下一轮”；Main 已完成最终验收命令，保留本次证据：

- AC-01：node.rs 的 test_multiple_regions_isolated、service/kv.rs 的 test_multiple_regions_response_identity，通过真实两组装配证明数据、revision、路由及根/嵌套响应身份隔离。
- AC-02：server/tests/server.rs 的 test_server_region_bounds 与既有 Txn/Range 回归通过；Main 执行 `cargo fmt --all && cargo fmt --all -- --check && cargo clippy -p server --all-targets -- -D warnings && cargo test -p server`，63 library + 6 integration 全部通过。stable rustfmt 对既有 nightly-only 选项报警，不代表这些选项生效。
- AC-03：router.rs 的 test_config_deadline / test_config_instances_isolated 通过；500ms/20000ms 按各请求起点 2s 观察，容量 1/2 隔离且真正取消等待者后 permit 不提前归还。真实二进制配置 cluster/member=9、timeout=2500ms、permits=4、监听 127.0.0.1:57431；grpcurl 合法 CAS 与 Range 得到 revision 1→2，未知 Region 为 Unavailable，越界为 FailedPrecondition，拒绝不推进 revision；SIGINT 退出码 0。
- 修改仅限四个授权测试落点；无生产接口/依赖变化。临时根 `/tmp/kubemeta-stage006-smoke-task004` 已清理，未访问 `/tmp/kube-meta`，未提交。
- 执行偏离：实现者额外运行全 server 包测试，违背跳过全包验证的委派约束；结果通过，Main 最终验证也通过，不再重跑。首次 smoke 使用不合法 CAS 形状得到 InvalidArgument，修正探针后取得预期路由错误；不是生产缺陷。上游假设冲突：none。
- 追加独立测试审阅依用户要求停止，未取得新结论；不冒称已复审通过，用户验收与既有前序审阅保持。完整归档见 [验证记录](../verify/VERIFY.md)；原始会话输出 artifact://169、artifact://170。

## Stop Conditions

- 上游版本变化、依赖未完成、内部类型/接口与本文不符。
- 必须越权写文件、引入新协议/范围例外、改变用户已确定前提才能完成。
- 无法证明 admission/关闭资源语义，或特殊 key 的真实使用与批准范围冲突；停止并报告具体符号和最小所需裁定。
