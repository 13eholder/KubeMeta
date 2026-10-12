# Task Contract：静态 epoch 与领域错误信息准备

## Status

COMPLETED（2026-10-11 主模型验收：范围仅 C1–C3 所列 10 个 server 文件；V2/V3 复核 build Finished + 51 passed + 集成 7 passed；CommandMeta 三字段未动、旧 gRPC codes 全保持、epoch=(1,1) 真实断言；AC-01～03 证据完整；deviation：3 处契约内执行选择（epoch 暂 allow(dead_code) 待 011 消费、FutureRevision Display 保旧文、新增 1 个真实边界永久用例）；上游冲突 none）。Required Evidence 全文见执行者报告（agent transcript ExecT010）。

## Task

ID：TASK-010；Source：[Todo](../tasks/todo.md#task-010)。Result：为原生切换准备真实静态epoch/必要错误数据，旧wire仍编译，不先改CommandMeta形状。

## Authority Sources

[Spec v2](../spec/native-interface-refactor.md) §2.2/§3.2/§5.3，[API v2](../design/native-api-contract.md) §3/§4，[ADR041](../docs/adr/ADR-041-native-contract-scope-and-errors.md)不重建/保持边界，[invariants](../../../architecture/invariants.md)/[module-boundaries](../../../architecture/module-boundaries.md)。Input Revisions：[Plan §2](../tasks/plan.md)摘要、Todo v1；Depends on：002 schema所需错误信息。

## Read Order / Trusted Knowledge

Contract → [手册](../tasks/execution-handbook.md) §0/§6.3/§8 → Spec3.2/5.3 → 只读下面精确源码/调用者。主模型已LSP核对caller，不让worker外查K8s/etcd或重裁定错误。

确定当前行为：Peer在range/txn第一行核route.region_id，range/permit之后才admission；handoff receiver丢失是真reply-lost，deadline分支是真timeout。FutureR/当前H、requested/actualRegion均在发生处可得，不能在Service猜。现行RootMapper旧gRPC行为维持至011；先删CommandMeta三字段会破坏旧converter/测试，禁止在本任务做。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-010/AC-01 | C1/P1 | V1、V4 |
| TASK-010/AC-02 | C2/P1 | V2、V4 |
| TASK-010/AC-03 | C3/P2 | V2、V3、V4 |

## Change Targets

### C1：真实静态描述epoch

Files：`server/src/command.rs`（拟新增纯RegionEpoch）、`server/src/node/global_ctx.rs`（RegionMeta/interval修改）。

Type：`RegionEpoch{pub version:u64,pub conf_ver:u64}`，`initial()->Self`拟新增；RegionMeta新增pub(crate) epoch。

Current：RegionMeta只有key_range；Target：interval签名不变并保存initial(1,1)，不可变描述不新增DTO/动态setter/peer_id。本任务不改变CommandMeta字段。Interface I1。

### C2：现有PeerError与miss数据

Files：`server/src/peer.rs`的PeerError/Peer::range/txn，`server/src/node/router.rs::resolve`。

Target：沿现有enum增加必要信息：RegionNotFound(region_id)、Unavailable(真实可得diagnostic)、OutcomeUnknown(cause Timeout/ReplyLost)、FutureRevision(requested/current)、RegionMismatch(requested/actual)。KeyOutOfRegion仍类型化，不用新global error。cause在真实发生处捕获，容量/完成任务逻辑不变。

Interface I2。现有Peer自身没有独立peer_id；不得为了该规则新增它。

### C3：同步旧mapper与已查明测试caller

Files：`server/src/service.rs::peer_status`仅枚举匹配机械适配，不切native、不改变command_meta/response_header；`server/tests/unit/{peer.rs,node.rs,service.rs}`、`server/tests/unit/node/{global_ctx.rs,router.rs}`精确受影响literal/error匹配。

Target：字段/枚举变化所需匹配全部迁移，旧wire未注册/0Region仍旧grpcUnavailable；Meta literal补真实epoch；旧gRPC codes不因本准备任务暗改，误导wording/getter断言删除不重pin。Interface I3。

## Preconditions

现有描述/同组生命周期按invariants可信。RaftGroup仍opaque，无multi-voter；前置schema只指导需要的数据，不import进Peer。

## Postconditions

P1：011需要的字段来源真实，无丢诊断再编造，无proto进入domain。P2：旧CommandMeta/Service接口仍编译，current业务/permit/startup保证保持，无临时兼容默认epoch路由。

## Owns

C1–C3及所列调用者机械迁移。字段实现/诊断载体可等效选择，但I2数据含义固定。

## Does Not Own

CommandMeta原子改形状、Router epoch gating/Native Service011、Raft/MVCC/Config业务、真实peer_id/恢复/控制面。

## Invariants

区域有限/immutable/fresh，domain不proto；admission成功后零await移交与permit生命周期保持；视图完整LogId不落后fail-fast；peer身份矛盾不作为requesterror。

## Interfaces

- I1：拟新增RegionEpoch与initial(1,1)，RegionMeta增加epoch；`RegionMeta::interval(Bytes,Bytes)->Self`不变；CommandMeta仍原三字段直到011。
- I2：拟补充PeerError数据类型：`OutcomeUnknownCause{Timeout,ReplyLost}`；`Unavailable{diagnostic:Option<Arc<str>>}`；`OutcomeUnknown{cause:OutcomeUnknownCause}`；`FutureRevision{requested_revision:i64,current_revision:i64}`；`RegionMismatch{requested_region_id:u64,actual_region_id:u64}`；`RegionNotFound{region_id:u64}`；KeyOutOfRegion现有语义不变。可去Copy以保诊断，Clone/typed Result保留；不固定Display措辞。
- I3：NodeStorage/Router/Peer range/txn签名返回PeerError不变；service.peer_status仍返回tonic::Status，pattern数据适配。Callers与精确测试helper集合见手册8.2；新出现生产caller超权限先停。
- KeyOut详情在011由持有的request/描述廉价提供，不为此深拷贝每次成功请求。

## Allowed

C1–C3；只有匹配/LSP已列tests，普通内部helper/owned diag选择自由。修改导出前按工具政策LSP refs复查本repo漏项，不是再调查外部语义。

## Ask First

C3之外caller出现、需改RaftGroup/Config/MVCC或CommandMeta、现有已保证生命周期不成立。

## Forbidden

外部知识复核/自行重设计、提前删除旧Route字段或填临时epoch fallback、peer_id字段/PeerMismatch/新error树、injection/cfg hooks、反向访问raft内部、默认路由/日志格式变更。

## Verification

- V1：描述/字段行为由已有global_ctx合法/非法/共享描述实际测试消费；`cargo test -p server --lib node::global_ctx`，构造仍有限/重复/重叠fail-fast，epoch真实且共享不变。不单独建getter/default测试。
- V2：`cargo test -p server --lib peer::`、`cargo test -p server --lib node::`，保真实越界/错误无写副作用、requested/actual与revision数据；不注入未知回执，cause分支按生产源码发生点审查。
- V3：`cargo build --workspace && cargo test -p server --lib`→旧接口/test caller仍编译/保持业务，无需011补救。
- V4：scope/LSP caller与生命周期人工检查，对原分支捕获实际原因、无额外await/无early permit drop/无unsupported PeerMismatch；不是以测试通过代替边界。

## Required Evidence

字段/types/方法/测试helper、命令与实际结果、发生点与caller迁移报告、逐AC、deviation/假设冲突或none。未执行时不得编造timeout/NoEffect证据。

## Stop Conditions

型变必须改未授权consumer、生命周期或错误上游保证不成立、必须添加fallback/新业务。停止报证据，不能把未完成接口留给下一任务修编译。
