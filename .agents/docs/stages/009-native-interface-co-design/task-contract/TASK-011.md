# Task Contract：原生服务原子切换与 Rust 调用者迁移

## Status

COMPLETED（2026-10-11 主模型二次验收含 R3 裁量①修复：Range 空 key（Point/Interval 两路径）结构化 field 细化 "key"、其余诊断不变；复核 build+service:: 19 passed+--test server 9 passed；R3 复查 agree 无 findings；deviation none；上游冲突 none）。

## Task

ID：TASK-011；Source：[Todo](../tasks/todo.md#task-011)。Result：一次关闭CommandMeta→Router→Service→注册→全部Rust消费者迁移，终态只有native真实Range/CAS且workspace编译。

## Authority Sources

[Spec v2](../spec/native-interface-refactor.md) §2.2/§3–§5/§7/§9，[API v2](../design/native-api-contract.md) §3–§5，[ADR041](../docs/adr/ADR-041-native-contract-scope-and-errors.md)单组范围/原子语义/错误边界；[invariants](../../../architecture/invariants.md)、[module-boundaries](../../../architecture/module-boundaries.md)、[testing](../../../conventions/testing.md)。Input Revisions：[Plan §2](../tasks/plan.md)摘要、Todo v1。Depends on：002 native出口、010 epoch/错误信息。

## Read Order / Trusted Knowledge

Contract → [手册](../tasks/execution-handbook.md) §0/§5/§6/§8 → Spec3/4/5与API完整schema → 下列精确目标/已列caller作编辑上下文。不得去K8s/etcd/库文章重新核实语义。

事实：当前Service用兼容RootHeader纯转三字段；原生切换必须header存在且CID匹配、ctx/epoch存在、shape合法、精准Region/epoch、Peer范围，然后执行。RootClus验在Service、epoch在Node/Router领域入口；不跨模块读Router/MVCC内部。历史R1输出旧value但Header H4；count不等页长；失败回读同次apply；目标err详情来源已由010给，不能在此猜timeout。当前bootstrap/fresh/socket顺序不变。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-011/AC-01 | C1–C3/P1 | V1、V2、V4 |
| TASK-011/AC-02 | C1、C4、C5/P2 | V3、V4、V5 |
| TASK-011/AC-03 | C1–C5/P1/P2 | V1–V5 |

## Change Targets

### C1：Route形状与epoch拒绝（修改）

Files：`server/src/command.rs::CommandMeta`、`server/src/node/router.rs::{resolve,range,txn}`、`server/src/peer.rs::PeerError`仅追加EpochMismatch数据。

Current：三字段Route/precision miss，未比较epoch。Target：CommandMeta={region_id,epoch}，注册miss具体RegionNotFound；对当前静态descriptor epoch严格相等，返回typed EpochMismatch，不降缓存或改变metadata；Peer.regionID校验保留。

Interface I1。不能先单独提交破坏旧converter/fixtures的字段删除；本任务整体迁移才满足完成。

### C2：原生KV处理/转换（修改）

Files：`server/src/service/kv.rs::{KvStore,new,range,txn,range_response,txn_response,proto_key_value}`、`service/kv/convert.rs`现有TryFrom与convert helpers。

Target：impl native kv_server::Kv，range与compare_and_mutate真实实现；Range/CasRequest转现有domain command，Error为native业务Error，不tonic::Status业务出口；只原生四矩阵/五范围，不复用genericetcd树。结果Range/CAS一份真实编码，Bytes移动/浅引用，无codec往返。

Interface I2；`txn`旧trait方法被compare_and_mutate替代，不加旧alias；旧Put/Delete/Compact handler删除，不注册空native对应方法。

### C3：信封/错误根边界（修改）

File：`server/src/service.rs::{command_meta,peer_status,response_header}`。

Target：native验证/响应头/ExecutionMeta/typed PeerError编码；业务error header+无result/execution；返回正常grpcOK，transport/codec才status。CID以node.store_meta()真实值判断；空context不默认。KeyOut详情来自持有的request和真实desc，不深复制成功路径。删除旧peer_status/兼容response_header，局部helper名自由。

### C4：注册与旧消费者删除（修改/删除）

Files：`server/src/server.rs::Server::serve`只native Kv注册、service.rs模块声明/exports；删除`server/src/service/{watch.rs,lease.rs,maintenance.rs}`及其仅旧proto转换消费者；删除`server/tests/unit/service/{watch.rs,lease.rs}`对应未运行业务/旧转换测试。proto/build.rs/lib.rs移除旧etcd/auth/version输入/exports/写空versionpb，保native。

旧源素材删除仅限：`proto/protos/etcd/api/{authpb/auth.proto,versionpb/version.proto,etcdserverpb/rpc.proto,mvccpb/kv.proto}`和仅被其引用的google/api、protoc-gen-openapiv2注解。gogoproto/gogo.proto仍用于compat，不能删。原`proto/protos/VERSION`仅旧源记录在引用迁入SOURCES后可移除或明确改指新来源，无权清无关文件。

Target：迁所有当前消费者后移除旧源/export，不双注册、不fallback；保socket reserve/listen/shutdown行为。

### C5：全部Rust调用者/行为用例（修改）

精确文件：`server/tests/server.rs`；`server/tests/unit/service.rs`；`service/kv.rs`、`service/kv/convert.rs`；`unit/{node.rs,peer.rs,raft.rs}`；`unit/node/{global_ctx.rs,router.rs}`。Functions：手册8的route/meta/CommandMeta literal、header/region_header、txn/version_txn/create/create_in/compare/put/get/delete及相关`test_*`场景。

Target：结构与wire/Errors联合迁移、nativeexplicit CID/RID/epoch1，实际读写/拒绝证明；不可只删除失败测试。旧wording/default/copy-only断言删除不重pin，仍必要消费者行为改真实native例。没有新cfg hooks。

## Preconditions

010真实epoch/error数据已在发生处捕获，002native生成可消费；既有同组reader/capacity保证可信，不归本任务重新验证库源码或重设计。

## Postconditions

P1：真实native endpoint行为符合手册6全部数据/版本/原子拒绝输入，不用额外Get/fake数据。P2：所有旧Rustwire依赖消除，workspace与tests编译完整，没有后续任务补断接口；无控制面/Go runtime扩入。

## Owns

C1–C5原子切换及明确旧消费者闭包。production目标比一般Task多是不可拆的关联迁移；不得以此获得整个测试/源树权限。

## Does Not Own

Raft/MVCC执行/日志编码、Config/startup、Gofacade/控制面/cache、Region全范围/peer_id实际模型；12负责活文档最后同步，不本任务重写设计。

## Invariants

Spec验证顺序与上游模块责任；同组完整视图、零await handoff、permit实际终結释放保持；peer_idfailfast不wire；保有限Region、不特殊compact_rev_key；compat与native消息不混入domain。

## Interfaces

- I1：CommandMeta只region_id:u64/epoch:RegionEpoch；RegionEpoch010类型不变。EpochMismatch携带region_id/requested/current领域值。NodeStorage::range/txn与Peer::range/txn签名保持meta参数/Result，只有字段内容变化；所有当前callers由C5一次关闭。
- I2：`impl proto::kubemetapb::kv_server::Kv for KvStore`，tonic生成签名range(Request<RangeRequest>)->Result<Response<RangeResponse>,Status>、compare_and_mutate(Request<CasRequest>)->Result<Response<CasResponse>,Status>；TryFrom<NativeRequest>的业务失败type为native Error，具体privatehelper可自由。
- I3：command_meta目标`(Option<native::RequestHeader>,Option<native::RegionContext>,&StoreMeta)->Result<CommandMeta,native::Error>`；其他旧root helpers删除，native root错误/结果helper私有名自由；不暴露node内部。
- I4：Server公共new/local_addr/serve及root start签名不变，runtime仅native Kv；exports与source收束的caller闭包固定C4/C5。
- I5：C5fixtures完整使用实际目标DTO/fields，不修改业务表达来缩减验收范围；新的reference须stop报告。

## Allowed

仅C1–C5、其固定机械更新/删除与所列测试；LSP引用先定位本repo实际漏项，再执行，不做外部调研。真实RPC/现有unit行为验证；普通局部函数实现自由，不更改权威shape与生命周期算法。

## Ask First

新增caller未列、必须改Raft/MVCC/Config/启动、某个legacy源有未列消费者、gen闭包不能移除；既定schema不能支持资料例。

## Forbidden

临时fallback/default IDs、双服务/alias、提前删依赖留下下一task补编译、错误/成功混合payload、peer_id受信错误return、RPC取消释放在途permit、未知写重放、日志/全范围/TSO修改、外部语义重查、篡改wording测试。

## Verification

- V1：`cargo test -p server --test server`，迁移真实RPC场景手册6.1/6.2（四CAS、H/R、分页/count/projection、拒绝无副作用）；保唯一目录/实际server。core/外部原子结果不是单个not-throw。
- V2：`cargo test -p server --lib service::`，Native错误/shape/frames具体分类，RPCHeader错误不重新pin文本；scope malformed与合法request不同。
- V3：`cargo build --workspace && cargo test -p server --lib`，所有LSP已列caller/旧type迁移闭合；恢复/生命周期现有回归保留，无他任务补断点。
- V4：人工核对真实注册面/源引用无旧wire、无Scheduler/空methods、错误数据来自发生处、User.Module依赖；不建source-text/wiring永久测试。
- V5：`cargo test --workspace`，记录既有真实Reader/permit/startup/DB失败回归输出；不注入、不冒烟、不增加生产hooks。

## Required Evidence

完整source/caller/删除闭包与私有helpers、V1–V5实际命令与场景输出、所有Task/Spec AC对应证据、导出refs与module责任审查、deviation/假设冲突或none。不得用编译包存在替代运行或隐藏未迁移测试。

## Stop Conditions

上游source承诺/handler需要未定行为；必须越权或扩范围；某个消费者不在闭包；不能整体维持编译/真实行为。stop给主模型，不留stub或自己复核外部重定语义。
