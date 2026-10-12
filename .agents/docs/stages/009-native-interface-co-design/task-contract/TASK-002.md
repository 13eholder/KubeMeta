# Task Contract：原生服务 IDL 与 Rust 生成接入

## Status

COMPLETED（2026-10-11 主模型验收：范围仅 kubemetapb/{kv,scheduler}.proto 新增与 proto/{build.rs,src/lib.rs} 增量，Cargo.toml 未改（prost re-export 已满足 Bytes）；V1 复核 exit=0/10906B，68 message/174 field/15 method 与 API §3–§6 逐一断言；V2 复核 workspace Finished + server --lib 50 passed；旧 OUT_DIR 产物逐字节 IDENTICAL；AC-01～03 证据完整；deviation none、上游冲突 none）。Required Evidence 全文见执行者报告（agent transcript ExecT002）。

## Task

- ID：TASK-002；Source：[Todo TASK-002](../tasks/todo.md#task-002)。
- Result：native服务IDL与Rust出口可真实生成，保留仍有消费者的旧类型直到原子切换。

## Authority Sources

- Repository policy：[invariants](../../../architecture/invariants.md)、[module-boundaries](../../../architecture/module-boundaries.md)。
- ADR：[040](../docs/adr/ADR-040-native-api-compatibility-boundary.md) 4/6、[041](../docs/adr/ADR-041-native-contract-scope-and-errors.md) 3/7。
- Spec：[v2](../spec/native-interface-refactor.md) §2/§6/§7；API：[v2](../design/native-api-contract.md) §2/§5/§6。
- Depends on：TASK-001的meta/error；Input Revisions：[Plan §2](../tasks/plan.md) 固定摘要、父Todo v1。

## Read Order / Trusted Knowledge

完整Contract → [执行手册](../tasks/execution-handbook.md) §0/§2/§8.1 → API §5/§6完整code块 → 只读proto/build.rs、src/lib.rs与自己的新增源。001产物是可信schema，不让worker再研究业务/RPC闭包。

确定事实：Kv恰2方法、Scheduler恰13且RegionHeartbeat/Tso为双向stream；成功StoreHeartbeat状态仅UP、不是软存活。当前旧服务还依赖etcdserverpb/mvccpb，先删会断编译；此任务只增量生成，不改实际注册。CAS四模板、OutcomeUnknown和有限Region边界直接取手册，不重查外部源码。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-002/AC-01 | C1、C2/P1 | V1、V3 |
| TASK-002/AC-02 | C3/P1 | V1、V2 |
| TASK-002/AC-03 | C3/P2 | V2、V3 |

## Change Targets

### C1：KV schema（拟新增）

- File：`proto/protos/kubemetapb/kv.proto`，新增。
- Type/Structure：Kv、ExecutionMeta、KeyValue、Range/CAS request/result/response/oneof。
- Function/Method：Range、CompareAndMutate RPC；不是handler函数。
- Current Behavior：未存在native源；Rust仍消费etcd KV。
- Target Behavior：API §5完整schema，四CAS形状与result presence可表达，生成stub不被误称runtime。
- Interface：I1。

### C2：Scheduler schema（拟新增）

- File：`proto/protos/kubemetapb/scheduler.proto`，新增。
- Type/Structure：API §6全部13RPC request/response。
- Function/Method：GetMembers/IsBootstrapped/Bootstrap/AllocId/PutStore/GetStore/GetAllStores/StoreHeartbeat/RegionHeartbeat/Tso/GetRegion/GetRegionById/ScanRegions。
- Target Behavior：定义冻结字段/stream及store_state回带，无指令或额外业务；没有运行handler。
- Interface：I2。

### C3：现有Rust生成与根出口

- Files：`proto/build.rs`（main修改）、`proto/src/lib.rs`（新增kubemetapb根模块）、`proto/Cargo.toml`（仅新增生成Bytes所需bytes依赖，如实际输出需要）。
- Current Behavior：生成etcd/mvcc/auth/version，写空versionpb模块；旧消费者仍在。
- Target Behavior：增量生成native四源、native bytes为Bytes并导出kubemetapb；保留旧消费者所需exports/空version写入至TASK-011，不注册任何native服务、不修改旧运行语义。
- Interface：I3。

## Preconditions

TASK-001经实际descriptor证据交付；现有旧Rust消费者尚未迁移，不得先删其生成输入。

## Postconditions

- P1：完整native类型/15方法可生成且Rust消费，source共用。
- P2：当前workspace和旧测试仍可编译，生产仍原协议；没有双运行注册。

## Owns

C1/C2与本次C3增量生成；同文件删除旧输出的所有权留TASK-011。

## Does Not Own

Rust service/command/网络，Go生成脚本、SDK、控制面运行、旧wire消费者删除。

## Invariants

API §2的package与Bytes，ADR-041的7C/有限Region，module-boundaries根出口；无PeerMismatch/空Scheduler服务。

## Interfaces

- I1/I2：全部消息/编号/方法直接引用API §5/§6，不再写第二字段表。
- I3：拟新增`pub mod kubemetapb { include!(concat!(env!("OUT_DIR"), "/kubemeta.v1.rs")); }`；现有etcdserverpb/mvccpb/authpb/versionpb当前签名不变。
- Callers：TASK-003生成native Go、TASK-009/011消费native；现有service/tests继续旧类型至011。

## Allowed

仅C1–C3；真实生成与cargo/protoc验证；局部build配置可选择等效组织，不升级现有tonic/prost/Raft依赖，不手改OUT_DIR。

## Ask First

生成必须改变namespace/字段/工具版本；需要删除旧exports或修改server/Scheduler。

## Forbidden

注册服务、写TODO handler、去掉有消费者的旧types、Go运行/TSO、全范围、过渡兼容网络fallback。

## Verification

- V1：四源→`protoc -I proto/protos --include_imports --descriptor_set_out=<owned-temp>/native.pb kubemetapb/meta.proto kubemetapb/error.proto kubemetapb/kv.proto kubemetapb/scheduler.proto`→真实成功，methods/enum/presence与API一致。
- V2：C3/P1/P2→`cargo build --workspace`、`cargo test -p server --lib`→旧消费者仍完整、native导出编译；记录实际结果，不当作native业务验证。
- V3：审查实际编辑/注册面：仅C1–C3，现有Server注册未改变，Scheduler只schema。

## Required Evidence

文件/消息/main与exports变化，V1/V2输出与V3范围报告，Task AC证据、输入核验、deviation或none、假设冲突或none；当前均待执行。

## Stop Conditions

001输入缺失/偏离；新生成造成未授权依赖；必须删旧type才能编译；需超出C1–C3或改变业务。
