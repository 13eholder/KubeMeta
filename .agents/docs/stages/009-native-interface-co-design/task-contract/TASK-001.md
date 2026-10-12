# Task Contract：原生元数据与错误协议

## Status

COMPLETED（2026-10-11 主模型验收：范围仅 kubemetapb/{meta,error}.proto 两文件；V1 复核 exit=0、descriptor 3589B；执行者以 API §3/§4 code 块冷启动编译得到字节级等同 descriptor（diff=0）；AC-01～03 证据完整；上游冲突 none；deviation：仅新增中文注释与常规排版，均不进入 descriptor，无字段/编号/presence 偏离）。Required Evidence 全文见执行者报告（agent transcript ExecT001）与本行摘要。

## Task

- ID：TASK-001。
- Source：[Todo：TASK-001](../tasks/todo.md#task-001)。
- Result：两份完整、可生成的native公共schema，作为后续唯一类型源。

## Authority Sources

- Repository policy：[invariants](../../../architecture/invariants.md)、[module-boundaries](../../../architecture/module-boundaries.md)、[testing](../../../conventions/testing.md)。
- ADR：[040](../docs/adr/ADR-040-native-api-compatibility-boundary.md) 决策1/4，[041](../docs/adr/ADR-041-native-contract-scope-and-errors.md) 决策3/5/7及身份补充。
- Spec：[v2](../spec/native-interface-refactor.md) §1/§3/§6；[API v2](../design/native-api-contract.md) §2–§4 为唯一字段来源。
- Depends on：无实现前置；Input Revisions为[Plan §2](../tasks/plan.md)的Spec/API v2及ADR内容摘要，父Task/Todo修订v1。

## Read Order / Trusted Knowledge

1. 完整本Contract；2. [执行手册](../tasks/execution-handbook.md) §0/§2/§6.3；3. API §3/§4完整code块；4. 只读自身两源目标（若前置已创建）和现有gogo/protoc输入作编辑上下文。

消息与字段闭包已经由主模型确认，worker不得调查 ../etcd、../kubernetes 或TinyKV来重新决定。例子：请求cluster2、服务cluster1→InvalidRequest.ClusterIdMismatch(expected1,actual2)，不是独立顶层ClusterMismatch；region ID不一致→RegionMismatch；peer ID受信矛盾→fail-fast，schema绝不加入PeerMismatch。oneof零值有presence，unknown Error.kind必须非成功；这些结论必须消费，不重复验证上游事实。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-001/AC-01 | C1/P1 | V1、V2 |
| TASK-001/AC-02 | C2/P1 | V1、V2 |
| TASK-001/AC-03 | C1、C2/P2 | V1、V2 |

## Change Targets

### C1：meta schema（拟新增）

- File：`proto/protos/kubemetapb/meta.proto`，新增。
- Type/Structure：RegionEpoch、RegionRange、Peer、Store、StoreState、Region、RegionRoute、RegionContext、KeyInterval、KeyRange。
- Function/Method：不适用，protobuf字段/oneof/enum。
- Current Behavior：文件不存在；当前Rust Region描述仍有限且没有native公共schema。
- Target Behavior：完整表达API §3的presence/ID分离/leader提示/UP子集；不把namespace或field号自行另定。
- Interface：I1。

### C2：error schema（拟新增）

- File：`proto/protos/kubemetapb/error.proto`，新增。
- Type/Structure：RequestHeader、ResponseHeader、Error及API §4列出的cause/详情消息。
- Function/Method：不适用，protobuf信封与变体。
- Current Behavior：当前Service把业务失败转换为gRPC Status。
- Target Behavior：定义native Header业务错误、known-no-effect/read/unknown区分与必要详情；无PeerMismatch/未来Lease/Compact错误，不注册服务。
- Interface：I2。

## Preconditions

- 上游API v2与用户身份/范围裁决保持有效；本任务不能改变当前生产Region或错误运行实现。

## Postconditions

- P1：C1/C2成为后续消费者唯一native元数据/错误schema，不复制第二份消息。
- P2：实际protoc解析成功，native package/go_package和依赖正确；输出仅类型，不是runtime能力。

## Owns

- C1/C2两个源schema的落库与源码许可证/生成输入准确性。

## Does Not Own

- KV/Scheduler服务schema与handler，Go兼容消息，Rust身份模型/错误映射、生成脚本。

## Invariants

- 系统不变量：region_id和peer_id分开；受信peer_id矛盾fail-fast，无普通PeerMismatch。
- ADR-041：保持finite运行范围；描述schema的无界presence不代表本轮生产切全范围。
- API §4：unknown/缺失错误变体非成功；不能以message字符串定义处置。

## Interfaces

- I1：API §3完整type/field/number/presence，无独立副本runtime模型变化。
- I2：API §4完整错误信封及变体；不发明额外retryable/public error。
- Callers：TASK-002的kv/scheduler.proto及TASK-003生成器，消费本schema；当前server Rust调用者不变。

## Allowed

- 仅写C1/C2；可在自己拥有的临时目录用真实protoc编译descriptor，结束删除临时输入/输出。
- 私有生成核对方式自由；schema本身只能按冻结API落地，不手改生成物。

## Ask First

- 任一字段/编号/包名需要偏离API；需要新增生成依赖或第三文件。

## Forbidden

- 修改Rust/Go runtime、当前etdc vendor、其他schema；新增PeerMismatch、空handler、MetaStore、默认Region/目标Peer字段。
- 永久字段抄写/源码文本/无异常测试；注入/冒烟/生产钩子。

## Verification

- V1：C1/C2→使用现有vendored protoc，`protoc -I proto/protos --descriptor_set_out=<owned-temp>/common.pb kubemetapb/meta.proto kubemetapb/error.proto`→成功且导入闭合；这不是业务测试。
- V2：P1/P2→核对descriptor与API原件的interface/namespace/no PeerMismatch/UP子集，并人工核对diff文件范围；不以字段数量替代语义。

## Required Evidence

- C1/C2实际文件与schema消息/变体、输入修订核验；V1命令/结果与V2接口/范围报告。
- Task AC对应证据；Contract deviation与上游假设冲突分别记录或none。
- 当前证据待执行，不声明编译/业务已通过；尚无取消事件。

## Stop Conditions

- API与高优先级不变量冲突；源码要求未接受的Peer/范围/错误语义；必须越过C1/C2修改他人结果。
