# Task Contract：Go 正规化与结果/错误适配

## Status

COMPLETED（2026-10-11 主模型二次验收含 R3 修复：写路径 ReadUnavailable 协议失败保守未知、头 cluster 不符永久拒绝且保留 ClusterIdMismatch sentinel 通路（读 CAS 各三组新用例+矛盾分支）；复核 build/vet/test 全绿；R3 复查 agree 无 findings；deviation：4 处测试增强/显式化（已披露）；上游冲突 none）。

## Task

ID：TASK-009；Source：[Todo](../tasks/todo.md#task-009)。Result：单一纯DTO适配与错误确定性决策，无Go runtime/缓存循环。

## Authority Sources

[Spec v2](../spec/native-interface-refactor.md) §3/§4/§5/§6，[API v2](../design/native-api-contract.md) §5/§8/§9，[ADR041](../docs/adr/ADR-041-native-contract-scope-and-errors.md)先处置再映射/7C；[Plan §2](../tasks/plan.md)摘要及Todo v1。Depends on：002 native、005compat、007参数表达。

## Read Order / Trusted Knowledge

完整Contract → [手册](../tasks/execution-handbook.md) §0/§4.2/§5/§6/§7 → API5.2/8/9 → 自己的目标与生成DTO。禁止外部源码核实；所有接受/拒绝/输出例与typed映射已给。

关键例：历史R1读取v1、Header H4必须保H4；MOD1更新失败回读mod2/v2来自同次事务；FailedRead(nil)正常空Range；delete-none映射deleted0；error＋success result矛盾先判协议失败，写EffectUnknown，不依据一半RegionMismatch断言未写。UNSPECIFIED/未知OutcomeUnknown cause一律Unknown禁重放，不编造timeout。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-009/AC-01 | C1/P1 | V1、V4 |
| TASK-009/AC-02 | C2/P1 | V2、V4 |
| TASK-009/AC-03 | C2、C3/P2 | V3、V4 |

## Change Targets

### C1：正规化（拟新增）

File：`client/go/internal/compat/normalize.go`；Functions拟新增NormalizeRange、NormalizeTxn（签名I1）。

Current无包。Target只接受手册5及API矩阵/Range flags，dto同key/oneof0/presence保留；unsupported字段明确error，不silent strip。只给定native head/context，不发现路由或造默认身份。

### C2：信封与结果（拟新增）

File：`client/go/internal/compat/results.go`；Functions拟新增DecodeRangeResponse、DecodeCasResponse（I2）。

Target先验证header/cluster/execution/result的相容性，再decode或交C3；输出正确canonicalHeader/records/results。Malformed/unknown response视写保守unknown，不生成假KV/头/副作用。

### C3：类型化处置/公开映射（拟新增）

File：`client/go/internal/compat/errors.go`；Types拟新增Operation、RetryAction、EffectState、ErrorDecision；Functions ClassifyError、MapError（I3）。

Target表达NoEffect/ReadOnly/Unknown和无重试/修正metadata/暂时重试决策，再映射明确sentinel/status；不执行任何循环。没有公开NativeError包装；受信peer_id fail-fast不出现在消息/mapper里。

## Preconditions

生成消息/enum/value shape按既定资料，007不会把不支持flags预丢掉；本包只消费DTO不消费facade Op内部表示。

## Postconditions

P1：支持矩阵与所有结果来源确切，纯转换共享一套，无额外Get/第二executor。P2：不可恢复/未知不重放，源错误类别未因fallback变成功，无import cycle。

## Owns

C1–C3与对应真实边界用例；私有helpers自由。

## Does Not Own

public facade signature/网络Commit/New、回退cache/retry loop、RPC handler、schema和public rpctypes常量。

## Invariants

API四模板/时点H与原子回读；只typed kind决定native类别；RPC后未知≠未执行；canonical sentinel直接返回；不缓存/重绑定cluster。

## Interfaces

以下为拟新增internal接口，不成为Go public facade API：

- I1：`NormalizeRange(*etcdpb.RangeRequest,*native.RequestHeader,*native.RegionContext)(*native.RangeRequest,error)`；`NormalizeTxn(*etcdpb.TxnRequest,*native.RequestHeader,*native.RegionContext)(*native.CasRequest,error)`。
- I2：`DecodeRangeResponse(*native.RangeResponse,uint64)(*etcdpb.RangeResponse,ErrorDecision,error)`；`DecodeCasResponse(*native.CasResponse,uint64)(*etcdpb.TxnResponse,ErrorDecision,error)`；uint64为已绑定expected cluster。
- I3：`Operation`只Read/Write；`RetryAction`只None/RefreshMetadata/Temporary；`EffectState`只ReadOnly/NotApplied/Unknown；`ErrorDecision{Retry RetryAction; Effect EffectState}`；`ClassifyError(Operation,*native.Error)(ErrorDecision,error)`与`MapError(*native.Error)error`，实际名称作为internal交付接口，分支/私有结构不固定。
- native/etcdpb为各自own api导入；**不得import client/v3或kubernetes**，避免facade↔compat循环。
- Callers：当前只纯行为验证/012显式薄调用；未来Go网络执行消费同DTO，不需要本轮伪executor。08包装使用public接口与纯结果语义，不依赖本包未完成runtime。

## Allowed

C1–C3与`normalize_test.go/results_test.go/errors_test.go`；标准库/grpc与ownapi/rpctypes；借用不可变输入bytes，必要输出组装自由，不进行codec往返。测试使用真实函数与明确数据/错误，不mock外部回显。

## Ask First

资料有未定形状/映射、必需新public type或import-cycle，消费者编译需改调用表达式；上报而非外查新语义。

## Forbidden

外部调查、网络调用/读回、fake producer/Retry执行器、丢不支持flag、unknown写重复、公开PeerMismatch/NativeError、自行改schema/ABI，措辞/getter/copied-field永久测试。

## Verification

- V1：`go test ./internal/compat -run 'TestNormalize'`→手册四合法模板、MOD0 union存在、空put合法；nested/multikey/lease/history-failure/flags/negative拒绝。选不同可观察边界，不复制同一路径行数。
- V2：`go test ./internal/compat -run 'TestDecode'`→手册6的真实结果：H4/R1、failed empty/current、deleted0/1、successKV不填、nested headers一致；错误/成功矛盾不成功。
- V3：`go test ./internal/compat -run 'TestErrorDecision'`→Region/epochNoEffect优先修正，cluster永久拒绝、timeout/lost/未知cause与bad envelope无写重放决策，canonical errors真实可比较。
- V4：`go build ./...`与scope/import核对→本包无facade依赖/循环、无runtime；输出Task AC逐项实际证据，不将纯决策当作网络retry已实现。

## Required Evidence

public/internal/private符号/文件、全部场景命令结果、scope/cycle审查、逐AC、deviation/上游假设冲突或none；当前待执行。

## Stop Conditions

native/compat前置形状不符；unsupported输入无法保留；必需未知映射/额外loop/越权；停止给主模型，不自主补知识或行为。
