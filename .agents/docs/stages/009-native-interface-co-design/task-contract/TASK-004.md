# Task Contract：兼容 KV/MVCC 消息与基础错误

## Status

COMPLETED（2026-10-11 主模型验收含 R2 修复：原验收证据有效；R2 major 修复后复核——复现用例转为 EtcdError 且 ==ErrFutureRev true、go test ./api/... ok（9 组已知普通描述 + 未知原样 + 既有用例无回归）；R2 复查 agree 无 findings；deviation none；上游冲突 none）。Required Evidence 见执行者报告（agent transcript ExecT004/FixT004）与 R2 复查记录。

## Task

- ID：TASK-004；Source：[Todo](../tasks/todo.md#task-004)。
- Result：无需调查即可按冻结素材落成基础compat DTO/rpctypes，生成并编译。

## Authority Sources

[Spec v2](../spec/native-interface-refactor.md) §2/§6，[API v2](../design/native-api-contract.md) §2/§7/§9，[ADR040](../docs/adr/ADR-040-native-api-compatibility-boundary.md)复制/类型边界，[ADR041](../docs/adr/ADR-041-native-contract-scope-and-errors.md)公开映射；Input Revisions为[Plan §2](../tasks/plan.md)摘要、Todo v1；Depends on：TASK-003 module/script。

## Read Order / Trusted Knowledge

本Contract → [手册](../tasks/execution-handbook.md) §0/§2/§7 → [完整兼容素材](../design/compatibility-materials.md) §1/§2 → 自己的目标文件/003输出作编辑上下文。**不去../etcd或../kubernetes核实字段、闭包或错误。**

已确定：mvcc六字段/两Event常量、KV所有Compare/RequestOp/ResponseOp递归DTO、Header四字段、sort/filter/lease flags；native无法表达不支持字段，但compat必须保留它们用于拒绝。gofast保mvcc enum_prefix=false与rpc默认prefix差异；无native路由字段，无auth/version/注解imports。普通源码来源链接仅追溯。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-004/AC-01 | C1/P1 | V1、V3 |
| TASK-004/AC-02 | C1、C2/P1 | V1 |
| TASK-004/AC-03 | C2/P2 | V2、V3 |

## Change Targets

### C1：基本schema（拟新增）

- Files：`proto/protos/etcdcompat/mvcc.proto`、`kv.proto`；生成输出`client/go/api/v3/mvccpb/mvcc.pb.go`、`etcdserverpb/kv.pb.go`。
- Structure：素材§1/§2的完整消息/enum/oneof；函数不适用。
- Current：不存在own compat源/Go DTO。
- Target：原样落冻结code块，namespace/go_package/大小写与gogo选项准确；每个import由已存在输入满足。
- Interface：I1，generated只可由003脚本更新。

### C2：必要rpctypes（拟新增）

- File：`client/go/api/v3/v3rpc/rpctypes/error.go`；如module因真实依赖需要，允许更新`client/go/go.mod/go.sum`中已固定的grpc/protobuf/gogo依赖，不引入完整etcd client。
- Type/Functions：EtcdError{code,desc}、Code/Error，ErrGRPC*和Err*九组、MetadataRequireLeaderKey/MetadataHasLeader、Error/ErrorDesc，精确清单与描述见手册§7。
- Current：不存在本地错误定义。
- Target：canonical可比较sentinel和纯旧错误识别；unknown error原样、nil保持nil；原生分类不依赖这张字符串表。
- Interface：I2。

## Preconditions

003固定工具/script/module；现有gogo.proto只作编译输入；来源信息已由主模型确定，不由worker补闭包。

## Postconditions

- P1：基础compat生成可编译，KV/MVCC相互引用闭合，无canonical重名descriptor。
- P2：必要错误和metadata字符串真实、对应grpc类别准确，供未来wrapper/mapper直接使用。

## Owns

C1/C2、对应生成输出、SOURCES.md追加实际文件/裁剪记录；不改003生成策略。

## Does Not Own

附属四schema、native类型、client facade/网络、Rust服务/生成、重新决定支持子集。

## Invariants

自有类型不是上游alias；不要删不支持flags后执行；不用native Region/Epoch污染compat；generator固定gofast，禁止手改pb.go。

## Interfaces

- I1：素材§1/§2及API7，Go包分别为own api/v3/mvccpb/etcdserverpb；canonicalimport改成own，无其他字段变化。
- I2：手册§7全部函数/常量和值；EtcdError可比较、Code()codes.Code、Error()string、Error(error)error、ErrorDesc(error)string。
- Callers：005 imports kv/mvcc；006/007 Cmp/aliases；008 Watch.Err；009 typed error映射。不让消费者修改字段访问来适应错误生成。

## Allowed

仅C1/C2+生成输出和指定SOURCES记录；局部私有error map实现自由；运行固定脚本与build/有行为意义的error语义验证。

## Ask First

素材/来源与已有前置矛盾，Go命名生成不符，需要新增消息/依赖/别名或修改脚本策略。

## Forbidden

外部源码调研/重裁定闭包，auth/version/http/openapi、grpc旧服务生成、丢flags、NativeError公开包装、网络功能、手改生成物、源文本/字段计数永久测试。

## Verification

- V1：仓库root的`cd client/go && ./generate.sh && go build ./api/...`作为实际执行命令（工具cwd等价）→mvcc+KV/error包成功，非生成注解依赖不存在；不宣称ABI全量通过。
- V2：行为场景：Error(nil)=nil；已知FutureRev status转对应可比较EtcdError，未知status原样；Code/desc保留。用真实函数/常量，禁止mock echo或只测试抄写。运行`go test ./api/...`，无永久用例则记录实际编译检查而非声称测试。
- V3：对C1/C2 interface与实际编辑范围核对，确认未读外部作语义调查、无新增闭包。

## Required Evidence

源/生成/符号列表、固定工具与V1输出、V2实际场景结果、接口范围报告、Task AC逐项证据、deviation/假设冲突或none；当前待执行。

## Stop Conditions

前置工具/输入不符；生成命名/shape不同；必须新增未冻结消息/接口；发现须改own schema以外范围。报告具体差异，不自己再去外部验证。
