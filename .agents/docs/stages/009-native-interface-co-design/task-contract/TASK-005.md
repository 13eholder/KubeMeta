# Task Contract：附属兼容消息闭包

## Status

COMPLETED（2026-10-11 主模型验收：范围仅四份新 proto + 四份生成 .pb.go + etcdcompat/SOURCES.md 更新；复核 generate.sh/build exit=0；素材 §3–§6 程序化全等（verbatim=True）、无 service/grpc 产物、12 份生成物重复 sha 一致且 004 产物零漂移；AC-01～03 证据完整；deviation none、上游冲突 none（client/go/SOURCES.md 时点表述观察交 R3 核对））。Required Evidence 见执行者报告（agent transcript ExecT005）。

## Task

ID：TASK-005；Source：[Todo](../tasks/todo.md#task-005)。Result：四类必要类型闭包与真实生成，不注册/实现其服务。

## Authority Sources

[Spec v2](../spec/native-interface-refactor.md) §6/7C，[API v2](../design/native-api-contract.md) §2/§7，[ADR040](../docs/adr/ADR-040-native-api-compatibility-boundary.md)必要闭包，[ADR041](../docs/adr/ADR-041-native-contract-scope-and-errors.md)运行边界；[Plan §2](../tasks/plan.md)输入摘要与Todo v1。Depends on：004 KV/MVCC/common Header与003脚本。

## Read Order / Trusted Knowledge

完整Contract → [手册](../tasks/execution-handbook.md) §0/§1.2/§2/§3/§4.3 → [兼容素材](../design/compatibility-materials.md) §3–§6完整code块 → 只读自己源文件/004生成输出/003脚本作为输入，不调查外部源码。

已核实：WatchResponse.events tag11，不是连续字段8；LeaseGrant使用大写ID/TTL；Member保ID/peerURLs/clientURLs/isLearner；Status包含DowngradeInfo必要DTO而非运行能力。这些不是worker可重裁剪的候选。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-005/AC-01 | C1–C4/P1 | V1、V2 |
| TASK-005/AC-02 | C1–C4/P1 | V1 |
| TASK-005/AC-03 | C1–C4/P2 | V2 |

## Change Targets

### C1：watch.proto（拟新增）

File：`proto/protos/etcdcompat/watch.proto`；Structure：WatchRequest/WatchCreateRequest含FilterType/WatchCancelRequest/WatchProgressRequest/WatchResponse；函数不适用。Current无本地附属DTO；Target按素材§3，imports只kv/mvcc/gogo，flags/presence/编号完整；Interface I1。

### C2：lease.proto（拟新增）

File：`proto/protos/etcdcompat/lease.proto`；Structure：LeaseGrantRequest/Response；Target保ID/TTL/error/header，没有KeepAlive/Revoke等闭包；Interface I1。

### C3：maintenance.proto（拟新增）

File：`proto/protos/etcdcompat/maintenance.proto`；Structure：StatusRequest/Response、DowngradeInfo；Target素材§5所有public字段，保依赖不实现其RPC；Interface I1。

### C4：cluster.proto（拟新增）

File：`proto/protos/etcdcompat/cluster.proto`；Structure：Member、MemberAdd/Remove/List/Promote request/response；Target素材§6，不加MemberUpdate/Auth/Cluster运行；Interface I1。

生成输出为`client/go/api/v3/etcdserverpb/{watch,lease,maintenance,cluster}.pb.go`，由脚本更新，不手改。允许追加`proto/protos/etcdcompat/SOURCES.md`明确对应消息来源。

## Preconditions

004基本schema和Header/MVCC已真实生成；003入口增量自动枚举，不因本任务去改变生成策略。

## Postconditions

P1：四源依赖闭合且保Go形状，all api包可编译。P2：只生成消息，不启用任何附属服务/网络loop/成功fake。

## Owns

C1–C4、对应生成输出和来源记录。

## Does Not Own

基本KV/MVCC、GoClient/helpers/wrapper、native schema、Rust注册、附属RPC实现。

## Invariants

用户fake运行入口只允许明确不可用，不是虚假成功；metadata/routing字段只native；gogo生成不换现代插件、注解闭包已冻结。

## Interfaces

I1：素材四完整source及其publicGo初始ism，methods不适用；无Service定义。Callers：006 aliases/ABI、008Watch纯方法与管理声明；不要求worker确定新的依赖。

## Allowed

仅C1–C4及生成/来源记录；运行现有脚本与api build。普通文件注释可解释字段，不改变上游ABI。

## Ask First

既定材料生成失败/不闭合、缺工具、必须新增第七schema或修改004字段。先报具体差异。

## Forbidden

外部调查/重选闭包，注册旧/native Watch等，后台loops，默认leader/header、KeepAlive/Auth/version注解/手改生成物或字段抄写永久测试。

## Verification

- V1：cwd client/go，`./generate.sh && go build ./api/...`→新四源和已有基本源真实生成编译；输出Member.ID/Lease ID TTL/Status等形状满足手册，错误不靠手改修复。
- V2：生成descriptor与编辑范围核对：四schema没有Service、imports闭合且无多余闭包；所有修改仅C1–C4/生成/来源。不会以产物存在宣称业务实现，也不永久测字段复制。

## Required Evidence

源/生成消息列表、实际固定工具命令与输出、接口/范围报告、逐AC证据、deviation/假设冲突或none；当前待执行。

## Stop Conditions

前置不成立、材料缺失或ABI变化；无法按既定命名生成；需要越权修改/新业务或未知接口。停止交主模型，不重新探索外部库。
