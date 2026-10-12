# Task Contract：Kubernetes 包装与附属纯结果方法

## Status

COMPLETED（2026-10-11 主模型验收：范围仅 kubernetes/{interface,client}.go + watch{,_test}.go；复核 gofmt/build/vet、调用者 ABI 见证编译、四个 Watch/Event 纯方法测试通过；Revision 四处均取 Header.H、成功 KV 保持 nil、无 loop；AC-01～03 证据完整；deviation none、上游冲突 none）。Required Evidence 见执行者报告（agent transcript ExecT008）。

## Task

ID：TASK-008；Source：[Todo](../tasks/todo.md#task-008)。Result：五方法/options/结果/字段完整包装与必要Watch/Event纯方法，不实现Go连接runtime。

## Authority Sources

[Spec v2](../spec/native-interface-refactor.md) §4.4/§6.1，[API v2](../design/native-api-contract.md) §7.2/7.4/§8，[ADR041](../docs/adr/ADR-041-native-contract-scope-and-errors.md)drop-in/7C；[Plan §2](../tasks/plan.md)摘要与Todo v1；Depends on：007 helpers与006 types。

## Read Order / Trusted Knowledge

Contract → [手册](../tasks/execution-handbook.md) §0/§1/§3/§4.2–4.3/§6 → API7.2/8 → 只读自身目标与06/07接口。禁止重读K8s/etcd判断wrapper行为。

具体事实：`Client`同时匿名*clientv3.Client＋公开`Kubernetes Interface`；字段可由调用者替换。Get/List包装Revision=H而非R，成功Put/Delete的KV保持nil，失败GetOnFailure时取同次Txn Range恰一条。List续页end不变，Count是剩余请求区间总数。手册已给完整输入表达和Watch纯方法优先级，不让执行者再推导。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-008/AC-01 | C1、C2/P1 | V1、V3 |
| TASK-008/AC-02 | C2/P1 | V1、V2 |
| TASK-008/AC-03 | C3/P2 | V1、V2、V3 |

## Change Targets

### C1：五方法声明（拟新增）

File：`client/go/client/v3/kubernetes/interface.go`；Types：Interface、Get/List/Count/Put/DeleteOptions与四结果type，API7.2完整声明。

Target：public字段/值与指针/LeaseID准确，CountOptions{}保原签名；无自有RangeOptions代替既有输入。Interface I1。

### C2：包装（拟新增）

File：`client/go/client/v3/kubernetes/client.go`；Types Client，New；Methods Get/List/Count/OptimisticPut/Delete；私有kvFromTxnResponse可直接按手册行为实现。

Target：完整双字段结构、成功New自赋值条件，原参数链式表达与真实返回结果；底层New/网络仍panic，不通过调用空interface谎称包装运行可用。所有派发用06公开接口，不能新建第二executor。

### C3：附属纯结果方法（拟新增）

File：`client/go/client/v3/watch.go`；Methods Event.IsCreate/IsModify、WatchResponse.Err/IsProgressNotify，使用006 types与04 rpctypes。

Target：手册4.3确切判定/优先级，不watch loop、不backfill假events、不额外定义同名result。

## Preconditions

006已满足types/提升，007必要helper实际存在；04 errors和05DTO闭合。禁止为前置不成立而把缺失字段换成getter/别名。

## Postconditions

P1：源码包装编译、必要调用表达未改变；全部Revision/current-KV语义已按确定事实实现。P2：纯方法真实，无完整runtime/假成功。

## Owns

C1–C3；构造/runtime假入口不升级，types本体归006，不重复定义。

## Does Not Own

09 normalize/响应解码/公开错误，网络执行/缓存，native消息，Config/Op结构，新增API。

## Invariants

仅换import的ABI；成功构造条件≠本轮构造已实现；不能追加Get填CAS结果、不能填成功KV；事件纯方法≠stream可运行。

## Interfaces

I1为API7.2完整签名/type；C2公开Client两字段与New(cfg clientv3.Config)(*Client,error)，五方法消耗已有Core.KV。C3方法固定手册4.3，输出bool/error不变。Callers：真实K8s .Kubernetes五方法与testserver字段注入；001…资料已说明，worker不再查。

## Allowed

仅C1–C3；必要行为验证可落`client/go/client/v3/watch_test.go`（progress/cancel/compaction优先级），包装更多实际结果边界由09纯adapter与012消费者/真实调用组合验证；局部helper自由。

## Ask First

资料与前置接口矛盾，必须补符号/改类型/开放New runtime或修改06/07文件。

## Forbidden

外部调研/对比源、修改K8s调用语法、绕公开Kubernetes字段、newRangeOptions替代、success填KV、改R覆盖H、第二执行器、网络loop/空channel假成功、永久mock-echo/getter/panic/source-text测试。

## Verification

- V1：cwd client/go，`go build ./client/v3/...`；一次性编译见证用API五方法、结构字面值和替换`kc.Kubernetes`、提升Methods，编译成功且不执行New。
- V2：`go test ./client/v3 -run 'TestWatchResponse|TestEvent'`（有新增合法行为case才写）；空events+H非零进度、Created/Canceled排除、compaction/cancel优先级准确。包装结果用手册6实际数据输入结合09/012证据，不永久mock返回输入再echo。
- V3：实际接口/范围核对，三文件不引入loop，不偷换头revision/指针/公开字段；没有无依据外部查证。

## Required Evidence

C1–C3/私有helpers、编译见证命令与来源、实际V2结果及跨任务证据引用、scope、AC证据、deviation/假设冲突或none；不能写完整K8s运行通过。

## Stop Conditions

前置类形缺失、必须选择未知行为、编译需改调用者表达式、范围要求网络实现；停止交主模型，不自行外查。
