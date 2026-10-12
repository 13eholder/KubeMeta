# Task Contract：Go options 与受限 Txn 表达

## Status

COMPLETED（2026-10-11 主模型二次验收含 R3 修复：不合 op 类型 options 构造 panic 按主模型映射落地（17 非法组合+全合法组合用例），DTO 静默丢失消除，008 合法组合未误伤；复核 build/vet/test 全绿；R3 复查 agree 无 findings；deviation none；上游冲突 none）。

## Task

ID：TASK-007；Source：[Todo](../tasks/todo.md#task-007)。Result：必要真实构造/helpers和单层表达，保留不支持参数给正规化拒绝，不实现网络Commit。

## Authority Sources

[Spec v2](../spec/native-interface-refactor.md) §5/§6，[API v2](../design/native-api-contract.md) §7.3/7.4，[ADR041](../docs/adr/ADR-041-native-contract-scope-and-errors.md)受限语法/7C；[Plan §2](../tasks/plan.md)摘要与Todo v1。Depends on：006 types和004/005 DTO。

## Read Order / Trusted Knowledge

Contract → [手册](../tasks/execution-handbook.md) §0/§4/§5 → API7 helpers/四模板 → 只读006建立的同包types与自己的目标文件。禁止外部源码调查；所有必要helper签名/参数效果、prefix算法与错误边界已给。

例子：OpGet(k,WithRev(1),WithLimit(2))必须保R1/limit2，不提前改成latest；WithPrefix("foo")的end为fop，allFF为00 sentinel，09须拒绝无界而不是字面00；Compare(ModRevision(k),"=",0)要有MOD union=0，而不是missing。WithLease(7)/PrevKV=true必须保留供09拒绝，不能静默变0/false。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-007/AC-01 | C1–C3/P1 | V1、V2 |
| TASK-007/AC-02 | C1、C2/P1 | V1、V2 |
| TASK-007/AC-03 | C1–C3/P2 | V2、V3 |

## Change Targets

### C1：Op/Cmp构造（接续修改）

Files：`client/go/client/v3/op.go`、`compare.go`；已由006创建types。

Functions：拟落地OpGet/OpPut/OpDelete、GetPrefixRangeEnd、必要WithRange/Prefix/Rev/Limit/CountOnly/KeysOnly/Lease/PrevKV/ProgressNotify/CreatedNotify；Version/ModRevision/Compare及必要内部int64转换。

Target：手册4确定效果/原构造错误行为与必要API签名；无OpTxn/Value/LeaseValue/Sort/FromKey扩出。source标签不得丢ignore/unsupported信息；若DTO用户直接带其他flags，09仍能拒绝。

### C2：单层Txn表达（拟新增）

File：`client/go/client/v3/txn.go`；Structure：实现006 Txn接口的私有表达类型。

Methods：If(...Cmp)Txn、Then(...Op)Txn、Else(...Op)Txn记录原参数，Commit()(*TxnResponse,error)网络执行仍明确panic；私有转换为own pb.TxnRequest用于纯正规化输入，不新导出公开自有Txn替代方法。

Target：必要三链式表达不拆网络读写；四模板合法性由09单一正规化实现，不在此复制一套executor/metadata规则。私有数据/方法名自由，公开签名固定。

### C3：上下文/Compact options（拟新增）

Files：`client/go/client/v3/ctx.go`、`compact_op.go`；Functions WithRequireLeader、WithCompactPhysical，CompactOp/CompactOption数据声明。

Target：手册4.1的metadata复制与physical flag；无withVersion/version包、网络Compact/leader探测、retry/balancer。

## Preconditions

006完整types可编译，004/005 DTO和错误事实已提供；无新增public API需要执行者裁定。

## Postconditions

P1：真实纯参数/表达能形成必要DTO输入，所有语义信息保留。P2：public ABI不变、网络runtime仍不可用，私有表示不成为第二执行器。

## Owns

C1–C3局部纯行为；006同文件Op/Cmp权威显式交接到此，顺序执行。

## Does Not Own

合法模板/参数最终正规化09，Kubernetes包装08，网络Get/Txn/构造runtime，native schema/Rust。

## Invariants

保留helper签名与context原数据；负数/unsupported不silent strip；不对region/epoch/header造默认；7C只纯表达。

## Interfaces

Consumes：006 publictype＋own兼容protobuf。Produces：APIhelpers/Txn链式签名，私有DTO转换。Callers：008 wrapper的Op/Cmp调用，09只消费DTO，不依赖本包内部Op、避免导入循环；012编译见证。

C1/C2/C3公有签名以手册/API确定清单为准；私有helpers可选，不规定函数体分支写法。已有Config/Client/interfaces声明本任务不改。

## Allowed

仅C1–C3；必要行为用例`client/go/client/v3/op_test.go`（prefix边界/参数保留）、`txn_test.go`（表达给正规化，不测网络panic）；纯helper内部实现自由。

## Ask First

公有helper/类型需要增删或来源材料不够；必须引入新executor/跨包循环或触碰06其他文件。

## Forbidden

外部复查语义/选择闭包、重复四模板executor、自己returnfakeTxn成功、先drop非法flag、自动region/cache、网络loop、trivial getter/panic/source-text永久测试。

## Verification

- V1：手册prefix例与非UTF8字节边界、Rev/Limit/Lease/PrevKV/对比union0等行为→`go test ./client/v3 -run 'TestPrefix|TestOpOptions|TestTxnExpression'`；测试名拟新增，只对有消费者可见差异的参数/边界，不测只赋字段。
- V2：`go build ./client/v3`；一次性原journal链式表达编译见证（不执行Commit），无自有方法重写；确认DTO中同key/必要flags保留。
- V3：scope/import/public symbols人工核对，无运行/额外API，接口对006/008稳定。

## Required Evidence

C1–C3/public/private符号和文件、V1实际行为输出、V2编译见证、V3边界报告、AC映射、deviation/上游冲突或none；当前待执行。

## Stop Conditions

006types缺失、描述不够执行、必需新API或额外网络职责；report给主模型，不去外部查一个新方案。
