# Task Contract：Go 核心 ABI 与不可用运行入口

## Status

COMPLETED（2026-10-11 主模型二次验收含 R3 修复：接口对齐 §7.3（Close 仅 Client/Watcher，删除 KV/Lease/Maintenance/Cluster 越界要求与无用实现）、go doc 导出面一致、008 witness 不受影响、SOURCES.md 追加当前状态；复核 build/vet/test 全绿；R3 复查 agree 无 findings；deviation：无用 Close 实现实际位于 interfaces.go（契约笔误，已披露）；上游冲突 none）。

## Task

ID：TASK-006；Source：[Todo](../tasks/todo.md#task-006)。Result：完整可编译的必要Go类型/接口/字段声明和明确不可用runtime，不让后续任务补一个缺失类型才能编译。

## Authority Sources

[Spec v2](../spec/native-interface-refactor.md) §1.2/§6.1，[API v2](../design/native-api-contract.md) §7.3/§7.4；[ADR041](../docs/adr/ADR-041-native-contract-scope-and-errors.md)7C；Input Revisions：[Plan §2](../tasks/plan.md)固定摘要、Todo v1。Depends on：TASK-005完整DTO与004 rpctypes。

## Read Order / Trusted Knowledge

完整Contract → [执行手册](../tasks/execution-handbook.md) §0/§1/§2/§3 → API §7.3/7.4 → 只读前置api生成输出及自身目标文件。所有Config字段/types/方法闭包已给，禁止外部源码复核或自行决定增减。

硬事实：Client有KV/Watcher/Lease/Maintenance/Cluster字段及提升；Client.Close明确声明消除两Close歧义；futureCtor尚未实现，本轮New明确panic。NoLease=0；WatchChan是receive-only，WatchResponse.Header是值不是指针，LeaseGrantResponse嵌入Header指针且ID是LeaseID。不能用native现代类型替代兼容gogo类型。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-006/AC-01 | C1–C4/P1 | V1、V2 |
| TASK-006/AC-02 | C2/P2 | V1、V2 |
| TASK-006/AC-03 | C1–C4/P1/P2 | V1、V2 |

## Change Targets

### C1：Config（拟新增）

File：`client/go/client/v3/config.go`；Structure：手册§3完整Config声明；Function不适用。Current无package；Target全部public field/type/tag一致，不复制ConfigSpec/配置加载/认证dial；Interface I1。

### C2：Client与网络接口（拟新增）

Files：`client/go/client/v3/client.go`、`interfaces.go`；Types：Client、KV、Txn、Watcher、Lease、Maintenance、Cluster；Methods：API7.3完整集合。

Target：网络/管理/构造入口明确panic，Client字段与提升签名保持；不让有效入口靠空结果/nil接口意外panic替代明确不可用。阶段没有成功构造，不能以这些声明宣称连接/Close执行。Interface I2。

### C3：result/types（拟新增）

File：`client/go/client/v3/types.go`；Structure：手册§3所有named response aliases、LeaseID/NoLease、LeaseGrantResponse、Event/WatchChan/WatchResponse/常量；纯Event/Watch方法主体归008的watch.go，不在此重复实现。

Target：DTO引用闭合、指针/值/大小写准确；Watch私有closeErr/cancelReason保留供008。Interface I3。

### C4：Op/Cmp声明（拟新增）

Files：`client/go/client/v3/op.go`、`compare.go`；Types：Op、OpOption、Cmp；Txn接口可在C2中声明。

Target：为所有接口形成完整可编译类型输入。Cmp是own pb.Compare named type，Op为实际操作/flags的私有数据声明，不能只留下缺失type或占位空返回。Op私有字段表示按手册4的必要信息保留；真实构造/helpers/存储行为归007串行接续。Interface I4。

## Preconditions

005所有own api types可编译，API完整源已成文；不消费不存在的原型，不去外部找签名。

## Postconditions

P1：core package当前可独立go build，不依赖007尚未创建的类型。P2：只是ABI/panic capability，本轮无完整runtime/假成功；后续008能在此类型上编译包装。

## Owns

C1–C4的decl/不可用入口；op/compare文件在006完成后明确移交007，watch纯方法在008新增文件；无并发编辑。

## Does Not Own

options/Txn编译、Kubernetes包装、兼容schema/generated、纯adapter09、网络连接/cache/TSO/Scheduler。

## Invariants

仅import前缀迁移仍可编译；必要公开关系不可隐藏/改变；用户7C排除runtime，未实现入口不fake成功；不引入完整clientv3 runtime。

## Interfaces

- I1：手册§3 Config逐字段；Json tags是编译/序列化声明，不实现其默认dial语义。
- I2：API7.3所有固定签名，Client匿名字段保持方法提升，root Close明确；实现体不可用但签名真实。
- I3：手册3明确named type与fields；不能alias canonical上游包以规避own闭包。
- I4：Cmp/Op/OpOption/Txn names及public signature保持；私有字段可等价实现，007可调整这些私有表示，不改public契约。
- Callers：007 helpers/表达、008 `kubernetes.Client`匿名嵌入及Kubernetes字段；09不import本包，消费DTO；012真实编译见证。

## Allowed

仅C1–C4，必要已固定go.mod/go.sum依赖的机械加入；普通私有helper自由；为不可用方法提供明确panic，不创建网络/空executor替代真实能力。

## Ask First

既定field/signature无法编译，需额外public类型、源闭包或依赖变化，必须跨入007/008业务。

## Forbidden

外部调查、隐藏公开字段、现代化别名/WatchChan、fake成功/关闭channel、网络runtime/后台loop、node调度、trivial panic永久测试、未冻结OpTxn/Value/Auth API。

## Verification

- V1：cwd client/go，`go build ./client/v3`及`go test ./client/v3`（只运行已有非trivial用例；此任务无必要永久panic测试）→类型/接口互相引用闭合。
- V2：用一次性编译见证保留Config literal、Client字段/提升、所有API7.3声明，`go test`/`go build`证明public ABI，不执行New/panic能力。人工审查import/修改范围和无runtime，不用源码计数测试。

## Required Evidence

全部public symbols/fields及文件列表、V1/V2编译输出/见证来源、scope报告、Task AC证据，deviation或none与上游假设冲突或none；不声称完整调用者/网络通过。

## Stop Conditions

前置DTO或签名与资料矛盾；必需未知type；无法保持方法提升或生成形状；继续需改合同外文件。停止交主模型，不外查补架构。
