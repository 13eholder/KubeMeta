# Task Contract：跨产物验收与活文档同步

## Status

COMPLETED（2026-10-11 主模型验收：C1 消费者 ABI 编译见证 exit=0（未执行）；C2 真实跨语言互通（fixture 真实 endpoint、显式 header/context 的 Go 薄调用器：历史 R=1 value=old/H=2、陈旧 CAS FailedReadCurrent 无副作用、SIGINT 干净退出）；C3 四活文档迁移由主模型完成（原生现状、7C 源码级声明、历史裁定来源保留）；C4 两份证据文件落盘、Spec AC-01…14 逐项区分；V3 全量构建/测试/fmt/clippy 绿；V5 机械检查 0 PeerMismatch/单一 native 注册；deviation：3 处披露（offline 构建、go1.25.14 重跑对齐、转义还原）；上游冲突 none）。Required Evidence 见执行者报告（agent transcript ExecT012）与 verify/{implementation-results,task-012-evidence}.md。

## Task

ID：TASK-012；Source：[Todo](../tasks/todo.md#task-012)。Result：按既定资料执行完整编译/真实行为见证与当前活文档同步，不承担遗漏业务的补实现。

## Authority Sources

[Spec v2](../spec/native-interface-refactor.md) §7/§9全AC，[API v2](../design/native-api-contract.md) §10，[ADR041](../docs/adr/ADR-041-native-contract-scope-and-errors.md)完整范围，[testing](../../../conventions/testing.md)/[module-boundaries](../../../architecture/module-boundaries.md)。Input Revisions为[Plan §2](../tasks/plan.md)固定摘要、Todo v1；Depends on：008包装、009适配、011真实native服务（其前置递归全部需实证）。

## Read Order / Trusted Knowledge

Contract → [执行手册](../tasks/execution-handbook.md)完整业务/上下文（不重读外部源）→ [验证recipe](../tasks/verification-recipes.md)完整输入 → Spec9矩阵 → 实际前置证据与下列自有目标。不得把Go/K8s知识校验外包给自己；source只可机械作为编译输入，不能自行改变调用以通过。

具体事实：编译见证函数不执行witness/New/网络，native运行见证真实Rustfixture给CID/RID/epoch；历史R1输出value1但H4，List续页count3→2→1而非页长，四CAS/拒绝前后版本输入已完整成文。结果不以message文本/回显/字段长度计数证明；不制造独立peer_id runtime测试。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-012/AC-01 | C1、C2/P1 | V1、V2 |
| TASK-012/AC-02 | C2、C4/P2 | V2、V3、V5 |
| TASK-012/AC-03 | C3、C4/P2 | V4、V5 |

## Change Targets

### C1：实际消费者编译见证

Targets：recipe A完整临时main.go/module；仅自身temp目录。若需永久ABI fixture，拟新增`client/go/abi/consumer.go`只含该编译输入，不作为SDK运行路径、不写wiring/source-text测试。

Target：只换固定两个业务import前缀，完整signature/field/提升调用编译；不会调用New/不运行程序。真实K8s副本编译如采用，仅temp副本import/module机械替换，不写../kubernetes或重新调查该树。

### C2：实际RPC与回归见证

Targets：011已建立`server/tests/server.rs` native真实行为、09已有pure compat用例；owned temporary目录按recipe D完整Go程序与E完整Rust fixture启动/调用，不修改repo生产文件。

Target：真实跨语言网络互通与结果，明确实际endpoint/CID/RID/epoch；不使用C.New/fake Scheduler，不补生产hook。endpoint由E自有fixture定义的stdout第一行提供，不parse生产日志措辞，不让worker发明额外元数据API或修改现有fixture。

### C3：当前活文档迁移（修改）

Files：`.agents/docs/architecture/api-subset.md`目标调用面/当前wire/错误/转换边界；`request-flow.md`serve注册/请求头/读写错误与保持生命周期；`module-boundaries.md`service/node根消费（依赖方向不得扩大）；`.agents/docs/design/multiple-raft-scheduler-v2.md`§8.4/阶段0旧传输选择。

Target：真实已完成native能力、Go源码而非完整runtime、Scheduler只schema；记录域内保障不变，不把未来TSO/全范围/恢复写成current；旧Vendor Header方案被本轮native取代，历史裁定来源保留。

### C4：本任务/全AC证据（拟新增记录）

Files：本层`verify/implementation-results.md`、`verify/task-012-evidence.md`；每个任务自身Required Evidence由其执行者/主模型维护，本任务只引用不伪写他人COMPLETED。

Target：Spec AC-01…14完整生成/编译/行为/规则区分，当前检查与未适用项明确；DRAFT/READY/COMPLETED治理不由本文偷换。无codebody变更。

## Preconditions

所有直接/间接依赖经COMPLETED合规与真实证据；实际工具版本/接口来自已成文资料。不能在验收阶段替前置补未实现能力。

## Postconditions

P1：实际必要调用者编译与explicit native raw调用成功或如实失败，不假称完整K8s。P2：全部Spec当前AC有实际证据/适用说明，活文档真实、相对links/契约索引一致，无可返回PeerMismatch/旧wire/shim。

## Owns

C1–C4验证输入/证据与四活文档精确章节；在主模型审阅后回沉淀，非拓扑/业务重设计。

## Does Not Own

任意生产Rust/Go修复或新功能、上游Spec/ABI修改、前置任务状态伪完成、部署/恢复/fullSDK/控制面。

## Invariants

无注入/冒烟/cfg hooks；AC真实数据/版本/副作用/transition而非wording/forward echo；peer_id真实检查未实现不捏造test；7C/有限Region不扩。

## Interfaces

C1 compile输入recipe固定，runtime执行禁用；C2实际endpoint与身份来自fixture，数据/预期手册6固定；C3只是记录已验收接口/出口，signature无额外变化；C4完整Evidence不是新API。Callers：主模型接受交付时消费这些证据，后续实现者不再外查语义。

## Allowed

仅C1–C4，前置真实测试/构建命令和临时生成薄调用器；删除自己的tmp；普通证据组织自由。不能改生产/前置测试以掩盖失败，失败回给对应Task。

## Ask First

新永久跨语言fixture、现有endpoint输出不够、资料与实际type/run不符、需修复前置产物；上游接口/范围变化。

## Forbidden

外部重新调查、改调用表达式/删失败调用、执行编译witness的panic网络、fake header/producer、注入/冒烟/日志措辞断言、顺手改生产、引用旧通过冒本次、把文档检查当runtime通过。

## Verification

- V1：recipe A完整代码，temp module require ownmodule@v0.0.0/replace到实际client/go，`go build .`→调用表达完整编译但不执行；来源明确，不用反射/count代替ABI。
- V2：按recipe E启动独立实际Rust fixture、按D运行完整Go薄调用器，确认old R/current H、失败CAS回读且未写；同时`cargo test -p server --test server`和现有adaptersuite覆盖完整手册6。缺工具/前置或失败就stop，不跳过跨语言证明；结束正常SIGINT/删除owned temp，不注入/冒烟。
- V3：recipe C所有实际生成、cargo/go build/test/fmt/clippy→记录输出；不因filter空/脚手架存在宣称行为成功。
- V4：读取真实四活文档/所有新Markdown targets/Task AC/Contract status与依赖，links存在、镜像一致、完整SpecAC证据；checker可由主模型给定/持有，使用本次结果，不复用历史。
- V5：人工scope/接口/源码注册/信封/模块依赖报告，现有peer_id阶段边界正确；全部AC分清生成/ABI/运行/审查，不以tests通过为唯一合规证据。

## Required Evidence

全部生成/命令/薄调用真实输入与结果、编译见证原文与来源、AC-01…14对照、四活文档变更、修改/符号与私有helpers、scope，deviation/假设冲突或none；如失败明确交回哪个Task，不写假完成。

## Stop Conditions

前置未完成或证据不真，工具/接口或资料不成立，需production修复/新能力、必须发明额外验证或读取外部语义；停止给主模型，不在验收权限下补完。
