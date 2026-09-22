# Task Contract：移除本轮新增故障注入

## Status

COMPLETED

## Task

- ID：TASK-006
- Source：[父任务](../tasks/todo.md) TASK-006。
- Result：移除用户撤销的本轮故障注入，不改变生产错误收尾。

## Authority Sources

- 用户直接授权：本轮引入全量故障注入属于决策失误，移除相关代码和文档。
- 主 Spec r6；ADR-035 r1 资源级收束继续有效；前序任务完成状态仅为历史。
- 输入：2026-09-22 node.rs、server.rs、raft/state_machine.rs 当前实现；原共享配置和时序 gate 不变。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-006/AC-01 | C1 / P1 | V1 |
| TASK-006/AC-02 | C2 / P2 | V2 |

## Change Targets

- C1：修改 server/src/node.rs 的 NodeStorage/create_peer/add_peer/bootstrap/build_raft/ready/test_support：删除 CreateFaults、实例计划、arm_create_faults、测试参数及人为二次 initialize，合并仅服务注入的包装；删除 test_bootstrap_partial_failure 与仅被它消费的 helper。修改 server/src/raft/state_machine.rs 的 StateMachine::new/apply/get_current_snapshot：删除 TestFaults/new_with_faults 和人为 StorageError 分支，构造统一走真实实现。修改 server/src/server.rs 的 Server/bind/serve：删除 fail_serve、bind_with_listen_fault、fail_listen 及仅服务注入的 bind 包装，删除 test_listen_failure_cleanup/test_serve_error_exit。真实端口冲突、未登记实例直接关闭、状态机释放、正常与并发关闭测试保留。
- C2：本 Stage 的 spec/multiple-raft-skeleton.md、tasks/plan.md、verify/VERIFY.md，以及 architecture/request-flow.md：删除作为现行要求/证据的故障注入细节和被删除测试名，记录用户撤销与当前验证范围。原 task-contract/TASK-003.md 及 verify/baseline-task003-r4.txt、baseline-spec-r4.txt 是历史输入：不改终态验收或伪造原始基线，当前文档只保留最小历史指向并注明旧注入验收不再适用。其他 Stage 不修改。

## Preconditions

用户已批准移除；生产真实错误处理、ADR-035 资源级关闭保证不变。

## Postconditions

- P1：C1 专用注入机制、消费者与冗余包装全部移除；测试和生产采用同一构造路径。
- P2：C2 无现行注入要求、无将删除测试列为当前证据的描述，历史记录与当前事实明确分开。

## Owns / Does Not Own

拥有 C1/C2 移除；不拥有生产关闭重新设计、删除此前已有并发 TestGate、删除正常行为验证、旧 Stage 改写或提交。

## Invariants

真实错误仍传播并收回已创建资源；状态机释放通知、共享关闭与 permit 归属保持；不增加替代故障框架。

## Interfaces

生产出口保持签名与语义；删除测试专用出口及其所有调用。build_raft/ready 移除 cfg(test) 参数，全部本文件调用同步；StateMachine::new 仍返回三元组；Server::bind/serve 保持公共签名。修改已有导出符号前用可用 LSP references 核对调用。

## Allowed

仅 C1 三源码、C2 四文档；源码只读可见 server/src 的全部根模块及 raft/state_machine.rs、service/kv.rs、command/kv.rs、server/tests/server.rs；文档只读 Stage006 全部、architecture 全部、domain/openraft.md、conventions/testing.md 和 delegation.md。仅按需读取。执行者跳过所有格式化、lint、build、测试与链接验证，由 Main 最后统一执行。

## Ask First / Forbidden

超出上述文件/改变生产接口需报告；禁止增加依赖、改 proto/config、削弱真实错误处理、删除资源级关闭或扩大到旧时序 gate。禁止自动封版/提交。

## Verification

- V1：Main 执行 cargo fmt --all、cargo clippy -p server --all-targets -- -D warnings、cargo test -p server，验证剩余真实行为与编译；搜索被删注入符号无代码消费者。
- V2：核对 C2 对现行能力/验证范围的描述；检查文档相对链接与新增任务/契约镜像。历史通过次数不冒充本次结果。

## Required Evidence

- AC-01/V1：三源码删除全部专用注入状态、开关、构造分支、包装及三个依赖测试；真实 ready/abandon/reclaim/close_node 与状态机释放/并发关闭保持。Main 搜索 server/src 与 server/tests 中被删符号及 injected 文案，零匹配。
- Main 执行 `cargo fmt --all && cargo fmt --all -- --check && cargo clippy -p server --all-targets -- -D warnings && cargo test -p server`，66 项通过（原始输出 artifact://186，汇总 artifact://187）。首轮格式化发现 server.rs tests 模块末尾闭括号误删，Main 补回后上述完整命令通过。stable 对既有 nightly-only 格式选项报警，不代表这些选项生效。
- AC-02/V2：主 Spec/Plan r6 撤销现行全量注入要求，request-flow 精确描述 build_raft 收尾归属，VERIFY 区分历史注入结果与当前保留测试。Python 相对链接检查：本轮 21 篇、109 处链接有效，历史 8 处断链不变；六份契约和 15 项 AC 完整映射。
- 修改符合三源码四文档边界，无代码接口/依赖/配置变化；既有 TestGate 仅控制并发时序，未扩大移除。Deviation：none；上游冲突：none。未提交、未封版。
- RemovalReviewer 聚焦终审 correct：注入符号零残留，真实错误收尾/ReleaseGuard 字段序保持，构造单一路径，保留测试与文档一致；未运行验证命令。

## Stop Conditions

发现移除需要改变正常行为、真实错误收尾或删除非本轮机制，报告具体依赖，不扩大范围。
