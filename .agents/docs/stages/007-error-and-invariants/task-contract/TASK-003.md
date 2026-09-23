# Task Contract：Raft append 错误双出口

## Status

COMPLETED（2026-09-23）。Main 集成验证通过：cargo check 干净、raft:: 单测 6 过（含新增 test_append_completion_paths）、Main 补跑 fmt 后干净、node/router/peer/kv/集成全部复验通过。失败分支运行时证据限制按合同记录（见 Verification）。

## Task

ID：TASK-003；来源：[Task](../tasks/todo.md) TASK-003。目标：写失败在回调与返回值具有同一 `StorageError` 分类。

## Authority Sources

[ADR-036 r4](../docs/adr/ADR-036-error-boundaries-and-invariants.md)、[Spec r4](../spec/error-handling.md)、[OpenRaft 0.9.25](../../../domain/openraft.md)的 LogFlushed/StorageIOError 结论；日志决策仍待整体批准。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-003/AC-01 | C1 / P1 | V1 |
| TASK-003/AC-02 | C1 / P2 | V2 |

## Change Targets

C1：`server/src/raft/log_store.rs::RaftLogStore::append` 的失败分支及同文件已有行为测试。保持 `write_entries` 同步落盘顺序，空 entries 快速分支，`LogStoreError` Db/Encode/Decode/TrailingBytes 和其他存储方法不变。

## Preconditions / Postconditions

前置：获批 ADR/Spec/Task；核对上游 OpenRaft trait 版本 `=0.9.25`、回调 `io::Error` 签名及 `StorageError<NodeId>: Clone`。P1：append 成功或失败回调恰好一次，成功只在持久化后。P2：写失败先转换 `StorageError`，回调用其 clone 构造 `io::Error::other`，返回同一类别原体，保留 `Logs/Write` 分类而非格式化字符串。

## Owns / Does Not Own

仅 C1；不拥有 DB/codec 协议、RocksDB 实现、状态机、恢复流程或上游 OpenRaft。只读可见 `server/src/raft/{rocksdb,state_machine}.rs`、`server/src/node.rs`、`server/tests/`，不授权写入。

## Invariants / Interfaces

`LogFlushed` 恰好一次，成功在同步 durable write 后；错误返回符合 `RaftLogStorage::append` trait，原始底层 source 仅在本模块内可靠保留，OpenRaft AnyError 不保证 downcast。错误路径可以 clone，成功路径不新增分配。

## Allowed / Ask First / Forbidden

仅修改 C1；额外文件、trait/依赖调整先报告；禁止重构正常写入排序、注入虚假持久化、宣称 MVCC 已 crash-safe。执行者不运行格式、lint、构建、测试；Main 集成验证；不提交/封版。

## Verification / Required Evidence

V1：`test_append_completion_paths` 经公开 `RaftLogStorageExt::blocking_append` 走真实 append+LogFlushed：非空与空 entries 各恰好完成回调并返回，返回后条目可读，10s 超时把回调缺失变为失败而非挂起；现有持久性测试（max_log_index_purge 等）6 过。V2：失败分支为结构性证据——`write_logs_ctx` 单次构造 `ErrorSubject::Logs`+`ErrorVerb::Write`，克隆体进回调、原体返回，分类同一性由构造保证；无法在不引入故障注入（合同禁止）的前提下稳定触发真实写失败，运行时实验未做，此为明确记录的证据限制；执行者另以 openraft rmeta 编译证明 `StorageError<u64>: Clone + Error + Send + Sync` 与 blocking_append 签名。Deviation：同文件新增 1 个测试函数、1 个超时常量、2 个 import（超出「同文件已有行为测试」字面范围）；Main 接受——合同 V1 要求真实完成路径覆盖，原文件测试从未触达 append 回调。Main 记录：cargo check 干净、raft 单测 6 过、fmt 由 Main 统一修正后干净。

## Stop Conditions

OpenRaft 签名/Clone 契约与核实结论不符、需更改存储持久性顺序或新增错误注入框架时停止，报告上游证据与影响。
