# API 子集 Command 转换实现计划

## 概述

依据 `ref.md` 将 Kubernetes v1.35.5 实际使用的 etcd 请求转换为内部强类型，拒绝未使用的通用 etcd 参数和操作形状。

## 架构决策

- Command 类型位于 `command/`，不依赖 proto/tonic。
- proto 转换位于 `service/`：可失败转换使用 `TryFrom` 并直接返回 `tonic::Status`，不会失败的 Maintenance Status 使用 `From`；Command 类型保持不依赖 proto/tonic。
- `KvCommand` 统一承载 Range、Txn、Compact；Range 仍由 reader 执行，不写入 Raft log。
- `TxnCommand.compare` 为必选字段。
- Txn 使用单 key、单 compare、单 success operation 模型，failure 仅表达无操作或回读当前值。
- Delete 使用 `DeleteCommand { key }`，转换层只接受单点 key，拒绝 `range_end` 和 `prev_kv`。
- Watch、Lease、Maintenance 只定义 `ref.md` 证明 Kubernetes 使用的子集；Watch 负 start revision 不是“从最新开始”的 wire 语义，继续拒绝并记录官方依据。
- 测试函数遵循 `test_<场景>_<行为>`，名称只表达业务语义，不复述 wire 前置形状；测试按领域组织到 `tests::command::<service>` 或 `tests::mvcc::<module>`。

## 任务

1. 为 KV Range、Txn、Compact 编写转换测试。
2. 为 WatchCreate/Cancel/Progress、LeaseGrant、Maintenance Status 编写转换测试。
3. 修正 KV Command 数据结构并定义其他 Service Command。
4. 实现 TryFrom 和拒绝逻辑。
5. 运行聚焦测试、server 全量测试和 LSP 诊断。
6. 回填 Stage 当前进展和验证证据。
7. 将 `RangeQuery` 更名为 `RangeCommand` 并接入 `KvCommand::Range`。
8. 为 Delete 保存 key 并验证除 key 外无其他参数。
9. 将 Command 转换测试分别迁入 `tests::command::{kv, lease, maintenance, watch}`，将 State 测试迁入 `tests::mvcc::state`。
10. 按业务场景重命名测试；拆分同时覆盖多个独立行为的测试，保持断言和输入契约不变。
11. 使用测试列表核对完整路径与命名，再运行 server 全量回归和 LSP 诊断。

## 风险与缓解

| 风险 | 影响 | 缓解 |
|---|---|---|
| `ref.md` 与 proto 默认值语义不一致 | 错误拒绝 Kubernetes 请求 | 每个保留字段和固定默认值均编写真实 proto 转换测试 |
| Txn 多种形状被错误合并 | CAS 语义错误 | 分别测试 Create、Update、Delete、Version Compare |
| proto 依赖泄漏到 Command | 模块边界退化 | TryFrom 只写在 `service/`，LSP 和文本检查确认 Command 无 proto import |
| 测试重命名或拆分改变覆盖语义 | 测试重构引入行为回归 | 迁移前后分别运行全量测试，并核对 `cargo test -p server -- --list` 输出 |

## 验收条件

- API 子集与 `API-SUBSET.md` 一致。
- `TxnCommand.compare` 不可缺失。
- 支持请求转换成功，不支持请求由 `service/` 转换层直接返回 `tonic::Status::invalid_argument`。
- `cargo test -p server` 通过。
- 所有 Rust 单元测试名称符合 `test_<场景>_<行为>`，且位于规定的领域子模块。
