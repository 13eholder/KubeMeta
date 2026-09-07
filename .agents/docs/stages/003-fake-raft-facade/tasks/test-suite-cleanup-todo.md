# Stage 003 原子任务：Server 测试契约边界清理

**日期**：2026-09-07
**状态**：已完成
**规格**：[Server 测试契约边界清理](../spec/test-suite-contract-boundaries.md)
**计划**：[测试契约边界清理计划](./test-suite-cleanup-plan.md)
**ADR**：[ADR-009](../docs/adr/ADR-009-test-suite-contract-boundaries.md)

## 任务1：扩展Backend显式业务契约

- [x] missing-key compare/delete不创建数据；
- [x] requested snapshot的kvs/count遵循cur_revision；
- [x] API group资源点读和LIST通过三个Backend；
- [x] 不新增generation重复测试。

验证：`cargo test -p server mvcc::state`

## 任务2：补KV事务行为

- [x] upsert不存在时创建、存在时回读当前值；
- [x] Version匹配时更新、stale时回读当前值；
- [x] 外层与嵌套header使用同一revision；
- [x] 不断言后续revision连续。

验证：`cargo test -p server service::kv`

## 任务3：整理Command转换测试

- [x] 全部预留Command、字段和TryFrom保持不变；
- [x] Txn成功形态整理为表驱动测试；
- [x] Delete空key在DeleteCommand转换测试中拒绝；
- [x] 保留Compact、LeaseGrant、Watch转换边界；
- [x] 删除无分支包装和Maintenance trivial断言。

验证：`cargo test -p server command`

## 任务4：调整Peer测试

- [x] 并发写revision正且唯一，不要求连续；
- [x] 所有并发写key最终可见；
- [x] drain后新Txn/Range均Unavailable；
- [x] cancellation和owner failure测试保持。

验证：`cargo test -p server peer`

## 任务5：删除资源拆分死链

- [x] 删除split_resource及三个Backend实现；
- [x] 删除DualTree/KeyIndex split和revision take链；
- [x] 删除全部split测试；
- [x] 保留三个Backend及其非split行为。

验证：`cargo test -p server mvcc`

## 任务6：删除白盒与重复测试

- [x] 删除私有容器、KeyIndex、NormalizedRange布局测试；
- [x] 删除固定Backend等价测试；
- [x] 删除Router和重复Peer测试；
- [x] 删除revision连续组合测试；
- [x] 删除重复UNIMPLEMENTED单元测试。

验证：`cargo test -p server`

## 任务7：完成质量门禁

- [x] `cargo test -p server`；
- [x] `cargo test -p server --test server`；
- [x] `cargo fmt --all -- --check`；
- [x] `cargo clippy -p server --all-targets -- -D warnings`；
- [x] `cargo check --workspace`；
- [x] 真实binary端口0及Ctrl-C退出通过。

## 任务8：审阅前保持工作区未提交

- [x] 用户审阅前不执行 `git commit`；
- [x] 代码、测试、Cargo和文档变更全部留在工作区；
- [x] 审阅前不暂存文件；
- [x] 用户后续完成审阅并批准提交。
