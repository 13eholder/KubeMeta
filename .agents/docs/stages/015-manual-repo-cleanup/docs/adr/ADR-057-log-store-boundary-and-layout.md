# ADR-057：LogStore 键边界收敛与模块布局重排

## 状态

已接受（用户主刀实施后补记）

## 日期

2026-10-20

## 上下文

`server/src/raft/log_store.rs` 是 OpenRaft `RaftLogStorage`/`RaftLogReader` 的 Region 级 RocksDB 适配：节点内全部 Region 共享一个 DB 实例，`meta`/`log` 两个 CF 以 `RAFT_NS | region_id | …` 前缀做 key-space 隔离。

2026-10-19 起的手工清理轮对该文件累积的裁定输入：

- `region_prefix`/`region_upper_bound`/`index_upper_bound` 三个私有方法用 `checked_add` + `expect` 专项防御 region_id 或 log_index 达到 `u64::MAX` 的哨兵边界；该前提只在全局索引空间耗尽时出现，届时系统早已不可用。`test_max_log_index_purge` 一份专项测试在为该防御续命。
- 模块布局分裂：`LogStoreError` 与错误上下文转换函数在文件头部，`log_key`/`meta_key`/`encode_value`/`decode_value` 却压在文件尾部，阅读适配层需要来回跳转。
- `truncate`/`purge` 用立即调用闭包统一错误映射，多一层缩进与一个临时闭包值。
- log-store 白盒单测经 `#[cfg(test)] #[path = "../../tests/unit/raft/log_store.rs"]` 跨树 include（本仓库单测的通用接线），覆盖 Region 隔离、u64::MAX purge、append 回调完成路径三个用例。

本轮清理由用户主刀实施，代码先行落地，本 ADR 事后补记决策与理由。

## 决定

1. **删除三个防御性边界助手**：区间端点与删除上界直接计算——`Bound::Excluded(index)`/`Bound::Included(index)` 端点用 `log_key(region_id, index + 1)`，Region 末上界用 `log_key(region_id + 1, 0)` 或 `region_prefix(region_id + 1)`。u64::MAX 的 log_index 与 region_id 属不可达哨兵：debug/test 构建中算术溢出直接 panic，落在项目 fail-fast 基调内，不再专项防御。
2. **模块布局重排**：`RaftLogStore` 紧随 `SharedStorage` 定义；`meta_key`/`log_key`/`region_prefix`/`encode_value`/`decode_value` 上移文件头部；`LogStoreError` 与四个 `StorageIOError` 上下文转换函数下沉文件尾部；新增模块级文档头说明 CF 布局与 key 编码格式。
3. **闭包展开**：`truncate`/`purge` 改为直链 `.map_err(LogStoreError::Db).map_err(write_logs_ctx)`。`purge` 保持 `[0, index]` 前缀删除与 `META_LAST_PURGED` 写入同一 WriteBatch 原子提交；`append` 成功/失败恰好完成一次回调的契约不变。
4. **退役 log-store 白盒单测**：删除 `tests/unit/raft/log_store.rs` 及其 `#[path]` include，三个用例随之移除。u64::MAX 用例随防御一同退役；Region 隔离与 append 回调路径暂无替代白盒覆盖，剩余 raft 组网测试仍经真实 Raft 路径使用 `SharedStorage`/`RaftLogStore`，如需恢复白盒断言按现行 `#[path]` 接线在 `tests/unit/raft/` 重建。

## 考虑的替代方案

### 保留 checked_add 助手与 u64::MAX 专项测试

优点：哨兵边界触发时给出带语义的 panic 信息，测试锁定该行为。

拒绝原因：防御对象是不可达输入；为它维持三个方法、两条分支与一份测试属于给不存在的前提付费。项目当前阶段明确 fail-fast 优先、收缩表面积。

### 白盒单测迁址保留而非删除

优点：保留 Region 隔离与回调完成路径的直接白盒覆盖。

拒绝原因：三用例中一个的防御对象已随决定 1 退役，另两个的回归风险近期无据可循；测试面收缩随本轮清理的总方向统一裁定，不为单模块开例外。

## 后果

- log_store.rs 布局定型为：模块头 → 常量与类型别名 → 结构体与 key/codec 自由函数 → trait 实现 → 错误类型与上下文转换收尾；防御助手消失后，边界表达式在调用点直读。
- debug/test 构建中哨兵溢出从带消息的 `expect` panic 变为算术溢出 panic；release 构建中 `+ 1` 回绕得到倒置区间，读侧表现为空迭代、写侧得到无效删除区间——此时"索引未达 u64::MAX"的系统前提已不复存在，不再有确定的行为承诺。
- Region key-space 隔离与 append 回调完成路径失去直接白盒断言，回归防线是组网级测试；后续如出现隔离类缺陷，第一修复动作是重建白盒用例而非恢复防御助手。
- 本模块其余 `///` 逐条注释随本轮清理收缩为模块头与两条清理语义注释；本 ADR 承接被删注释中的合同表述（回调恰好完成一次、purge 原子性、LogState 以 last_purged 兜底日志尾）。
