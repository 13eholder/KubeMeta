# MVCC 三后端 Get/Range 实现任务清单

> 状态：设计已批准，等待实现与验证。本轮实现完成后不提交，保留工作区等待用户审批。

## 文档与基线

- [x] 记录 Backend 泛型静态分发与三候选布局
- [x] 记录全局 revision、Command/State 边界和 Bytes 边界
- [x] 记录原有注释、TODO、测试只能迁移不能删除
- [x] 新增三后端候选 ADR
- [x] 更新 Stage 应然文档与审批状态
- [ ] 提交实施前当前工作区全部已有变更

## 统一接口与测试契约

- [ ] 新增 `backend.rs + backend/` 模块布局，不创建 `backend/mod.rs`
- [ ] 定义泛型 `State<B>` 与静态分发 Backend trait
- [ ] 定义 `PutOption`、`RangeOption`、`KeyValue`、`PutResult`、`RangeResult`
- [ ] 保证 State 不依赖或接收 Command/proto/tonic/Raft 类型
- [ ] 将拥有型字节统一为 `Bytes`，借用参数统一为 `&[u8]`
- [ ] 迁移并保留 `test_index_lifecycle`
- [ ] 迁移并保留 `test_key_split` 及原有断言
- [ ] 增加可复用于三个 Backend 的行为契约测试

## 双树共享组件

- [ ] 将 KeyIndex 收敛为组件 key 到历史 revision 的完整接口
- [ ] 实现 latest/historical/tombstone gap/recreate 查询
- [ ] 实现完整 key 半开区间 revision 枚举
- [ ] 新建 RevisionValueStore 并迁移原有 Value 与注释
- [ ] 保留 fake Generation、version、lookup 与 State put 相关说明注释
- [ ] 增加双树共享组件聚焦测试

## EtcdBackend

- [ ] 实现不拆 prefix 的完整 key 双树布局
- [ ] 实现条件 Put/Delete 与 latest/historical Get
- [ ] 实现半开区间 Range、limit、count、more、count-only、keys-only
- [ ] 实现扫描式 `split_resource`
- [ ] 通过统一行为契约测试

## PrefixBackend

- [ ] 原样迁移 `split_key` 算法和全部说明注释
- [ ] 实现 `prefix → DualTreeResource` 布局
- [ ] 实现条件 Put/Delete 与 latest/historical Get
- [ ] 实现资源内热路径和跨资源完整 Range 语义
- [ ] 实现整体移除 ResourceState 的 `split_resource`
- [ ] 通过统一行为契约测试

## TripleMapBackend

- [ ] 实现 `prefix → suffix → revision_be → value` 三重映射
- [ ] 限制存储 revision 为正数并使用 8-byte 大端序
- [ ] 实现条件 Put/Delete 与 latest/historical Get
- [ ] 实现半开区间 Range、limit、count、more、count-only、keys-only
- [ ] 实现整体移除资源版本树的 `split_resource`
- [ ] 通过统一行为契约测试

## 差分验证

- [ ] 对三个 Backend 执行相同的创建、更新、删除、重建序列
- [ ] 比较三个 Backend 的 Get、Range 与 PutResult
- [ ] 比较 split 前后的源状态与目标状态
- [ ] 验证资源 prefix LIST 和 `last_key + "\0"` 续页

## 验证与回填

- [ ] 运行 MVCC 聚焦测试
- [ ] 运行 `cargo test -p server`
- [ ] 运行 `cargo test -p server -- --list`
- [ ] 运行 Rust 格式检查
- [ ] 运行 `cargo clippy -p server -- -D warnings`
- [ ] 运行 LSP workspace diagnostics
- [ ] 检查原有测试名称、断言、注释和 TODO 仍存在
- [ ] 完成代码审查并处理全部阻断问题
- [ ] 回填 Stage 实然结构、差异和验证证据
- [ ] 保留本轮实现改动且不提交，等待用户审批