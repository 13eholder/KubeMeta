# MVCC 三后端 Get/Range 实现任务清单

> 状态：ADR-003 Range 正规化实现、验证与审查已完成，当前改动未提交，等待用户审批。真实性能选型等待代表性 Kubernetes 负载，不以本轮合成测试决定。

## 文档与基线

- [x] 记录 Backend 泛型静态分发与三候选布局
- [x] 记录全局 revision、Command/State 边界和 Bytes 边界
- [x] 记录 revision 历史记录直接保存完整 `KeyValue`：完整 key、`Option<Bytes>` value、create/mod revision、version
- [x] 记录墓碑过滤与 keys-only 的 `Some(empty Bytes)` 读取契约
- [x] 记录原有注释、TODO、测试只能迁移不能删除
- [x] 新增三后端候选 ADR
- [x] 更新 Stage 应然文档与审批状态
- [x] 提交实施前当前工作区全部已有变更：`839a424 docs: 确定 MVCC 三后端候选方案`

## 统一接口与测试契约

- [x] 新增 `backend.rs + backend/` 模块布局，未创建 `backend/mod.rs`
- [x] 定义泛型 `State<B>` 与静态分发 Backend trait
- [x] 定义 `PutOption`、`RangeOption`、`KeyValue`、`PutResult`、`RangeResult`；`KeyValue.value` 使用 `Option<Bytes>`，`None` 表示 tombstone
- [x] 保证 State 不依赖或接收 Command/proto/tonic/Raft 类型
- [x] 将拥有型字节统一为 `Bytes`；clone 使用共享底层字节的轻量句柄，借用参数统一为 `&[u8]`
- [x] 迁移并保留 `test_index_lifecycle`
- [x] 迁移并保留 `test_key_split` 及原有断言
- [x] 增加可复用于三个 Backend 的行为契约测试

- [x] 将 KeyIndex 收敛为组件 key 到历史 revision 的完整接口
- [x] 实现 latest/historical/tombstone gap/recreate 查询
- [x] 实现完整 key 半开区间 revision 枚举
- [x] 新建 RevisionValueStore，并直接保存完整历史 `KeyValue`（完整 key、`Option<Bytes>` value 和全部元数据）
- [x] 将三个后端的 revision 历史迁移为完整 `KeyValue`，读取时不重建 key
- [x] 保留 fake Generation、version、lookup 与 State put 相关说明注释
- [x] 增加双树共享组件聚焦测试

## EtcdBackend

- [x] 变更前实现不拆 prefix 的完整 key 双树布局
- [x] 实现条件 Put/Delete 与 latest/historical Get
- [x] 实现半开区间 Range、limit、count、more、count-only、keys-only
- [x] 实现扫描式 `split_resource`
- [x] 通过统一行为契约测试
- [x] 按已决定契约迁移 revision store，使每条历史记录直接保存完整 `KeyValue`，普通读取过滤墓碑且 keys-only 使用 `Some(empty Bytes)`

## PrefixBackend

- [x] 原样迁移 `split_key` 算法和全部说明注释
- [x] 实现 `prefix → DualTreeResource` 布局（变更前布局）
- [x] 实现条件 Put/Delete 与 latest/historical Get
- [x] 初版实现资源内读取和跨资源完整 Range；ADR-003 已删除超出 Kubernetes 子集的跨资源成功语义
- [x] 实现整体移除 ResourceState 的 `split_resource`
- [x] 通过统一行为契约测试
- [x] 按已决定契约迁移 ResourceState 内 revision store，使每条历史记录保存完整外部 key 和 `Option<Bytes>`

## TripleMapBackend

- [x] 变更前实现 `prefix → suffix → revision_be` 三重映射
- [x] 限制存储 revision 为正数并使用 8-byte 大端序
- [x] 实现条件 Put/Delete 与 latest/historical Get
- [x] 实现半开区间 Range、limit、count、more、count-only、keys-only
- [x] 实现整体移除资源版本树的 `split_resource`
- [x] 通过统一行为契约测试
- [x] 按已决定契约迁移为 `prefix → suffix → revision_be → full KeyValue`，并让 mod revision 来自记录字段

## 差分验证

- [x] 对三个 Backend 执行相同的创建、更新、删除、重建序列
- [x] 比较三个 Backend 的单点 Range、范围 Range 与 PutResult
- [x] 比较 split 前后的源状态、目标状态和历史 `at_revision`
- [x] 验证资源 prefix LIST 和 `last_key + "\0"` 续页
- [x] 保留泛型静态入口供后续真实负载 benchmark 直接实例化三个 Backend
- [x] 比较 tombstone 空档 Range、limit/count-only/keys-only 与资源拆分结果
- [x] 固定 count-only + limit 的全量 count 和 `more = false`
- [x] 初版在 State 拒绝负读取 revision；ADR-003 明确 revision 合法性由读取上层保证并删除 State/Backend 重复校验
- [x] 依据 Kubernetes v1.35.5 源码确认实际 key 为完整对象 key 或带尾斜杠的 recursive 范围前缀
- [x] 验证 compare 失败和空删除不创建可拆分的空资源状态
- [x] 以“Backend 最新 revision 大于 `cur_revision`”验证单点、范围、count-only 均使用上层委派水位；ADR-003 将 `cur_revision > 0` 固定为上层前置条件，不再定义 `cur_revision = 0` 空快照
- [x] 移除 State 与 Backend trait 的公共 `get`，单点读取统一使用空 `range_end`

## ADR-003 Range 正规化增量

- [x] 新增 ADR-003，记录 Backend 默认入口、单资源语义子集、借用型范围和内部断言
- [x] 先将跨资源成功测试改为拒绝测试，并确认旧实现下测试失败
- [x] 将 `Backend::range` 实现为统一默认方法，选择 effective revision 后委派 `range_normalized`
- [x] 实现 full/resource/local 正规化视图，仅无尾 `/` 资源根分配 canonical prefix
- [x] 迁移 Etcd、Prefix、TripleMap 三个后端并删除跨资源扫描、二次过滤和排序
- [x] 将 KeyIndex 范围接口改为显式可选上界，区分点查询和资源内无界范围
- [x] 删除 State 的负 revision 断言和 effective revision 非零分支，读取 revision 完全由上层保证
- [x] 覆盖五种 Kubernetes Range、built-in/CRD、特殊单点、同资源续页和非法范围拒绝
- [x] 完成全量验证、独立代码审查和最终文档回填

## 验证与回填

- [x] 运行 MVCC 聚焦测试：19 passed
- [x] 运行 `cargo test -p server`：42 passed
- [x] 运行 `cargo test -p server -- --list`：42 tests，0 benchmarks
- [x] 运行 Rust 格式检查：通过；stable rustfmt 对 nightly-only 配置项给出提示，不影响结果
- [x] 运行 `cargo clippy -p server -- -D warnings`：通过
- [x] 运行 `git diff --check`：通过
- [x] 运行 LSP workspace diagnostics：`server/src/**/*.rs` 无诊断
- [x] 检查原有测试名称、断言、注释和 TODO 仍存在
- [x] 完成完整 `KeyValue` 迁移复审并处理全部 Required，最终裁决 `APPROVE`
- [x] ADR-003 MVCC 聚焦测试：21 passed
- [x] ADR-003 `cargo test -p server`：44 passed
- [x] ADR-003 `cargo test -p server -- --list`：44 tests，0 benchmarks
- [x] ADR-003 Rust 格式、Clippy `-D warnings`、`git diff --check` 与 LSP workspace diagnostics 全部通过
- [x] ADR-003 独立代码审查最终裁决 `APPROVE`，Critical/Required/Optional 均为空
- [x] 回填 Stage 实然结构、差异和验证证据
- [x] 保留本轮实现改动且不提交，等待用户审批