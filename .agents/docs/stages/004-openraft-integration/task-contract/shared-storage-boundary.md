# Task Contract：shared-storage-boundary

## Status

COMPLETED

## Task

- ID：shared-storage-boundary
- Result：raft 模块以 SharedStorage、DbError/LogStoreError 隔离 rust-rocksdb，并由 NodeStorage 持有一节点一 DB 的共享句柄。

## Authority Sources

- Repository policy：仓库 AGENTS 分工规范，Main 亲自执行，不委派。
- ADR：`../docs/adr/ADR-027-error-mvcc-boundary-convergence.md` §1。
- Spec：`../spec/error-mvcc-boundary-convergence.md`「共享存储与局部错误」。
- Depends on：mvcc-view-boundary COMPLETED。

## Preconditions

- raft TypeConfig、RaftLogStorage 行为和磁盘 key/value 编码不变。
- meta/log/default CF、sync=true、WAL 与 WriteBatch 原子性已建立。
- MvccView 接口已稳定，本任务不修改 MVCC。

## Postconditions

- RocksDb 私有且只返回 DbError；固定 CF 缺失不 panic。
- log-store 局部错误在 OpenRaft trait 边界按操作转换为 StorageError。
- NodeStorage 持 SharedStorage；各 Region store 从同一句柄创建，不重复 open DB。
- node.rs/raft.rs 不向外暴露 rust_rocksdb 类型或 RocksDb。

## Owns

- `server/src/raft/rocksdb.rs`
- `server/src/raft/log_store.rs`
- `server/src/raft.rs`
- `server/src/node.rs` 中共享存储字段、构造和 test_support
- 上述文件内存储行为测试

## Does Not Own

- Peer/Router/Service 错误语义、ServerError/anyhow、配置路径、MVCC、snapshot/network 实现、磁盘格式变更。

## Invariants

- ADR-021/027：一节点一个 RocksDB；Region 通过 key 前缀隔离，不按 Region 建 CF/DB。
- append callback 恰好一次且成功晚于 sync write；purge 跨 CF 原子。
- region/max-index 边界和相邻 Region 隔离保持。

## Interfaces

- Consumes：稳定 TypeConfig、StorageConfig.data_dir、OpenRaft storage-v2 traits。
- Produces：`SharedStorage::open`、`SharedStorage::log_store`、DbError、log-store 局部错误。

## Allowed

- 在 Owns 内新增私有错误/iterator wrapper/helper，调整 NodeStorage 字段和存储测试。
- 运行 log-store 聚焦测试；完整门禁由 integration Task 运行。

## Ask First

- 需要改变 key/value 编码、CF、sync/WAL、RaftLogStorage 语义或增加依赖。
- rust-rocksdb API 无法在不泄漏原始错误的情况下提供 iterator。

## Forbidden

- RocksDb 依赖 OpenRaft/ServerError/anyhow。
- 每 Region 调用 DB::open；新增 StorageEngine trait；关闭 WAL 或 sync。
- 修改 Peer/Router/Service、配置语义、snapshot/network 或文档。

## Verification

- 两个 Region store 由同一 SharedStorage 构造，边界隔离回归通过。
- 最大 Region 返回 StorageError；最大 index purge 不影响相邻 Region index 0。
- LSP/依赖检查：node 不引用 RocksDb/rust_rocksdb；raft.rs 不 re-export RocksDb。

- 修改文件列表：重写 `server/src/raft/rocksdb.rs`（DbError、私有化 RocksDb、DbIterator 包装、SharedStorage）；重写 `server/src/raft/log_store.rs`（LogStoreError、构造经 SharedStorage）；`server/src/raft.rs` 只导出 `SharedStorage`（不再导出 RocksDb）；`server/src/node.rs` 持 `storage: SharedStorage` 字段。
- 存储回归：`test_max_region_range_operations_return_storage_error`、`test_max_log_index_preserves_adjacent_region` 改经 SharedStorage；新增 `test_shared_storage_regions_isolated`（同一句柄两个 Region store，写入互不可见、一侧 purge 不影响另一侧）。
- 共享 DB 与错误边界证据：`RocksDb`/`rust_rocksdb` 仅存在于 `raft/rocksdb.rs`、`raft/log_store.rs`；node/raft 根/service 零引用（grep 复核）；RocksDb 全部方法只返回 `DbError`，`cf()` 缺失返回 `MissingColumnFamily` 不 panic；`LogStoreError` 在 trait 边界按 read_vote/write_vote/read_logs/write_logs 转 StorageError。
- Contract deviation：为测试可达性将 append 主体抽为无回调私有方法 `write_entries`（openraft `LogFlushed::new` 为 pub(crate)，测试无法构造回调）；生产行为不变。
- 上游假设冲突：bincode 2.0.1 无统一 `Error` 类型，Encode/Decode 分开持有 `bincode::error::{EncodeError, DecodeError}`（均实现 std Error）。

## Stop Conditions

- 需要每 Region 独立 DB；必须改变磁盘格式；需要修改 Owns 外接口；底层错误无法保留 cause 而不新增架构决策。
