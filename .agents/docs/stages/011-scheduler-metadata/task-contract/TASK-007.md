# Task Contract：M2 提取同步 RocksDB 机制 crate

## Status

COMPLETED

TASK-006 已于 2026-10-15 按 V1～V5 验收为 COMPLETED；M2 开工基线为 jj change `lonlorrttptw`、commit `ee92db6cb004`。重新核对后，Server RocksDB/LogStore/BootstrapError 语义与预审一致。
2026-10-15 主模型按 V1～V5 与真实服务启动 smoke 验收通过；完成基线 jj change `lonlorrttptw`、commit `293dc4bd3dc7`。Spec §6.4 已按锁定依赖源码事实修正并重新核验，本 Contract 的公开接口、行为与 ownership 未变化。

## Task

- ID：TASK-007
- Source：`.agents/docs/stages/011-scheduler-metadata/tasks/todo.md` 的“TASK-007：M2 提取同步 RocksDB 机制 crate”
- Result：建立 `kubemeta-rocksdb` 共享机制 crate，让 Server 使用其固定同步写能力，同时把 Raft 与 Scheduler 业务 schema 留在各自模块。

## Authority Sources

- Repository policy：`AGENTS.md` 的 Rust workspace、生成物和测试规则；`.agents/docs/architecture/invariants.md` 的不变量／运行错误边界；`.agents/docs/conventions/delegation.md`。
- ADR：`.agents/docs/stages/011-scheduler-metadata/docs/adr/ADR-051-shared-crates-and-server-bootstrap.md` 的 D2、D3、D8（2026-10-15 已接受）；ADR-050 的 D2、D4。
- Spec：`.agents/docs/stages/011-scheduler-metadata/spec/shared-crates-and-server-bootstrap.md` 的 §6、M2、AC-03、AC-07；`scheduler-metadata.md` 的 §8、§10.1（均已接受）。
- Depends on：TASK-006/P1～P4 已验收；其产出的 workspace 与 `kubemeta-proto` 路径。
- Input Revisions：用户于 2026-10-15 批准 ADR-051／Spec；TASK-006 Required Evidence 已固定 M1 结果，M2 开工基线为 jj change `lonlorrttptw`、commit `ee92db6cb004`；验收时 Spec §6.4 依据 `rust-rocksdb` 0.25.0／RocksDB 9.1.1 源码改为始终显式提供 LZ4 default descriptor，本 Contract C1 行为保持不变。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-007/AC-01 | C1 / P1 | V1、V2 |
| TASK-007/AC-02 | C1 / P2 | V1、V5 |
| TASK-007/AC-03 | C2、C3、C4 / P3 | V3、V4、V5 |
| TASK-007/AC-04 | C1～C5 / P4 | V1～V5 |

## Change Targets

### C1：`kubemeta-rocksdb` crate 与聚焦测试

- File：`crates/kubemeta-rocksdb/Cargo.toml`、`crates/kubemeta-rocksdb/src/lib.rs`、`crates/kubemeta-rocksdb/tests/db.rs`（拟新增）。
- Type / Structure：拟新增 `pub struct Db { db: rust_rocksdb::DB, sync_write: rust_rocksdb::WriteOptions }`；re-export `ColumnFamily`、`DBPinnableSlice`、`Direction`、`Error`、`IteratorMode`、`ReadOptions`、`WriteBatch`。
- Function / Method：拟新增 `Db::open`、`Db::column_family`、`Db::write_sync`、`Db::get_pinned_cf`、`Db::iterator_cf`，签名以共享 crates／bootstrap Spec §6.3 为准。
- Current Behavior：通用打开、LZ4、同步 WriteOptions、pinned get 和迭代与 Server 固定 `meta`／`log` CF 混在 `server/src/raft/rocksdb.rs`。
- Target Behavior：`Db::open(path, column_families)` 对 default 和声明 CF 统一 LZ4；default 隐式存在并经 `column_family("default")` 访问；重复名称或显式声明 default fail-fast；缺失 handle fail-fast；真实 open/get/write/iterator 失败返回原始 `Error`；原始 DB 和 WriteOptions 不公开，全部写只经 `write_sync(WriteBatch)` 且固定 `sync=true`。
- Interface：见 Interfaces 的 C1。

### C2：Workspace 与下游依赖

- File：`Cargo.toml`、`Cargo.lock`、`server/Cargo.toml`、`scheduler/Cargo.toml`（修改）。
- Type / Structure：workspace member/dependency `kubemeta-rocksdb = { path = "crates/kubemeta-rocksdb" }`。
- Function / Method：不适用。
- Current Behavior：`server` 直接依赖 `rust-rocksdb.workspace = true`；Scheduler 尚无 RocksDB 依赖。
- Target Behavior：只有 `kubemeta-rocksdb` 直接依赖 `rust-rocksdb`；server/scheduler 依赖 `kubemeta-rocksdb.workspace = true`；`rust-rocksdb` 版本仍由 workspace 锁定。
- Interface：见 Interfaces 的 C2。

### C3：Server Raft 存储消费

- File：`server/src/raft.rs`、`server/src/raft/log_store.rs`、`server/src/node/bootstrap.rs`（修改）；`server/src/raft/rocksdb.rs`（删除）。
- Type / Structure：`SharedStorage { db: Arc<kubemeta_rocksdb::Db> }`；`RaftLogStore { region_id, db: Arc<kubemeta_rocksdb::Db> }`；`LogStoreError::Db(kubemeta_rocksdb::Error)`；现行 `node::BootstrapError::RocksDb(kubemeta_rocksdb::Error)`。
- Function / Method：`SharedStorage::open` 改为 `Db::open(path, &[META_CF, LOG_CF])`；所有 write/get/iterator 调用切到 C1 对应方法；其余 RaftLogStorage/RaftLogReader 签名不变。
- Current Behavior：`RocksDb` 自带固定 meta/log CF helper，`raft.rs` 声明私有 `rocksdb` 子模块。
- Target Behavior：`META_CF`、`LOG_CF`、Region 前缀、meta_type、key 编码与 bincode 留在 `raft/log_store.rs`；Server 只消费共享机制；删除 `rocksdb` 子模块和包装迭代器，Raft 日志行为及错误分类不变。
- Interface：见 Interfaces 的 C3。

### C4：Scheduler 设计消费边界

- File：`scheduler/Cargo.toml`（由 C2 修改）；Scheduler 生产源码（只读，不实现）。
- Type / Structure：后续 `MetaStore { db: Arc<kubemeta_rocksdb::Db> }` 的依赖前置。
- Function / Method：不在本任务新增 Scheduler 方法。
- Current Behavior：Scheduler 尚未实现 MetaStore。
- Target Behavior：manifest 具备已接受共享依赖；不提前创建 MetaStore、key layout、spawn_blocking 或 poison 逻辑。
- Interface：见 Interfaces 的 C4。

### C5：存储边界活文档

- File：`.agents/docs/architecture/invariants.md`、`.agents/docs/architecture/module-boundaries.md`、`.agents/docs/conventions/error-handling.md`、`.agents/docs/domain/scheduler-runtime-dependencies.md`（修改）。
- Type / Structure：固定 CF fail-fast、共享机制 ownership、错误来源和依赖核实路径章节。
- Function / Method：不适用。
- Current Behavior：文档仍将 Server 私有 `RocksDb` 和直接 `rust_rocksdb::Error` 作为当前实现。
- Target Behavior：明确共享 Db 只拥有机制；Server/Scheduler 拥有 schema；声明／default CF handle 缺失是装配不变量，真实引擎错误继续传播；路径改为新 crate。
- Interface：见 Interfaces 的 C5。

## Preconditions

- TASK-006 已完成且 workspace、lockfile 与所有 proto import 处于其已验收状态；不在 M2 重做 M1。
- `server/src/raft/rocksdb.rs` 与 `raft/log_store.rs` 仍符合预审的 9 引用基线；若 TASK-006 意外改变这些语义，先停止。
- Server 固定 CF 仅为 `meta`、`log`；Scheduler 使用隐式 default CF，业务 key 不进入共享 crate。

## Postconditions

- P1：C1 的精确接口和 fail-fast/真实错误语义由聚焦行为测试证明。
- P2：共享 crate 不暴露原始 DB 或可变 WriteOptions，不含任何业务 schema、编码、trait 或异步调度。
- P3：C2/C3 完成后 server/scheduler 不直接依赖 `rust-rocksdb`，Server Raft 持久布局与行为保持。
- P4：共享 crate、Server LogStore、workspace 回归和 C5 架构边界全部通过。

## Owns

- 同步 RocksDB 通用机制抽取、新 crate API、Server Raft 存储适配、依赖图和对应活文档。

## Does Not Own

- Scheduler MetaStore/Metadata/Allocator 实现及其业务 key；Server bootstrap 布局、endpoint 配置和错误合并；Raft key layout 或 bincode 格式变化。
- 新存储 trait、事务/CAS 抽象、异步 wrapper、后台任务、性能调参或恢复能力。

## Invariants

- ADR-051 D2/D3：共享 crate 只拥有机制；固定 CF 缺失是内部不变量破坏，不能降级为 Result。
- ADR-050 D4：Scheduler 硬写错误的 poison、提交顺序与取消安全归 Scheduler Metadata，不进入共享 Db。
- `.agents/docs/architecture/invariants.md`：真实 DB I/O 失败必须返回并保留来源；不得因受信装配前提改成 panic。
- 共享 crates／bootstrap Spec §6：default/声明 CF 使用 LZ4，所有共享写固定 `sync=true`，无 `DbError`、`ColumnFamilySpec`、`DbIterator` wrapper 或 MetaStore trait。

## Interfaces

- Consumes：TASK-006 完成后的 workspace；`rust-rocksdb` 0.25；现行 `SharedStorage`／`RaftLogStore` 业务行为。
- Produces：`kubemeta_rocksdb::Db` 和列出的七个 re-export；Server/Scheduler 的 workspace 依赖。
- C1 Changes：新增 Spec §6.2/§6.3 的公开类型与五个方法；不公开 `DB`、`WriteOptions` 字段或非同步写入口。
- C1 Callers：C3 的 `SharedStorage`／`RaftLogStore`；未来 Scheduler `MetaStore`。现阶段没有其他调用方。
- C2 Changes：新增 workspace package/dependency，移除 server/scheduler 对 `rust-rocksdb` 的直接依赖。
- C2 Callers：C3 及未来 Scheduler；root 仍锁定底层版本。
- C3 Changes：crate 内部字段和底层调用变化；`SharedStorage::open`、OpenRaft trait 实现和 crate 公共 API 的签名保持现有可见合同，错误底层类型改为等价 re-export `kubemeta_rocksdb::Error`。
- C3 Callers：`server/src/node/bootstrap.rs::bootstrap`、`server/src/raft.rs::create_raft` 和现有 LogStore 测试；无需改变调用语义。
- C4 Changes：仅 manifest 依赖，无 Scheduler 源码接口。
- C4 Callers：后续 Scheduler 实现 Task。
- C5 Changes：文档事实更新，无代码接口。
- C5 Callers：后续 M3 与 Scheduler Contract。

## Allowed

- 修改 C1～C5；删除 C3 指定旧文件；在 C1 内自由选择私有 helper 和局部去重方式。
- 为 C1 在 `crates/kubemeta-rocksdb/tests/db.rs` 编写真实临时 RocksDB 行为测试；沿用现有唯一目录模式，不引入测试替身。
- 运行 Cargo 构建、测试和架构范围检查。

## Ask First

- `rust-rocksdb` 0.25 无法实现已接受的返回签名或 default CF 合同。
- 提取后必须改变 `SharedStorage`/OpenRaft trait 的外部可观察行为、Raft key/value 字节或错误分类。
- 继续工作需要实现 Scheduler MetaStore、修改 bootstrap API，或引入 Spec 未列的公开类型／方法。

## Forbidden

- 暴露原始 `DB`、`WriteOptions` 或非同步写入口；添加 `DbError`、`ColumnFamilySpec`、`DbIterator` wrapper、存储 trait、异步 wrapper、CAS/事务层。
- 把 `META_CF`、`LOG_CF`、Region/Scheduler key、bincode/prost schema移入共享 crate。
- 对真实引擎 I/O panic，或把缺失固定 CF 改成可恢复 Result/fallback 创建。
- 顺带实施 M3、Scheduler 业务、恢复、压缩调参或无关重构。

## Verification

- V1：C1/P1 → `cargo test -p kubemeta-rocksdb` → default CF 与声明 CF 的真实批写、pinned get、迭代通过；重复名称、显式 default 声明和缺失 CF 的聚焦测试按合同 panic。
- V2：C1/P2 → API/ownership 审查 → `Db` 字段私有，只有 `write_sync` 写入口；共享 crate 无业务常量、编码、trait、Tokio 或 `spawn_blocking`。
- V3：C3/P3 → `cargo test -p server raft::log_store::tests`（按实际测试过滤名记录）→ shared regions 隔离、purge、append 回调和持久读取行为通过。
- V4：P3/P4 的真实路径 smoke 与回归 → `cargo test -p server --test server test_server_cas_matrix -- --exact`、`cargo test --workspace` → 真实 gRPC/Raft 写读与全 workspace 通过。
- V5：依赖与架构检查 → Cargo metadata 显示仅 `kubemeta-rocksdb` 直接依赖 `rust-rocksdb`；旧 `server/src/raft/rocksdb.rs`/`mod rocksdb` 不存在；C5 与实际代码一致且 M3/Scheduler 业务无变更。

## Required Evidence

- 修改／新增／删除：新增 `crates/kubemeta-rocksdb/{Cargo.toml,src/lib.rs,tests/db.rs}`；更新 root/server/scheduler manifests、`server/src/{raft.rs,raft/log_store.rs,node/bootstrap.rs}` 与 C5 四篇活文档；删除 `server/src/raft/rocksdb.rs`。私有 helper 为 `assert_column_families`、`lz4_descriptors`、`lz4_options`，测试 helper 为 `TempDir`、`assert_pinned`、`put`、`forward_keys`。
- TASK-006 已 COMPLETED；M2 开工基线 jj change `lonlorrttptw`、commit `ee92db6cb004`，验收基线 commit `293dc4bd3dc7`。
- V1：首次运行暴露测试 `DBPinnableSlice` 借用越过 `drop(db)` 的 E0505；修复为局部 `assert_pinned` 并用 RAII `TempDir` 覆盖 panic 清理后，`cargo test -p kubemeta-rocksdb` 5/5 通过。
- V2：API/ownership 审查通过：`Db` 两字段私有，唯一写入口为 `write_sync`；共享 crate 无业务 CF/key、codec、trait、Tokio、`spawn_blocking` 或迭代器 wrapper。
- V3：`cargo test -p server --lib raft::log_store` 3/3 通过，覆盖 Region 隔离、最大索引 purge 与 append completion。
- V4：真实 CAS 集成 smoke 1/1 通过，`cargo test --workspace` 共 60 tests 通过；另以生产二进制和隔离配置启动 Server，观察 `listening on 127.0.0.1:48095` 后停止并清理。
- V5：`cargo metadata` 仅输出 `kubemeta-rocksdb` 直接依赖 `rust-rocksdb`；旧 RocksDB 模块／直连依赖／禁用抽象检查为零；`cargo fmt --all -- --check` 通过（稳定 rustfmt 对 nightly-only 配置给出警告）；rust-analyzer workspace diagnostics 通过。
- Contract deviation：Spec 原“空 CF 列表调用 `DB::open`”与锁定 wrapper 行为冲突；该路径不登记 default handle，缺省 descriptor 又会使用 Snappy/无压缩。实现始终显式提供 LZ4 default descriptor，保持全部公开行为与 AC，并已同步修正 Spec §6.4 和版本化依赖事实。
- 与真实代码冲突的其他上游假设：`none`。

## Stop Conditions

- TASK-006 尚未完成，或其实际输出不满足本 Contract 的 Preconditions。
- default/声明 CF、iterator 生命周期或 re-export 签名无法按 Spec 实现。
- 提取要求改变持久字节、OpenRaft 语义、错误边界或引入新公共抽象。
- 继续工作需要进入 M3、Scheduler 业务或未授权路径。
- 仓库规则、已接受 ADR、Spec、Task 或本 Contract 发生实质冲突。
