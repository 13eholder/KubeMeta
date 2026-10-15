# Task Contract：实现 MetaStore 持久化与恢复

## Status

COMPLETED

2026-10-15 前置 TASK-012／019 COMPLETED，经 READY 门禁转 READY。
2026-10-15 B2 主模型验收通过（V1～V4 证据见下）；deviation #1 见 Required Evidence 与 Stage 差异表。

## Task

- ID：TASK-013
- Source：`.agents/docs/stages/011-scheduler-metadata/tasks/todo.md` 的“TASK-013：实现 MetaStore 持久化与恢复”
- Result：用真实共享 RocksDB 实现 Scheduler 硬状态初始化、同步提交和完整恢复。

## Authority Sources

- Repository policy：`AGENTS.md`；`.agents/docs/architecture/invariants.md`；错误和测试规范。
- ADR：ADR-050 D1、D2、D4、D8；ADR-051 D2/D3。
- Spec：Scheduler Spec §8、§10.1、§11.3、AC-01、AC-09、AC-11。
- Depends on：TASK-012、TASK-019 COMPLETED；纠正后的 `kubemeta_rocksdb::Db` 全 CF 无压缩 descriptor 打开合同。
- Input Revisions：ADR-050／Spec 当前已接受；生产基线 jj commit `34074a7f2733`，共享 Db 实际输入由 TASK-019 Required Evidence 固定。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-013/AC-01 | C1、C2 / P1 | V1、V2 |
| TASK-013/AC-02 | C1、C3 / P2 | V2、V3 |
| TASK-013/AC-03 | C1～C3 / P3 | V1～V4 |
| TASK-013/AC-04 | C4 / P4 | V1～V4 |

## Change Targets

### C1：MetaStore 模块与持久化 schema

- File：`scheduler/src/meta_store.rs`（拟新增）、`scheduler/src/lib.rs`（修改，声明私有模块）。
- Type / Structure：`META_CF="meta"`、MetaStore、AllocatorRecord、PersistedStoreV1、PersistedBootstrapV1、LoadedMetadata；AllocatorRecord、三种 persisted/loaded 记录中供 Metadata 读取的 Spec 字段全部 `pub(crate)`，MetaStore.db 私有。
- Function / Method：Spec §10.1 的 `MetaStore::open`、`pub(crate) commit_allocator`、`pub(crate) commit_store`、`pub(crate) commit_bootstrap`。
- Current Behavior：不存在。
- Target Behavior：固定 key/version/big-endian/bincode layout；只使用具名 meta CF；无 schema trait、内存实现或 default CF 业务访问。
- Interface：见 Interfaces 的 C1。

### C2：首次初始化和恢复

- File：`scheduler/src/meta_store.rs`。
- Type / Structure：LoadedMetadata 与 CorruptState。
- Function / Method：`MetaStore::open`。
- Current Behavior：不存在。
- Target Behavior：创建目录并在 blocking task 打开 DB；空状态以单同步 WriteBatch 原子写 cluster 与 `{issued_end:1,reserved_end:1}`；重开核对 cluster、allocator、Store、Bootstrap 及 Spec §8 全部不变量；缺项、坏版本、非 canonical 字节、尾随字节或 claim 冲突返回 CorruptState。未识别 key 不新增拒绝语义。
- Interface：见 Interfaces 的 C2。

### C3：同步提交方法

- File：`scheduler/src/meta_store.rs`。
- Type / Structure：固定 key/value 编码 helper 和 WriteBatch。
- Function / Method：`commit_allocator`、`commit_store`、`commit_bootstrap`。
- Current Behavior：不存在。
- Target Behavior：每次在 `spawn_blocking` 内构造／提交单 WriteBatch，经 `Db::write_sync` 返回真实错误；编码失败、DB 失败和 Join 失败不改写来源。
- Interface：见 Interfaces 的 C3。

### C4：真实存储测试

- File：`scheduler/tests/unit/meta_store.rs`（拟新增），由 `meta_store.rs` 尾部标准测试模块声明挂载。
- Type / Structure：隔离临时目录和真实 Db。
- Function / Method：消费者行为场景。
- Current Behavior：不存在。
- Target Behavior：覆盖首次初始化、相同 cluster 重开、cluster mismatch、四类硬状态加载、版本／编码／尾随字节／不变量损坏；不使用 mock、注入钩子或源码断言。
- Interface：见 Interfaces 的 C4。

## Preconditions

- TASK-012 的 Config/model/error/FatalState 接口已经验收且输入版本固定。
- Shared Db 可以按 `Db::open(path, &[META_CF])` 重开并同步批写。
- 本任务不决定业务条件和发布顺序，只提供持久化原语及启动加载。

## Postconditions

- P1：空目录和合法非空目录均按 Spec 恢复，任何损坏在开放服务前拒绝。
- P2：三类增量硬写和初始化都使用具名 CF、固定字节布局和同步单批。
- P3：所有阻塞 DB 操作离开 Tokio executor；错误来源完整，无替身或 fallback。
- P4：真实 RocksDB 测试可证伪初始化／恢复／损坏合同。

## Owns

- Scheduler 私有 RocksDB key/value schema、编码、初始化、加载和同步提交方法。

## Does Not Own

- Metadata 条件计划、内存发布、poison 决策、Allocator 算法、RPC、网络、Server 数据库。

## Invariants

- ADR-050 D4：同步硬写成功前不得发布内存；错误结果未知。
- Spec §8：四类硬状态和全量加载检查固定。
- 共享 Db：default CF 不承载业务数据，全部 CF 无压缩，写入口只有 write_sync。
- `AGENTS.md`：不得新增代码注释。

## Interfaces

- Consumes：TASK-012 的 ClusterId、CanonicalUrl、领域记录/错误，以及 TASK-019 完成后的 `kubemeta_rocksdb::Db`。
- Produces：MetaStore、LoadedMetadata、AllocatorRecord 和三个提交方法。
- C1 Changes：AllocatorRecord 的 issued_end/reserved_end，PersistedStoreV1/PersistedBootstrapV1 和 LoadedMetadata 的全部 Spec 字段精确为 `pub(crate)`；其余字段私有，无 crate 外导出。
- C1 Callers：TASK-014 Metadata、TASK-015 Allocator。
- C2 Changes：`MetaStore::open(data_dir: PathBuf, configured_cluster_id: ClusterId) -> Result<(Arc<Self>, LoadedMetadata), StartupError>`。
- C2 Callers：Metadata::open。
- C3 Changes：三个 commit 方法精确为 Spec §10.1 的 `pub(crate) async fn`；调用方负责 commit 串行化和 poison。
- C3 Callers：Metadata 的硬写路径。
- C4 Changes：测试模块，无生产接口。

## Allowed

- 新增 C1～C4；修改 lib.rs 仅声明 meta_store。
- 私有 key/codec/scan helper 由执行者决定；必须保持固定布局和全字节消费。

## Ask First

- bincode/DB API 无法实现固定布局、全字节消费或同步单批。
- 需要新增持久化 key/version、迁移、fallback 或公开类型。
- 损坏恢复需要跳过记录、自动修复或部分开放服务。

## Forbidden

- MetaStore trait、内存实现、mock DB、failure injection、default CF 业务访问。
- 业务条件判断、PublishedMetadata、RPC 或 Server 生命周期。
- 新增代码注释。

## Verification

- V1：首次初始化和相同 cluster 重开，读取 cluster/allocator 精确值。
- V2：cluster mismatch、缺项、坏版本、尾随字节及全部 Spec 恢复不变量损坏均拒绝；未识别 key 不作为新增拒绝用例。
- V3：提交 Store/Bootstrap/Allocator 后重开读回固定值，default CF 无业务 key。
- V4：依赖/范围检查 → 所有同步 DB 调用在 blocking task，只有真实 Db，无 trait/mock/注释。

## Required Evidence

- 新增：`scheduler/src/meta_store.rs`（MetaStore、AllocatorRecord、PersistedStoreV1、PersistedBootstrapV1、LoadedMetadata、`MetaStore::open`、三个 `pub(crate) async fn commit_*`；固定 key/version/大端/bincode 布局：`0x01` cluster、`0x02` allocator 双 u64、`0x03` bootstrap、`0x04‖store_id_be` store；私有 helper open_db/store_key/encode_*/decode_*/classify_key/read_entries/load_metadata/initialize/verify_hard_state/check_id/check_url）；`scheduler/src/lib.rs` 仅加 `mod meta_store;`；`scheduler/tests/unit/meta_store.rs` 27 tests。
- V1 通过：首次初始化与同 cluster 重开定向测试 2/2（cluster=BE(7)、allocator 首启原子写 `{1,1}`、重开读回 `{5,9}`）。
- V2 通过：损坏拒绝定向测试 22 个（cluster mismatch、缺项、坏版本、尾随字节、截断、非 canonical URL、双角色同址、跨 Store 冲突、ID 越界、claim 冲突、Bootstrap 区间/epoch；未识别 key 容忍）。
- V3 通过：commit 后重开读回与字节级布局断言 3/3（default CF 迭代为空）。
- V4 通过：`cargo clippy --workspace --all-targets -- -D warnings` EXIT=0、`cargo test --workspace` 117 passed／0 failed（scheduler lib 58=31+27）、`cargo fmt --all -- --check` 通过；同步 DB 调用全部位于 `spawn_blocking`；无 trait/mock/注入钩子/新增注释；`jj diff --stat` 为 Allowed 文件集外加 3 处已登记的主模型 lint 修复（见"上游假设冲突"，经 R1 审查确认正当）。
- Contract deviation：① C2 字面把"尾随字节"列入 `CorruptState`，实现按更高优先级的 Spec §6/§8 将 bincode 尾随字节→`MetaStoreError::TrailingBytes`、解码失败→`MetaStoreError::Decode`（经 `StartupError::Storage` 拒绝启动，保留来源）；两者可观察行为一致（拒绝启动），已登记 Stage 差异表并提交 R1 复核。② `meta_store.rs` 顶部暂置 `#![allow(dead_code)]`（无 crate 内消费者，随 TASK-014～017 接入统一移除）。③ 加载新增两项布局一致性检查（Store key 与记录 store_id 一致；未识别 key 一律忽略）。
- 上游假设冲突：无阻断。附带发现并已由主模型修复：TASK-012 `config.rs:44` `needless_question_mark`、TASK-007 遗留 `kubemeta-rocksdb` `type_complexity`（私有 `CfEntry` 别名）、TASK-008 遗留 `server` `result_large_err`（定点 allow；ADR-051 唯一启动错误裁定不拆分）；Spec §18 clippy 门禁首次全量执行暴露。

## Stop Conditions

- TASK-012 或 TASK-019 未完成，或其基础接口发生相关变化。
- 持久化布局、错误分类或恢复不变量无法按 Spec 实现。
- 继续工作需要决定 Metadata 发布、重试或迁移语义。
