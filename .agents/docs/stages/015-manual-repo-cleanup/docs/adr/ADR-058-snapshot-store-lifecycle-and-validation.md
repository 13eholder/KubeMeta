# ADR-058：快照存储生命周期与校验路径重构

## 状态

已接受（用户主刀实施后补记）

## 日期

2026-10-20

## 上下文

重构前，快照与状态机协同存在四类缺陷：

- `raft/snapshot.rs` 单文件承载 SnapshotFile 句柄、SnapshotStore 接纳、SnapshotBuilder、payload 编解码与错误助手，职责交织。
- **启动恢复路径缺失**：`StateMachine::new` 构造空 MVCC，`applied`/`membership` 初始为空，`applied_state` 直接返回空值；OpenRaft 依赖日志全量重放，日志一旦被 purge，重启即丢失已提交状态。
- 每 RaftGroup 在 `create_raft` 内各自 `SnapshotStore::new`，同一 Region 的 Store 生命周期无人拥有，重复创建互不可见。
- `install_snapshot` 为手工内联序列：解码直接在 worker 串行段 await，`format_version`/region 校验、`install_path`/`sync`/`rename`/`set_keep`/`adopt_installed`/清理旧文件分散在状态机与句柄两处；MVCC 重建发生在文件持久化之前。payload 无完整性校验，文件错误不带路径上下文。

本轮由用户主刀实施，代码先行落地；重构后经[协同设计审查](../../../../../../raft-state-machine-snapshot-review.md)（2026-10-20）逐链路核对，残留问题登记于本 ADR 后果段。

1. **模块拆分**：`snapshot.rs` 拆为 `snapshot/{format,file,store,builder}.rs` 加模块根。format 持有持久结构与编解码、完整校验；file 持有异步流句柄与临时文件 RAII（Drop 删除、`set_keep` 保活、`lend_std`/`reclaim_std` 桥接 std/tokio）；store 持有文件接纳、current 单调更新、ID 分配与清理；builder 只做 OpenRaft `RaftSnapshotBuilder` 适配。错误类型与三个 `StorageError` 助手留在模块根。
2. **SnapshotManager per-Region 注册表**：`create_store`/`get` 拆分；`NodeStorage` 持唯一 manager，`create_raft` 改为注入对应 Region 的 Store。Store 生命周期归节点，同 Region 重复创建直接 panic（fail-fast，测试以 `#[should_panic]` 锁定）。
3. **持久化收拢进 Store**：`persist()` 统一 write → sync file → rename → sync dir（TempPath RAII 兜底清理），`build()` 与 `commit()` 共用。安装路径由手工序列收敛为：解码（`spawn_blocking`）→ `payload.validate`（region 一致 + payload meta 与 OpenRaft meta 全等）→ `store.commit`（persist + publish + `Published` 才 `set_keep`，接纳决策原子化）→ `restore_snapshot`（重建 MVCC 并发布视图）；`Obsolete` 显式返回 invalid 错误。
4. **启动惰性恢复**：新增 `recovered` 标志与 `recover_snapshot()`，`applied_state()` 首次调用时 open current → 解码 → 校验 → `restore_snapshot`，恰好执行一次。恢复与安装共用同一条重建发布尾段；`applied_state` 返回前完成恢复，OpenRaft 的日志重放位置据此正确（见 domain/openraft K6 更新）。
5. **完整性与错误上下文**：payload 尾部追加 4 字节 LE CRC32（crc32fast），解码校验过短、CRC 不符与尾随字节；文件 I/O 统一 fs-err，错误携带路径。
6. **get_snapshot_builder 同步物化 payload**：在串行段一次性组装完整 `SnapshotData`（含 `view().snapshot().records`）交 builder 持有，替代此前"builder 持冻结 view、后台物化"的分工。物化点单一、builder 无再入状态；代价见后果第 2 条。
7. **LogStore 解码不变量收敛**（衔接 ADR-057）：`decode_value` 的尾随字节从 `TrailingBytes` 错误变体改为 `assert_eq!` 断言——尾随字节属编码不变量违因而非可传播失败，release 同样 panic；错误文案统一加 `failed to` 前缀。

## 考虑的替代方案

### 安装失败引入文件层回滚（commit 后重建失败时恢复旧 current）

优点：持久 current 与内存状态不分叉。

拒绝原因：旧文件删除与接纳回滚的组合复杂度高于收益；本轮选择解码先行 + 重建尾段无 await 以缩小分叉窗口，完整阶段化（构造候选状态 → 提交 → 纯替换）留待审查问题 5 的后续裁定。

### 快照格式保留版本字段（沿用旧 `SNAPSHOT_FORMAT_VERSION` 校验）

优点：格式演进可与历史文件区分。

拒绝原因：beta 阶段格式允许破坏性演进、升级不承诺兼容旧快照文件，单代际格式下版本字段是无消费者的死配置；未知版本拒绝策略待格式首次真实演进时随格式设计一并补（审查问题 6 登记）。

### 恢复路径沿用"日志全量重放"而不读快照

优点：无需引入 `recovered` 标志与恢复尾段。

拒绝原因：purge 一旦生效即产生不可重放的空洞；空 MVCC + `applied=None` 的重启行为不是可部署语义。

## 后果

- 重启恢复能力补齐：有 current 快照时恢复业务状态与 applied/membership，无快照时行为同旧（日志重放）。
- 新增依赖 crc32fast、fs-err；快照文件为 bincode（meta、records）+ 4 字节 CRC 尾，无版本字段。
- 审查核对的残留问题（均登记待后续裁定，按处理顺序）：
  1. **P1**：`RaftLogStore::purge` 不感知快照持久化进度，安装未 rename 前崩溃且 purge 已落盘时存在本地恢复基线缺口；修复方向是快照层暴露持久化推进点、purge 依赖之。
  2. **执行边界**：全量物化回到 `get_snapshot_builder` 串行段，阻塞同组后续 apply/安装命令；`MvccView` 的 O(1) 克隆基础已在，恢复后台物化不需要新框架。
  3. **P2**：重启后同 LogId 重建会复用 snapshot_id，`Obsolete` 不 `set_keep` 且句柄 Drop 按路径删除，已复现可删掉 current；ID 唯一性与删除权限收拢 Store 待做。
  4. **P2**：启动扫描只解 `SnapshotDataMeta` 即选择并删除其余正式文件，完整校验晚于不可逆清理。
  5. membership 双事实源（raft metrics 与 AppliedView 混用）与格式版本字段为开放设计项。
- 文件删除权限仍分布在句柄 Drop、调用方 `set_keep` 与 Store 清理三处；本轮已把 build/commit 的接纳与 keep 决策收进 Store，builder 路径的 `set_keep` 仍由调用方配合，权限彻底收拢随问题 3 一并处理。
- 审查同时排除的候选（builder/install 交错回退、惰性恢复位置、成功持久化路径 sync 顺序等）不再立项。
