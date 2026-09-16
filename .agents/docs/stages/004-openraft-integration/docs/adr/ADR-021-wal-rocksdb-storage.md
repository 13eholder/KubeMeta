# ADR-021：Region 优先的 WAL 编码与 RocksDB 存储边界

## 状态
已接受。本文整理 WAL、RocksDB 编码、Column Family 与批量提交讨论；仅记录目标设计，不修改代码，不表示持久化、恢复或快照路径已实现。2026-09-15 log 存储轮实现 meta/log CF 与 key 布局；§7 的"blocking 执行环境调度方式"经 [ADR-025](./ADR-025-fresh-start-config-assembly.md) §6 关闭为同步直调（openraft 单协程定序），Wal 命名落地为 RaftLogStore（ADR-023 §6）。2026-09-16 [ADR-027](./ADR-027-error-mvcc-boundary-convergence.md) 收敛 §8 错误边界：RocksDb 只暴露 DbError、经 SharedStorage 由 NodeStorage 持有；"返回底层错误"的跨模块解释由 ADR-027 取代。

## 日期

2026-09-15

## 上下文

节点内多个 Region 共享 RocksDB，每个 Region 对应独立 Raft 组。OpenRaft 的 NodeId 只表示 member_id，因此 Wal 必须持有 region_id，在访问共享数据库时构造本组命名空间。

借鉴 TiKV 的资源分类与有序编码，但不照搬 raft-rs 的 HardState 聚合结构。OpenRaft 分别调用 Vote、Committed 和日志接口；独立元数据 key 能避免每次更新都读改写整个聚合记录。接口分离不禁止物理聚合，本决策选择分 key 是为了明确更新所有权并减少耦合。

日志数据通常为 20～50KB，而 Vote 等元数据很小，访问模式与优化方向不同。因此现在按资源类型拆分 CF，不等到出现性能问题再迁移。跨 append 的应用层 group commit 则尚无定量瓶颈证据，不提前引入。

## 决定

### 1. 节点共享普通 DB，明确使用 meta 和 log CF

- 一个节点共享一个普通 RocksDB DB，业务记录只使用名称明确的 `meta`、`log` 两个 CF。
- `meta` 保存 Vote、Committed、LastPurged；未来 RegionMeta 也归入此 CF。
- `log` 保存完整 Raft Entry。
- RocksDB 必需的 `default` CF 保留，但不存放项目业务记录，不把它用作 meta CF。打开已有 DB 时须正确处理 default、meta、log 的 CF 描述与句柄。
- 不按 Region 创建 CF。各 Region 通过 key 前缀隔离，避免动态 CF 生命周期与每 CF 资源开销随 Region 数量增长。
- 当前 default/meta/log 三个 CF 都显式使用 LZ4，避免 rust-rocksdb wrapper 与底层 C++ 默认值差异改变实际配置；其余 write buffer、SST、block 和 compaction 调优数值不冻结。
- 两个 CF 仍共享 DB WAL；CF 分离不表示磁盘持久化相互独立。

### 2. Region 优先编码

CF 已经区分元数据与日志，key 不再重复编码 meta/log 资源标记。沿用 Raft 根命名空间和固定宽度大端整数，布局为：

```text
meta CF:
  key   = 0x01 | region_id:u64_be | meta_type:u8
  value = 对应元数据编码

log CF:
  key   = 0x01 | region_id:u64_be | log_index:u64_be
  value = 完整 Entry 编码
```

- meta_type 区分 RegionMeta、Vote、Committed、LastPurged；具体编号在编码实现规格中统一冻结，RegionMeta 编号应排在本 Region 的其他元数据之前。
- RegionMeta 当前仅预留资源类别，不写空记录、不提前实现其内容。
- region_id 在资源子类型之前，便于连续扫描一个 Region 的元数据、按 Region 恢复与清理。
- member_id 不进入 key：DB 已属于本机 member，Wal 用 region_id 区分本机各组。
- region_id、log_index 固定宽度、大端编码，保持字节序与数值序一致。
- value 的序列化格式、版本与损坏检测方式留给实现规格；不得因 key 含 index 就丢弃完整 LogId 的身份信息。
- 日志范围的半开上界依赖 Region 前缀后继，因此公开配置拒绝 `region_id == u64::MAX`；RaftLogStore 对直接构造的该值仍返回 `StorageError::IO(InvalidInput)`，不得 panic。`log_index == u64::MAX` 以相邻 Region 的 index 0 key 作为半开上界，不得读入或删除相邻 Region。

按 Region 优先排列提供恢复局部性，但不承诺未经测量的启动提速。拆 CF 后不存在跨 CF 的单个有序 iterator：恢复先读取 meta CF，再按 Region 定位 log CF，不应声称一次扫描能顺序经过两类记录。

### 3. 元数据分 key，完整保存 OpenRaft 身份

| 元数据 | 保存内容 |
|---|---|
| Vote | 完整 Vote，包括 LeaderId 和 Vote.committed 布尔状态 |
| Committed | 完整已提交 LogId |
| LastPurged | 完整已清理前缀边界 LogId |
| RegionMeta | 未来 Region 元数据，当前不实现 |

- 当前 LeaderId 的 term、node_id 必须完整保留；node_id 表示对应投票或历史日志的成员身份，不一定是当前 leader，也不能用本机 member_id 替换。
- Vote.committed 不等于日志提交位置；前者是投票状态，后者独立保存在 Committed key。
- Committed 和 LastPurged 保存完整 LogId，不只保存 index。尤其 LastPurged 对应 Entry 已被删除，恢复时无法再从该日志找回 LeaderId。
- Entry 同样保存完整 log_id 和 payload。

### 4. 区分 purge 与 truncate

- `purge(id)` 删除 index ≤ id.index 的日志前缀，并推进 LastPurged。
- `truncate(id)` 删除 index ≥ id.index 的冲突后缀，不推进 LastPurged，不修改 last-applied。
- 不额外持久化名为 Truncate 的位置记录。实际剩余日志与 LastPurged 足以表达日志边界；若后续另存 last-log 缓存，必须同时维护其一致性。
- LastPurged 归 Wal，不与状态机共同读改写一条 RaftApplyState，避免丢失更新。

### 5. Option 表示状态不存在，不表示跳过持久化

```text
save_committed(Some(id)) → Put(meta CF, committed_key, encode(id))
save_committed(None)     → Delete(meta CF, committed_key)
read_committed():
  key 不存在             → Ok(None)
  key 存在且解码成功      → Ok(Some(id))
  读取或解码失败          → Err
```

None 不能映射为不操作，否则会残留旧值。index=0 是合法日志位置，不能作为不存在的哨兵。

崩溃后恢复原 Region 必须保留并读取原有 Vote、Committed、日志和快照，不主动清空 committed。新 Region 使用空命名空间；复用旧命名空间需要明确的完整旧副本销毁流程，单独删除 committed 不等于重建 Region。

### 6. WriteBatch 提供原子更新，不引入事务型 DB

使用上游 WriteBatch，不使用 TransactionDB、OptimisticTransactionDB、事务锁或冲突检测。

前提：同一 Region 的写入顺序明确、状态机单 writer、不同 Region 的 key 不相交、Wal 与状态机没有并发覆盖同一聚合记录的路径。状态机单写者不表示整个共享 DB 只有一个 writer；不同 Region 可以并发提交独立 batch。

| 操作 | batch 内容 |
|---|---|
| save_vote | meta CF Put Vote |
| save_committed | meta CF Put 或 Delete Committed |
| append | log CF 多条 Put Entry |
| purge | log CF DeleteRange + meta CF Put LastPurged |
| truncate | log CF DeleteRange 冲突后缀 |

WriteBatch 支持同一 DB 内跨 CF 原子更新，purge 的日志删除和边界更新必须放在同一 batch。

DeleteRange 使用半开区间 `[begin, end)`。实现必须正确转换包含式日志边界，处理 u64::MAX，确保不跨 Region。范围删除是逻辑删除，物理空间由后续 compaction 回收。

### 7. 当前统一同步持久写

- RocksDB WAL 开启；使用 `write_opt`，固定 `sync=true`，不允许调用方随意禁用 WAL 或降级为非同步写。
- WriteBatch 原子性不等于持久性；同步写成功之后才可作出相应持久化完成承诺。
- save_vote 返回前必须持久化；append 的成功持久化回调只能在对应日志持久化后触发，失败必须传递给 OpenRaft。
- 同一 Wal 的 Vote、日志等写 IO 保持顺序，不能把多个写任务随意 detach 导致后发操作先完成。
- 不给整个 DB 加全局 Mutex，避免把独立 Region 人为串行化。

rust-rocksdb API 是同步的。RocksDb 保持同步接口，Wal 在异步 trait 边界使用 blocking 执行环境处理可能阻塞的存储操作；一个批次或一次区间读取作为一个工作单元，不逐条派发任务。具体调度方式在实现规格中确定，不新增全局 DB actor 或存储队列。

### 8. RocksDb 薄封装，Wal 解释 Raft 语义

RocksDb 负责：

- 打开 DB、创建或打开固定 CF、持有并提供受控 CF 访问；
- 保存统一 DB/CF 配置与持久 WriteOptions；
- 提供指定 CF 的 pinned 点查、有界 iterator 和统一持久 batch 写入；
- 返回底层错误，不解释 Vote、Committed、Region 或日志边界。

Wal 负责：

- 持有 region_id 与共享 RocksDb 句柄；
- 构造 key、编解码 value、选择资源所属 CF；
- Vote/Committed/LastPurged 与 Entry 的语义；
- 范围查询、purge/truncate 边界、OpenRaft 顺序和回调；
- 将底层错误结合操作上下文映射为 StorageError。

直接复用上游 WriteBatch，不再定义同构 Batch、通用 StorageEngine trait、自定义 iterator trait 或通用扫描回调框架。不得通过公开可写底层 DB 或 Deref 绕过统一持久化策略。

点查优先 get_pinned 后直接解码，减少中间 Vec 拷贝；范围读取设置上下界，可使用 raw iterator 直接解码借用的 value，但必须检查 iterator 状态并传播错误。Pinned value 及时释放，不为避免复制长期占用底层资源。

### 9. 现在只做单次 append 合批，跨调用聚合待测量

- 一次 append 中所有 Entry 放入一个 WriteBatch，不能每条日志独立同步。
- 多 Region 可以并发提交同步写，RocksDB 内部 write group 有机会摊薄 WAL 与同步成本，但不把特定合并效果作为保证。
- 当前不实现应用层跨 append 聚合、不新增计数器刷盘协议、不使用非同步写后周期性 sync WAL。
- 后续测量 append 批次大小、字节数、并发 Region 数、同步写耗时、写回执 p99 和同步 I/O 瓶颈后，再决定是否加入节点级 group commit。

若确有需要，优先方案是有序队列聚合多个请求为一个 WriteBatch，执行一次同步写，完成后准确通知该批请求。需要字节上限、最大等待时间、请求数量上限、背压、错误传播及完成通知集合；计数器本身不足以确定持久化覆盖范围，低负载也不能无限等待凑批。

这类聚合不需要额外 Cargo feature 或事务型 DB。分散非同步写后再同步 WAL 的方案需要更复杂的批次完成边界，因此不作为当前路径。

### 10. 不把 CF 或应用进度误作持久快照

- RocksDB snapshot 是本地一致读取视图，不是持久快照制品；checkpoint 面向 DB，不自动成为每 Region 的 Raft 快照。
- 当前内存 MVCC 的业务状态不能仅靠日志 CF 或持久化 last-applied 恢复。
- 不允许只持久化前进的 last-applied，崩溃丢失内存状态后据此跳过日志。
- 内存状态机的恢复应基于持久快照及后续已提交日志重放；应用进度、membership、业务状态和快照发布的一致性在状态机/快照规格中进一步确定。
- purge 不得破坏恢复链。按 Region 建 CF 并不能替代上述快照与恢复协议。

## 考虑的替代方案

- **default CF 作为元数据 CF**：不采用。明确使用 meta/log，default 不承载业务数据。
- **单 CF 保存所有资源**：不采用。小元数据与大日志的负载差异明确，分离便于独立优化。
- **每 Region 建 CF**：暂不采用。资源与生命周期成本增长，且不能直接解决独立 Raft 快照。
- **聚合 HardState/RaftApplyState**：不照搬。按 OpenRaft 接口保存独立元数据，避免跨所有者的整条记录覆盖。
- **事务型 DB**：不采用。当前单组顺序和 key 所有权约束下，WriteBatch 原子写足够。
- **立即实现应用层 group commit**：暂不采用。缺少定量瓶颈证据，队列、延迟和完成语义复杂度不值得预付。
- **关闭 WAL 或异步落盘后立即回执**：不采用。违反持久化完成契约。

## 后果

- meta/log CF 分类与 Region 优先 key 顺序共同形成存储组织，不依赖 per-Region CF。
- 编码必须保留完整 OpenRaft 身份信息；独立 key 不意味着跨 key 的关联更新可以失去原子性。
- 同步写先建立可验证的正确性基线，后续优化必须保留同样的顺序与回执承诺。
- CF 策略不要求 multi-threaded-cf；该 feature 针对 CF 管理模式，不是普通 DB 并发访问开关。固定 CF 不引入运行时动态管理需求。
- 当前依赖默认包含多种压缩算法；算法取舍、额外 Cargo features 和调优配置不在本轮修改。
- 本文不新增 RegionMeta、Lease/Compact、快照协议或 group commit 实现，不修改历史骨架验收结论。

## 来源与关联

- [ADR-014：节点级共享资源边界](./ADR-014-node-storage-boundary.md)
- [ADR-016：Peer 邮箱与 Router](./ADR-016-peer-mailbox-model.md)
- [ADR-017：OpenRaft 骨架](./ADR-017-openraft-skeleton.md)
- [ADR-019：成员身份与命令复用](./ADR-019-openraft-identity-command-reuse.md)
- [OpenRaft 0.9.25 存储接口](https://github.com/databendlabs/openraft/blob/v0.9.25/openraft/src/storage/v2.rs)
- [OpenRaft 0.9.25 LogId](https://github.com/databendlabs/openraft/blob/v0.9.25/openraft/src/log_id/mod.rs)
- rust-rocksdb 0.25.0：已核对本地依赖的 src/db.rs、src/db_options.rs、src/write_batch.rs 和 Cargo.toml；使用 write_opt、WriteOptions、CF 读取与跨 CF WriteBatch，不据此声称实现或性能验证已完成。
