# ADR-005：由唯一 State owner 串行执行异步批量物理压缩

## 状态

已接受。命令作用域与 Peer/Region 路由由 [ADR-007](./ADR-007-peer-region-storage-boundary.md) 补充；本 ADR 的唯一 State owner 与 CompactBatch 决策不变。

## 日期

2026-09-04

## 上下文

Stage 003 需要实现 etcd v3.6.5 兼容的逻辑压缩水位与三候选 Backend 的物理历史裁剪。完整同步裁剪可能长时间占用状态 writer，放大正常 Raft apply 的尾延迟；但让独立 Tokio task 直接修改并发布 State，又会打破 Stage 002 已建立的唯一 writer 与 ArcSwap 单发布者不变量。

当前 State 使用 imbl 持久化 map。物理裁剪后发布新根可以让新读者脱离旧历史，但已经持有旧 MvccSnapshot 的读者仍会通过 Arc 固定旧根。压缩因此需要同时处理：

- committed Compact 命令的确定性错误判定和逻辑水位；
- 节点本地物理裁剪的节流、恢复与进度；
- Raft apply 与物理维护对同一 State 的串行修改；
- DualTree 的 KeyIndex/RevisionValueStore 批次原子性；
- Compact target 连续推进时的 worker 代际；
- 每批发布带来的停顿、path copy 与内存回收权衡。

详细推演见 [Compact 异步批量执行讨论记录](../compact-batch-worker-discussion.md)。

## 决定

### 逻辑 Compact 与物理裁剪分离

客户端 Compact 必须作为 committed Raft command 有序 apply。apply 在该日志位置完成：

1. `target > current_revision` 返回 ErrFutureRev；
2. `target <= compacted_revision` 返回 ErrCompacted；
3. 更新逻辑 `compacted_revision`；
4. 发布包含 state、revision、compacted revision 的 ArcSwap 快照；
5. 通知节点本地 compactor 最新目标；
6. 返回 Compact RPC。

逻辑水位立即决定读与 Watch 行为，不等待物理裁剪：Range 在 `0 < revision < compacted_revision` 时返回 ErrCompacted，`revision == compacted_revision` 仍可读。

### 继续保持唯一 State owner

不让 Compact worker 直接持有或修改 `MvccStateMachine`，不给 StateMachine 增加共享 Mutex。新增唯一 State owner task，独占 StateMachine，并串行处理两种平级内部请求：

```rust
enum StateRequest {
    RaftApply {
        command: RaftCommand,
        response: oneshot::Sender<Result<ApplyResult, ApplyError>>,
    },
    CompactBatch {
        target_revision: i64,
        cursor: Option<CompactCursor>,
        budget: usize,
        response: oneshot::Sender<CompactBatchResult>,
    },
}
```

这里“平级”指两者都由 owner 队列串行执行；逻辑 Compact 仍来自 RaftApply，CompactBatch 是不进入复制日志的节点本地物理维护请求。

### 使用单个常驻 Tokio compactor

facade 初始化时启动一个常驻 compactor，空闲时等待目标更新。禁止每个 Compact request 启动独立 worker。

worker 只负责：

- 跟踪最新 desired target；
- 捕获一次工作的固定 `work_target`；
- 持有与该 target 绑定的 cursor；
- 向 State owner 提交 CompactBatch；
- 满批后节流；
- shutdown、异常退出和恢复。

如果压缩 80 期间接受 100，逻辑水位立即变成 100；worker 先完成固定 work_target=80，将 finished 推进到 80，再重置 cursor 压缩 100。finished 不得跳到未实际完成的 target，也不得回退。

### 分离复制水位与本地物理进度

只有逻辑 `compacted_revision` 属于 AppliedState。节点本地 compactor 保存：

```rust
struct CompactorProgress {
    desired_revision: i64,
    finished_revision: i64,
    cursor: Option<CompactCursor>,
}
```

不同副本允许有不同 finished/cursor，但相同日志位置必须有相同逻辑 compacted revision 和相同外部可观察行为。

不保存独立 `compacting: bool`；压缩状态由 `finished_revision < desired_revision` 推导。worker 启动、panic 后重建与恢复也依据该不变量，不以 bool 作为不可恢复门闩。

### 单批默认预算 500 个历史 revision

一个删除预算单位是“一个已证明可删除的历史 revision”，不是 key、map 节点或底层 remove 次数。Backend 提供批次接口：

```rust
fn compact_batch(
    &mut self,
    target: i64,
    cursor: Option<CompactCursor>,
    budget: usize,
) -> CompactBatchResult;
```

默认 `budget=500`。cursor 必须能定位 key 内的 revision；单个 hot key 的长版本链同样可以分批。cursor 与 work_target 绑定，不直接复用到新目标。

DualTree 在同一批内同步修改 KeyIndex 和 RevisionValueStore，再由 owner 发布；任何中间发布状态都不得出现索引指向缺失 KeyValue。每 key 保留 `<= target` 的最大 base revision与所有 `> target` 的 revision；等于 target 的墓碑必须保留供 Watch 回放。

### 每个非空批次统一发布，满批后休眠 200ms

State owner 完成整个批次后执行一次 ArcSwap store。worker 收到结果后：

- `done=true`：推进 finished，不休眠；
- `done=false` 且批次达到预算：在 owner 外休眠 200ms；
- 新 target 只更新 desired，不创建第二 worker。

`500` 和 `200ms` 是内部初始参数，不成为 RPC 或配置兼容性契约；获得基准数据后可以由后续 ADR 调整。

### 明确定义 finished

`finished_revision=N` 只表示当前发布 State 根已经按 N 的 keep 规则完成裁剪，不保证旧 imbl 根所占内存已经释放。读路径和 Watch 历史回放不得跨网络 `.await` 长期持有 MvccSnapshot；应先物化所需结果并释放快照。

## 考虑的替代方案

### Compact task 直接写 StateMachine，并用 Mutex 与 Raft apply 互斥

优点：代码直观，worker 可直接批量删除和发布。

拒绝原因：离锁 clone/裁剪/回写会用旧根覆盖后续 apply；全过程持锁则改变唯一所有者模型、阻塞 executor，并在真实 Raft 接入时需要重构。Mutex 只提供互斥，不解决基于旧快照回写导致的 lost update。

### 每个 Compact request 启动一个 worker

优点：请求处理逻辑局部，不需要常驻任务。

拒绝原因：目标 80/100 的任务可能乱序完成，使 finished 回退或误报；任务 panic 后的运行标志还可能阻止恢复。单常驻 worker + 单调目标没有这些代际竞态。

### 一次同步完成全部物理裁剪

优点：实现简单，只发布一次，总 ArcSwap store 次数最少。

拒绝原因：版本链或 keyspace 大时会长时间阻塞正常 apply，形成不可控尾延迟。当前目标优先约束单次 writer 停顿。

### 所有批次结束后只发布一次

优点：减少 ArcSwap store 和持久 map 根数量。

拒绝原因：无法逐步让新请求脱离被删除历史；完整裁剪仍需在未发布 current 上累积，增大单次最终发布前的内存压力。每批发布更符合增量回收目标。

### 在 AppliedState 保存 finished、cursor 和 compacting

优点：所有状态集中，查询方便。

拒绝原因：这些字段取决于节点调度速度，不是复制状态；不同副本在同一 Raft index 会不同。`compacting` 还是可推导的冗余状态，容易与两水位矛盾。

## 后果

- StateMachine 仍由唯一 owner 修改；Raft apply 的并发正确性模型不变。
- facade 增加 StateRequest 队列、常驻 compactor、目标 channel、cursor 与 shutdown/join 生命周期。
- 逻辑水位和物理删除不同步；外部错误语义由逻辑水位决定。
- 每批最多删除 500 个 revision，单次停顿有界，但总 ArcSwap store、persistent-map path copy 和 CPU 开销可能高于一次性压缩。
- 休眠 200ms 会延长完整压缩时间；在持续写入负载下需要观察 compaction lag，防止历史增长速度超过回收速度。
- 长生命周期旧快照仍可延迟真实内存释放；finished 不能作为 RSS 已下降的承诺。
- 实现后必须记录每批删除数/耗时、apply p99/p999、target-finished lag 与完整压缩时间；没有基准数据前不调整默认批次和节流参数。

## 不变量

```text
0 <= finished_revision <= desired_revision <= current_revision
logical_compacted_revision == desired_revision
compacting == (finished_revision < desired_revision)  // 推导，不存储
```

每次 owner 发布还必须满足：

```text
KeyIndex 中可见 revision 必有对应 KeyValue
latest 读取结果不因物理压缩改变
revision == logical_compacted_revision 仍可读/可 Watch 回放
所有 revision > logical_compacted_revision 完整保留
State 根永远包含该 owner 已处理的全部 Raft apply
```

## 关联

- [Fake Raft Facade、Watch、Lease 与物理压缩设计](../../FACADE-STORAGE-SEMANTICS-DESIGN.md)
- [Stage 002 ADR-004：在索引阶段限量物化 Range 结果并过滤墓碑](../../../002-project-skeleton-data-model/docs/adr/ADR-004-index-limited-range-materialization.md)
- etcd v3.6.5 `kvstore.go`：逻辑 compactMainRev 与异步 scheduleCompaction
- etcd v3.6.5 `key_index.go`：compact 保留 `<= atRev` 的最大 revision，等于水位的墓碑继续保留
