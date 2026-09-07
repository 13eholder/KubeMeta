# Compact 异步批量执行讨论记录

**日期**：2026-09-04
**状态**：已收敛
**所属 Stage**：[003-fake-raft-facade](../STAGE.md)
**关联设计**：[FACADE-STORAGE-SEMANTICS-DESIGN.md](../FACADE-STORAGE-SEMANTICS-DESIGN.md)

## 1. 原始提案

- Compact 设计为 Tokio task；收到压缩命令后启动；
- 每批删除 500 条历史数据，完成整个批次后发布新状态；
- 满批后休眠 200ms，再执行下一批；
- Compact task 成为 Raft apply 之外的第二 writer，因此给 StateMachine 加锁；
- StateMachine 记录上一次完成水位、当前目标水位和是否正在压缩。

提案目标是缩短单次物理压缩占用 writer 的时间，降低压缩对正常 apply 延迟的影响，并通过分批发布逐步释放历史状态。

## 2. 一致意见

以下方向保留：

1. 物理压缩由独立、常驻的 Tokio worker 调度；
2. 单批默认删除预算为 500 个可删除历史 revision；
3. 一个批次必须完整修改内部索引与 revision-value store 后才允许发布；
4. 满批且仍有剩余工作时，worker 在 State owner 外休眠 200ms；
5. 每个完成的非空批次发布新的 ArcSwap 根，使新请求逐步脱离旧历史；
6. `500` 与 `200ms` 是内部初始参数，不形成外部 API，最终由 benchmark 调整。

批处理的主要目标是降低单次停顿和尾延迟，不保证降低总 CPU、path copy 或 ArcSwap store 次数。

## 3. 关键修正：Compact task 不成为第二 writer

直接让 Compact task 与 Raft apply 共同写 StateMachine，即使加锁也有两个问题：

1. 如果任务执行 `load/clone → 离锁裁剪 → 重新加锁 store`，Raft apply 可能在中间发布新 revision，随后被基于旧状态生成的压缩根覆盖；
2. 如果整个批次从读取到发布都持锁，虽然不会丢写，但会把独占 StateMachine 的所有权模型改成共享锁模型，真实 Raft 接入时还需重构，并可能阻塞 Tokio executor。

最终决定保留唯一状态 owner。Raft apply 请求与本地物理压缩请求平级进入 owner 队列：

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

唯一 owner task 持有 `MvccStateMachine` 并串行处理两类请求。Compact worker 只负责目标跟踪、批次调度、节流和生命周期，不直接持有 `&mut StateMachine`，不需要给 StateMachine 加 Mutex。

这里的“平级”只指 owner 队列中的请求层级：客户端 Compact 的**逻辑水位更新**仍必须作为 committed Raft command 有序 apply；只有**物理删除批次**是节点本地维护请求，不进入复制日志。

## 4. 逻辑压缩与物理压缩分离

### 4.1 逻辑水位

`AppliedState.compacted_revision` 是已经由 Raft apply 接受的逻辑水位，决定 Range/Watch 错误：

- Range：`0 < revision < compacted_revision` → ErrCompacted；
- Range：`revision == compacted_revision` 仍可读；
- Compact：`target <= compacted_revision` → ErrCompacted；
- Range/Compact：目标大于当前 MVCC revision → ErrFutureRev。

逻辑 Compact apply 在返回 RPC 前必须：

1. 在 committed entry 所在顺序点完成 FutureRev/重复水位校验；
2. 更新 compacted revision；
3. 发布包含 state、revision 和 compacted revision 的 ArcSwap 快照；
4. 通知本地 worker 有新 target。

物理删除尚未开始不影响逻辑 ErrCompacted 语义。

### 4.2 物理进度

物理进度属于节点本地 compactor：

```rust
struct CompactorProgress {
    desired_revision: i64,
    finished_revision: i64,
    cursor: Option<CompactCursor>,
}
```

不把 finished/cursor 写入 replicated AppliedState。不同副本在同一 Raft applied point 上可以有不同物理进度，但必须有相同逻辑 compacted revision 和相同可观察结果。

`compacting` 不单独保存：

```text
compacting := finished_revision < desired_revision
```

额外 bool 会产生 `finished < desired` 但 `compacting=false` 等非法组合，并在 worker panic 后成为无法自动恢复的门闩。

## 5. Worker 生命周期与新目标

facade 初始化时启动一个常驻 worker，而不是每个 Compact request spawn 一个任务。target 使用携带最新值的 channel/状态，不只依赖可能丢唤醒的通知。

worker 每轮捕获明确的 `work_target`：

```text
读取 desired target
→ work_target = desired
→ 从 cursor 开始逐批 compact 到 work_target
→ 完成后 finished = work_target
→ 重新读取 desired
→ desired 更大则重置 cursor，开始下一轮
```

压缩 80 期间接受 100 时，逻辑 target 立即变成 100，但 worker 先完成自己捕获的 80，再开始 100。禁止两个 worker 并发，也禁止任务 A 在只完成 80 时把 finished 直接写成最新 target 100。

worker 被取消、panic 或重启后，以 `finished_revision < logical_compacted_revision` 为条件幂等恢复，不依赖“收到命令时是否成功 spawn”。

## 6. 批次原子性与 cursor

“删除 500 条”定义为：最多删除 500 个已证明可删除的历史 revision。不能把 KeyIndex remove 和 RevisionValueStore remove 分别计数，也不能按容器节点或 key 计数。

DualTree 的同一 revision 必须在一个批次内同时从 KeyIndex 和 RevisionValueStore 删除；发布的每个中间状态都必须满足：

```text
可见 KeyIndex revision 必有对应完整 KeyValue
rev == compacted_revision 读取仍有效
所有 revision >= compacted_revision 的 Watch 事件仍可回放
```

cursor 必须能定位到 key 内部 revision；只记录 key 会使单个长版本链无法按 500 条切片。cursor 与 `work_target` 绑定，目标变更后不得把旧 cursor 直接用于新 target。

Backend 接口建议：

```rust
fn compact_batch(
    &mut self,
    target: i64,
    cursor: Option<CompactCursor>,
    budget: usize,
) -> CompactBatchResult;

struct CompactBatchResult {
    deleted: usize,
    next_cursor: Option<CompactCursor>,
    done: bool,
}
```

## 7. 发布与内存回收语义

接受逻辑水位时必须发布一次，即使 keyspace revision 没变化；否则 Compact RPC 返回后新读请求仍可能加载旧水位。

每个非空物理批次完成后再发布一次。旧 MvccSnapshot 通过 Arc 持有压缩前 imbl 根，因此 `finished_revision` 只表示“当前发布根已完成物理裁剪”，不表示旧内存已经实际释放。

读路径和 Watch 历史回放在任何 `.await` 前物化所需结果并释放 snapshot，避免慢网络客户端长期固定旧根。

## 8. 最终结论

采用：常驻 Tokio compactor + 每批 500 revision + 满批后休眠 200ms + 每批发布。

不采用：Compact task 直接成为第二 writer、StateMachine Mutex、每命令 spawn worker、独立 `compacting` bool。

核心不变量是：Raft apply 与 CompactBatch 都由唯一 State owner 串行执行；逻辑水位属于复制状态，物理进度属于节点本地维护状态。
