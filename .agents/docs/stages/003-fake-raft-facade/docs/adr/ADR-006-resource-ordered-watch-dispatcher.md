# ADR-006：使用独立 OS WatchDispatcher 提供资源级有序事件分发

## 状态

已接受

## 日期

2026-09-04

## 上下文

Stage 003 需要实现 Kubernetes v1.35.5 使用的真实 Watch 事件流，并使结构可扩展到未来按 canonical resource 划分的 multi-Raft。

WatchCreate/Cancel/Progress 不修改复制状态，不应进入 Raft。Put/Delete 事件来自多个资源 State owner；multi-Raft 下不同资源可以独立 apply，事件到达 Watch 层的跨资源顺序没有业务意义。单个 Kubernetes watcher 只覆盖一个 canonical resource，但 namespace 与全 namespace Watch 的前缀可以重叠，因此一条事件可能同时匹配多个 watcher。

需要同时满足：

- 单 watch ID 的匹配事件 revision 严格递增、无重复、无丢失；
- revision 允许因其他资源写入而跳号；
- 不因某个资源或慢 watcher 阻塞其他资源与 Raft apply；
- WatchCreate 在历史回放与 live 切换间无竞态；
- 历史回放返回全部 Put/Delete 变化，而不是 Range 终态；
- Compact 越过 watcher cursor 时按 etcd 语义取消；
- Watch 注册表与 Tokio stream 通道不进入确定性 StateMachine。

详细讨论见 [WatchDispatcher 资源级有序分发讨论记录](../watch-dispatcher-discussion.md)。

## 决定

### 使用独立 OS WatchDispatcher

启动一个专用 OS 线程 `WatchDispatcher`，单线程拥有全部运行中 watcher 注册与路由状态。它处理：

- AppliedEvent；
- WatchCreate/Cancel/Progress 控制请求；
- canonical resource 与完整 KeyRange 过滤；
- per-resource revision 单调检查；
- watcher replay/live/catch-up 状态；
- watcher 有界通道的非阻塞投递；
- per-resource resolved revision 与 Progress 水位。

Dispatcher 不修改 State，不参与 Raft apply，不执行网络 I/O，不阻塞等待 watcher，不亲自执行大范围历史扫描。

### 只保证资源级与单 watcher 有序

不维护跨资源全局投递顺序。每个资源必须满足：

```text
resource event revision 严格递增，允许跳号
```

每个 watcher 只接收匹配自己的事件，因此它看到该资源事件流的有序子序列。不同资源/不同 watch ID 的响应允许交错。

不使用 revision 跳号判断丢事件；丢失由 channel 溢出、source/epoch 错误或显式恢复状态识别。

全局 revision 继续作为统一 ResourceVersion、历史下界、List→Watch fence 和 Compact 水位，但不要求 Dispatcher 等待全局连续 revision 后才能投递一个资源的事件。

### 按 resource 和 WatchIdentity 建索引

全局身份定义为：

```rust
struct WatchIdentity {
    stream_id: u64,
    watch_id: i64,
}
```

Dispatcher 先按 canonical resource 定位 `ResourceWatchers`，再按 WatchIdentity 管理 watcher，并用完整 OwnedKeyRange 匹配事件。

不使用 `(KeyRange, StartRevision)` 作为 Map key，因为相同订阅可以重复创建，Cancel 也必须按 stream 内 watch_id 精确作用。

### State owner 通过无界通道发送事件

State owner 的提交顺序固定为：

```text
修改 State并保存完整事件历史
→ ArcSwap 发布新状态
→ 向 WatchDispatcher 无界通道发送 AppliedEvent
→ 完成 proposal waiter
```

同一个 resource/epoch 只有一个有效 producer，该 producer 按 apply 顺序发送；不同资源消息可以交错。

入口使用无界通道，明确选择“不反压 apply、不在入口丢事件”优先于硬内存上限。AppliedEvent 中 key/value 使用 Bytes 共享句柄；Dispatcher 必须保持非阻塞热路径，并为排队长度、入队/出队、revision lag 和估算字节数提供可观测性。

无界通道不是持久化事实源。完整事件历史用于客户端重连、慢 watcher catch-up 和 Dispatcher 重启后的恢复。receiver 关闭/send 失败必须使 Watch 服务进入不可用状态并关闭现有 stream，不能静默丢事件。

### 每 watcher 使用独立有界通道

每个 watcher 持有有界 `WatchDelivery` sender。Dispatcher 只调用非阻塞 `try_send`：

- 成功：推进 delivered/next revision；
- Full：记录第一个未成功发送的 revision，转 `CatchingUp`，停止直接发送后续 live；
- Closed：删除 watcher。

该通道的背压只约束单 watcher 内存，不传播到 Dispatcher 或 Raft apply。一个慢 watcher 不得影响其他 watcher。

Catch-up 通过独立 worker 分批扫描事件历史；追赶到 resource resolved revision 后再转回 Live。cursor 已小于 compacted revision 时取消该 watcher。

### 用 per-resource resolved revision 建立 fence

每个资源维护：

```rust
struct ResourceFrontier {
    last_event_revision: i64,
    resolved_revision: i64,
}
```

`last_event_revision` 是最后一个事件；`resolved_revision=R` 表示该资源未来不会再出现 revision <= R 的事件。资源没有变化时，resolved revision 仍可推进。

WatchCreate 以当前 resolved revision 为 fence：

- `start_revision == 0`：从 `fence + 1` 开始；
- `0 < start_revision < compacted_revision`：返回 canceled + compact_revision；
- `compacted_revision <= start_revision <= fence`：历史回放 `[start_revision, fence]`；
- `start_revision > fence`：保持 Waiting，直到前沿到达。

watcher 在注册时先进入 Replaying/Waiting 状态，再启动历史读取；到达的 live 事件不得越过未完成回放直接投递。Progress 只能使用 resolved revision，并排在该 watcher 已成功入队的全部匹配事件之后。

当前单 State owner fake raft 中 current revision 可作为所有资源 resolved revision。未来 multi-Raft 必须由 timestamp/调度层为各 resource group 推进 resolved revision；最大已分配 timestamp 或最大已到达事件不能替代 resolved revision。

### 历史回放使用批量事件扫描

普通 Range 只表示一个 revision 的最终可见状态，不能恢复中间 Put/Delete。Backend 提供按资源、KeyRange 和 revision 区间的有界 `scan_events`：

```rust
fn scan_events(
    resource: &[u8],
    range: &OwnedKeyRange,
    start_revision: i64,
    end_revision: i64,
    limit: usize,
) -> EventBatch;
```

结果在单资源内按 revision 递增，允许跳号。Etcd/Prefix 通过 revision tree 顺序扫描，TripleMap 在资源内归并各 key 历史。回放 worker 每批重新检查 logical compacted revision；前态已压缩时取消或省略历史 prev_kv，遵循 etcd 行为。

### 资源迁移使用 epoch/fence

一个 canonical resource 任一时刻只能有一个有效事件 producer。未来资源从旧 Raft group 迁移到新 group 时，事件必须携带 resource epoch；Dispatcher 拒绝旧 epoch 迟到事件。迁移 fencing 在 multi-Raft ADR 中定义，不用全局 Watch 排序补救双 owner。

## 考虑的替代方案

### 按全局 revision 连续排序所有资源事件

优点：得到统一全局 emitted frontier，Progress 推导直接。

拒绝原因：跨资源顺序对单资源 Watch 无意义；一个 group 的迟到/故障会阻塞所有其他资源，放大 head-of-line blocking。per-resource resolved revision已经足够证明 watcher 安全水位。

### `Map<(KeyRange, StartRevision), Watcher>`

优点：订阅属性直接作为索引，实现直观。

拒绝原因：相同范围/start 的多个 watcher 会相互覆盖；StartRevision 会演进为 next revision，不是稳定身份；Cancel 无法按 watch_id 定位。

### StateMachine 直接向 watcher sender 发送

优点：apply 后立即分发，路径短。

拒绝原因：bounded send 会阻塞唯一 writer，try_send 会静默丢事件，unbounded per-watcher channel 会导致单客户端无界内存；还会把 Tokio/进程句柄带入确定性状态机。事件必须在 State 发布后交给独立 Dispatcher。

### State owner 到 Dispatcher 使用有界通道

优点：有明确内存上限。

拒绝原因：阻塞 send 会把 WatchDispatcher 吞吐传导到 Raft apply；try_send 又要求额外的入口丢失恢复协议。本 Stage 明确选择无界入口，并以专用非阻塞线程、轻量 Bytes 句柄和队列可观测性控制风险。

### 所有 watcher 共用一个有界输出队列

优点：通道数量少，stream 汇聚简单。

拒绝原因：一个慢 watcher/stream 可占满公共队列并阻塞其他 watcher。每 watcher 单独有界，隔离背压与 catch-up 状态。

### 普通 Range 用于历史回放

优点：复用已有接口。

拒绝原因：Range 只返回终态。Put(v1)→Put(v2)→Delete 会变成空结果，丢失全部事件过程。

## 后果

- WatchDispatcher 成为单线程 watcher 注册与分发中心，无注册表锁与跨资源排序缓存。
- 每个事件只扫描对应 resource 的 watcher，namespace/全资源重叠 Watch 可同时匹配。
- revision gap 是正常状态；`next_revision` 是历史扫描下界，不是期望精确序号。
- 无界入口解除 apply 反压，但引入明确的内存增长风险；必须在实现同阶段加入队列指标与异常策略。
- 每 watcher 有界通道隔离慢消费者，但需要 CatchingUp 状态、历史 replay worker 和恢复游标。
- Progress 依赖 per-resource resolved revision；multi-Raft 必须额外实现资源安全前沿推进。
- Dispatcher 崩溃时当前 watcher 不恢复；关闭 stream，依赖 client-go 按最后 ResourceVersion 重连并从事件历史追赶。
- OS 线程不能执行历史扫描或网络等待，否则会成为所有 Watch 的 head-of-line 瓶颈。

## 不变量

```text
每个 resource/epoch 只有一个有效事件 producer
同 resource AppliedEvent revision 严格递增但可跳号
单 watcher 成功投递的匹配事件 revision 严格递增
watcher cursor 仅在事件成功进入其有界 FIFO 后推进
progress revision <= resource resolved_revision
progress 前的全部匹配事件已经进入同一 watcher FIFO
0 < start_revision < compacted_revision 才返回 compacted cancel
```

## 关联

- [WatchDispatcher 资源级有序分发讨论记录](../watch-dispatcher-discussion.md)
- [Fake Raft Facade、Watch、Lease 与物理压缩设计](../../FACADE-STORAGE-SEMANTICS-DESIGN.md)
- [ADR-005：由唯一 State owner 串行执行异步批量物理压缩](./ADR-005-serialized-batched-compaction.md)
- Kubernetes v1.35.5 `NamespaceKeyRootFunc`：全资源与 namespace Watch 前缀可以重叠，但属于同一 canonical resource
- etcd v3.6.5 `watchStream`：按 WatchID 管理 watcher，Cancel 在 stream 内定位
