# WatchDispatcher 资源级有序分发讨论记录

**日期**：2026-09-04
**状态**：已收敛
**所属 Stage**：[003-fake-raft-facade](../STAGE.md)
**关联设计**：[FACADE-STORAGE-SEMANTICS-DESIGN.md](../FACADE-STORAGE-SEMANTICS-DESIGN.md)

## 1. 原始提案

- WatchCreate/Cancel/Progress 不走 Raft；
- Watcher 按 key range 和 start revision 注册，持有 WatchEvent Sender；
- 非最新 start revision 通过不走 Raft 的历史搜索返回；
- 单 writer 顺序修改，因此不需要额外排序；
- StateMachine 完成 Put/Delete 后把事件发给 Watch 模块；
- 为 multi-Raft 引入单独 OS 线程，由该线程定序、过滤并选择目标 watcher；
- State owner 到 WatchDispatcher 使用无界通道，避免 Watch 反压 apply；
- 单 watcher 使用有界通道，限制慢消费者占用并形成背压。

## 2. Watch 需要的顺序边界

最终确认 Watch 只要求：

```text
单个 watch_id 的匹配事件 revision 严格递增
允许 revision 跳号
不要求不同资源或不同 watch_id 之间按全局 revision 投递
```

例如 Pods watcher 收到 100、105、109 是合法序列，中间 revision 可以属于其他资源。跨资源事件比较对 Kubernetes 单资源 Watch 没有业务含义。

因此 WatchDispatcher 不等待全局 revision 连续前缀，不维护 `next_global_revision` 或跨资源 reorder buffer。严格全局排序会让一个慢/异常 Raft group 阻塞所有其他资源 Watch，没有必要。

全局 revision 仍用于统一 ResourceVersion、List→Watch fence、历史下界与 Compact 水位，但不用于强制跨资源实时投递顺序。

## 3. Kubernetes 范围与资源边界

Kubernetes 的不同资源 Watch 不跨 canonical resource。一个 watcher 只由一个资源 owner/group 提供事件。

同一资源的前缀可以重叠：

```text
/registry/pods/          // 全 namespace Pods
/registry/pods/default/  // default namespace Pods
```

重叠只要求一条事件可路由给多个 watcher，不要求跨资源排序。Dispatcher 先按 canonical resource 选 watcher 集合，再按完整 KeyRange 过滤。

资源迁移到新 Raft group 时必须有 resource epoch/fence；旧、新 owner 不得同时发送有效事件。该问题属于 multi-Raft 迁移协议，不能靠全局 Watch 排序掩盖。

## 4. Watcher 身份与注册表

`(KeyRange, StartRevision)` 不是 watcher 身份：多个客户端可以创建完全相同的订阅，Map 会覆盖；Cancel 也以 watch_id 为参数。

WatchDispatcher 使用：

```rust
struct WatchIdentity {
    stream_id: u64,
    watch_id: i64,
}

struct ResourceWatchers {
    last_event_revision: i64,
    resolved_revision: i64,
    watchers: HashMap<WatchIdentity, Watcher>,
}
```

每个共享 gRPC stream 在自身作用域内分配/校验 watch_id；全局 Dispatcher 用 `(stream_id, watch_id)` 区分不同 stream 的同值 ID。

Watcher 记录：

```rust
struct Watcher {
    range: OwnedKeyRange,
    next_revision: i64,       // 历史扫描下界，不要求下一事件恰好等于它
    delivered_revision: i64,  // 已成功进入 watcher FIFO 的最后事件
    progress_notify: bool,
    prev_kv: bool,
    state: WatcherState,
    sender: BoundedSender<WatchDelivery>,
}
```

## 5. 独立 OS WatchDispatcher

WatchDispatcher 是专用 OS 线程，单线程拥有 watcher map，不需要给注册表加锁。它负责：

- 接收 State owner 的 AppliedEvent；
- 按 resource 与 KeyRange 过滤；
- 校验每个资源事件 revision 单调；
- 管理 Create/Cancel/Progress；
- 对 watcher 有界 sender 做非阻塞投递；
- 在慢 watcher 溢出时切换 CatchingUp；
- 维护 per-resource resolved revision。

它不执行：

- Raft apply 或状态修改；
- 网络 I/O；
- 阻塞等待单 watcher channel；
- 大范围历史扫描；
- 跨资源全局排序。

## 6. State owner 到 Dispatcher 的无界通道

每个资源 State owner 在成功 keyspace change 后执行：

```text
修改 State / 保存完整历史事件
→ ArcSwap 发布新状态
→ 向 WatchDispatcher 无界通道发送 AppliedEvent
→ 完成 proposal waiter
```

同一 resource/epoch 只有一个 producer，producer 必须按 apply 顺序发送。不同资源 producer 的消息允许任意交错。

无界入口是本轮明确接受的权衡：

- 优点：WatchDispatcher 暂时落后时不阻塞 Raft apply，也不在入口丢事件；
- 风险：Dispatcher 持续吞吐低于写入吞吐时队列内存无界增长。

约束：

1. AppliedEvent 只复制 `Bytes` 句柄，不复制底层 key/value；
2. Dispatcher 线程不做阻塞/历史扫描/网络发送，保持稳定消费；
3. 必须暴露入口排队长度、累计入队/出队、最大等待 revision 差和队列估算字节数；
4. 队列持续增长属于服务健康故障，需触发告警/拒绝新 watcher，而不是静默耗尽内存；
5. 完整事件历史仍是断线重连和线程重启的恢复来源，无界通道不是持久化事实源。

如果 Dispatcher receiver 关闭，State owner 的 send 失败必须被观测；不能继续宣称 Watch 正常。写入是否继续由后续运行策略决定，但所有活跃 Watch stream 必须失败并让客户端按 ResourceVersion 重连。

## 7. 每 watcher 有界通道与背压

每个 watcher 拥有独立有界通道。Dispatcher 只能 `try_send`，不能阻塞：

```text
Ok
→ 更新 delivered_revision/next_revision

Full
→ 保留第一个未成功发送 revision
→ watcher 转为 CatchingUp
→ 停止向该 watcher 直接投递后续 live 事件

Closed
→ 从注册表删除 watcher
```

这里“背压”作用于单 watcher：限制该 watcher 的排队内存，并把慢消费者从 live 模式切换到历史追赶；它不向 WatchDispatcher 或 Raft apply 传播阻塞。

一个 watcher 满不能阻塞同资源其他 watcher，也不能阻塞其他 stream。Catch-up worker 分批读取事件历史，追赶到该资源新的 resolved revision 后再转回 Live；如果 cursor 已落到 compacted revision 以下，则返回 canceled + compact_revision。

## 8. Live 事件顺序

Dispatcher 对每个资源维护 `last_event_revision`。收到事件：

```text
event.revision > last_event_revision  // 合法，允许跳号
```

`event.revision == last_event_revision` 只允许同一事件的幂等重复通知；不同 payload 的同 revision 必须 fail closed。更小 revision 表示 resource epoch、owner fencing 或 source 顺序错误，不能静默排序或丢弃。

因为单 resource producer 已按 apply 顺序发送，所以 live 路径无需排序。TripleMap 等 Backend 的 key-order 布局只影响历史扫描，不影响 live。

## 9. 历史回放不是普通 Range

普通 Range 返回某 revision 下的最终可见状态，无法恢复中间 Put/Delete 序列。Watch 回放必须调用按 revision 扫描的事件接口，并分批返回：

```rust
fn scan_events(
    resource: &[u8],
    range: &OwnedKeyRange,
    start_revision: i64,
    end_revision: i64,
    limit: usize,
) -> EventBatch;
```

结果在该资源内按 revision 递增，允许跳号。Etcd/Prefix revision tree 可直接顺序扫描；TripleMap 必须在资源内归并 key 历史，不能按 key 顺序直接返回。

## 10. Create 的 replay/live fence

Dispatcher 使用目标资源的 `resolved_revision` 作为 fence：

```text
start=0
→ next_revision = fence + 1

0 < start < compacted_revision
→ canceled + compact_revision

compacted_revision <= start <= fence
→ Replaying(start..fence)

start > fence
→ 等待资源 resolved revision 到达 start
```

注册时先把 watcher 放入 Replaying/Waiting 状态，再启动历史回放。此后到达的 live 事件不会越过回放直接发送；追赶完成后按 `next_revision` 去重并转 Live。

`resolved_revision=R` 表示该资源未来不会再出现 revision <= R 的事件。它不同于最后事件 revision：资源可能很久没有变化，但 resolved revision 可以继续推进。Progress/Bookmark 只能使用 resolved revision，并且必须排在该 watcher 所有匹配事件之后。

当前单 State owner fake raft 中 current revision 可作为所有资源 resolved revision；未来 multi-Raft 需要由全局 timestamp/调度层向各 resource group 推进 resolved revision。

## 11. Compact 与恢复

逻辑 Compact 推进时，Dispatcher/回放任务检查 watcher cursor：

- `next_revision < compacted_revision`：取消该 watcher；
- `next_revision >= compacted_revision`：继续；
- 等于 compacted revision 仍可回放。

历史回放按批次重新读取当前逻辑水位，不依赖“物理删除尚未完成”的时间窗口。

WatchDispatcher 是进程内运行状态，崩溃后不恢复 watcher map；所有旧 stream 失败，client-go 根据最后 ResourceVersion 重连。重启后的 Dispatcher 从资源事件历史和 resolved frontier 恢复服务。

## 12. 最终结论

采用：

```text
Resource State owners
    └── 无界事件通道（per-resource 有序，跨资源可交错）
             │
             ▼
    WatchDispatcher OS thread
      ├── 按 resource/range 过滤
      ├── 每 watcher revision 单调
      ├── 管理 replay/live/catch-up
      └── 非阻塞 try_send
             │
             ▼
      每 watcher 有界通道
             │
             ▼
        tonic Watch stream
```

不采用：跨资源全局事件排序、以 revision 跳号判断丢事件、`Map<(KeyRange,StartRevision),Watcher>`、StateMachine 直接持有 watcher sender、普通 Range 充当事件回放。
