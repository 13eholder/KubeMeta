# ADR-012：Peer 直接持有并同步驱动 MVCC 状态机

## 状态

已接受，待实现。

## 日期

2026-09-07

## 上下文

当前 `Peer` 通过 spawn 一个 owner task 行使对 `MvccStateMachine` 的独占所有权：Txn 经有界 mpsc 队列送达，oneshot 返回结果，observer task + `OwnerExit` watch channel 汇报退出，`AtomicBool` + Drop guard 提供 owner 存活标志，`#[cfg(test)]` 的 Pause 变体与 AbortHandle 嵌在生产结构体。合计约 200 行，其中退出遥测存在三重冗余（原子标志、observer watch、owner_stopped watch 表达同一事实）。

为该机制辩护的三个论证——断连不吞已提交写（对标 etcd propose 语义）、预先固定 Raft 接口形状、为 Watch/Compact 提供唯一串行点——经评审裁定不成立或不足以支撑复杂度：

- etcd 对齐范围以 Kubernetes v1.35.5 实际使用的错误契约为准，断连时在途写的命运不在本阶段契约内；
- 接口形状预对齐属于为未到来的约束预付成本，与 ADR-008"无真实 Raft 约束时不预建占位抽象"的精神冲突；
- Watch/Compact 的串行点需求届时可在同步临界区内满足，不需要常驻 task。

## 决定

- `Peer` 结构体直接持有 `Mutex<Option<MvccStateMachine>>` 与 `MvccReader`，不再 spawn 任何 task；
- `txn`、`range`、`begin_shutdown`、`shutdown` 全部为同步方法：txn 在锁内直接调用 `apply_txn`；
- 退出机制只有两条：主动关闭 = `Option::take`（shutdown 等锁后 take，在途 txn 因互斥先完成）；owner panic = 锁中毒（fail-closed，`lock()` 返回 Err → `Unavailable`）；
- 不引入队列与背压：写路径就是一次锁竞争，FIFO 顺序不再保证（互斥与 revision 唯一性不变）；
- `Router::txn`/`Router::shutdown` 随之去 async，`KvStore` handler 与 `Server::serve` 的调用点同步化。

## 考虑的替代方案

### owner task + 单一真值源简化（上一轮提案）

- 优点：保留 spawn + mpsc + oneshot 骨架，删除全部冗余遥测；
- 缺点：骨架本身仍是唯一理由为"形式对齐 Raft"的间接层；
- 拒绝原因：被用户裁定为典型的过度设计，形式对齐不是需求。

### 维持现状（owner task + 完整遥测）

- 优点：断连时在途写仍被 apply，最接近 etcd propose-后-必-提交；
- 缺点：约 200 行、三套退出真值源、4 处 `#[cfg(test)]` 嵌入生产结构体；
- 拒绝原因：单进程无外部依赖的 fake facade 不需要断连提交语义与共享 join 语义。

### 无锁多写者（ArcSwap CAS）

- 优点：读路径零开销；
- 缺点：失去单写者结构保证，状态机 API 需重写为 CAS 循环；
- 拒绝原因：以更大的复杂度换取本阶段不存在的性能需求。

## 后果

- 客户端断连时在途 Txn 可能被取消（tonic drop handler future），写入不发生——与 etcd 的已知偏差，fake facade 阶段接受；接入真实 Raft 时随接口重写一并解决；
- 并发写入从 FIFO 队列序变为锁竞争序：互斥、revision 唯一且递增不变，单次 apply 的原子性由锁保证；
- 净删约 150 行：`run_owner`、mpsc/oneshot/watch、`OwnerExit`、`OwnerAvailabilityGuard`、原子标志、observer task、`PeerRequest::Pause`、`AbortHandle`、`REQUEST_QUEUE_CAPACITY` 全部移除；
- panic fail-closed 由锁中毒天然表达，无需任何自建遥测；
- 未来真实 Raft 接入时 Peer 接口届时重新设计，本 ADR 不承诺当前形状延续到 multi-Raft；
- Watch/Compact 落地时，apply 后动作（事件发送、物理裁剪）在同步临界区内完成，锁内不得出现 await 点。

## 关联

- [Stage 003](../../STAGE.md)
- [ADR-008](./ADR-008-minimal-server-router-peer-facade.md)
- [Peer 直接持有规格](../../spec/peer-direct-ownership.md)
