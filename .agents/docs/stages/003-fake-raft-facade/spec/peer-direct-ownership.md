# 规格：Peer 直接持有状态机

**日期**：2026-09-07
**状态**：已批准
**所属 Stage**：[003-fake-raft-facade](../STAGE.md)
**ADR**：[ADR-012](../docs/adr/ADR-012-peer-direct-state-ownership.md)

## 目标

让 `Peer` 结构体直接成为 `MvccStateMachine` 的 owner：无 owner task、无队列、无背压、无退出遥测。对外可观察行为（gRPC 契约、错误码与消息、revision 语义）完全不变，仅内部结构与并发表达方式简化。

## 结构

```rust
pub(crate) struct Peer {
    state: Mutex<Option<MvccStateMachine>>,
    reader: MvccReader,
}
```

- `Peer::new()`：`MvccStateMachine::new()` 产出状态机与 reader，状态机放入 `Mutex::new(Some(..))`；
- 不新增依赖，不引入 tokio 原语。

## 接口

全部同步方法：

- `txn(&self, command: TxnCommand) -> Result<TxnOutcome, PeerError>`：lock → `as_mut().ok_or(Unavailable)?` → `apply_txn`；
- `range(&self, command: RangeCommand) -> Result<RangeOutcome, PeerError>`：accepting 检查 → reader 快照 → FutureRev 判定 → 读取。行为与现状一致，删除原读后复查；
- `begin_shutdown(&self)`：take（锁中毒时同样收尾，保证幂等关闭）；
- `shutdown(&self) -> Result<(), PeerError>`：lock（等待在途 txn 释放，即 drain）→ take。锁中毒返回 `Err(Unavailable)`。

`PeerError` 变体不变：`Unavailable`（已关闭或锁中毒）、`FutureRevision`（消息逐字保持 etcd 文本）。

## 生命周期语义

- **drain**：shutdown 的 `lock()` 与在途 txn 的 `lock()` 互斥——持锁的 txn 完成后 shutdown 才拿到锁执行 take；
- **拒绝**：take 之后所有 txn/range 返回 `Unavailable`；
- **fail-closed**：持锁线程 panic → 锁中毒 → 后续 txn/range/shutdown 均返回 `Unavailable`，无 panic 传播；
- **无队列序**：并发 txn 的执行顺序为锁竞争序；互斥、revision 唯一且递增不变。

## 波及文件

| 文件 | 变更 |
|---|---|
| `server/src/peer.rs` | 重写：删除 `run_owner`、mpsc/oneshot/watch、`OwnerExit`、`OwnerAvailabilityGuard`、原子标志、observer task、`PeerRequest`、`Pause`、`AbortHandle`、`REQUEST_QUEUE_CAPACITY`；测试重写 |
| `server/src/router.rs` | `txn`/`shutdown` 去 async |
| `server/src/service/kv.rs` | `router.txn(command).await` → 同步调用；测试中 `router.shutdown().await` 同步化 |
| `server/src/server.rs` | `router.shutdown().await` 同步化；`ServeShutdownGuard` 保留；测试调用点同步化 |

`lib.rs`、command/mvcc 层零改动。`KvStore` handler 仍为 async fn（tonic 要求），内部直接同步调用。

## 测试

重写为纯同步测试（std::thread，无 tokio 依赖）：

1. `test_peer_concurrent_writes`：16 线程并发 txn，revision 唯一且为正，全部写入可见，shutdown Ok；
2. `test_peer_shutdown_unavailable`：txn 成功 → shutdown → txn/range 均 `Unavailable`；
3. `test_peer_shutdown_drains`：测试持锁模拟在途 txn，另一线程 shutdown 阻塞等锁；释放后 shutdown Ok 且新请求被拒；
4. `test_peer_owner_failure`：子线程持锁 panic 毒化锁 → range/txn/shutdown 全部 `Unavailable`。

原 `test_peer_shutdown_cancellation`（双 shutdown + drop 取消）删除：同步 shutdown 无取消窗口，语义不存在。

## 边界

- 始终：对外 gRPC 行为与错误契约不变；锁内无 await；`PeerError` 消息逐字保持。
- 先询问：修改 Peer 公开错误变体、改变 drain 语义、引入任何通道或 task。
- 永远不：为对齐 Raft 形状预建间接层；在锁内执行阻塞或异步操作。

## 成功标准

1. peer.rs 无 spawn、无 tokio::sync 导入、无 `#[cfg(test)]` 生产字段；
2. Router/Service/Server 调用点全部同步化，编译无未使用警告；
3. 4 项新 peer 测试 + 全量 server 测试 + TCP 集成通过；
4. fmt check、clippy `-D warnings` 通过；
5. 工作区保持未提交，待用户审阅。

## 命令

```bash
cargo test -p server peer
cargo test -p server
cargo test -p server --test server
cargo fmt --all -- --check
cargo clippy -p server --all-targets -- -D warnings
```
