# Stage 003 实现计划：Fake Raft Facade、真实存储语义与 etcd 错误契约

**日期**：2026-09-04
**所属 Stage**：[003-fake-raft-facade](../STAGE.md)
**应然设计**：[FACADE-STORAGE-SEMANTICS-DESIGN.md](../FACADE-STORAGE-SEMANTICS-DESIGN.md)

## 总体顺序

```text
Phase 1  领域契约 + facade + KV Range/Txn
    │
    ▼
Phase 2  Compact：水位 + 三后端物理裁剪
    │        （压缩水位是 Watch 历史回放边界）
    ▼
Phase 3  Watch：apply 事件 + 历史回放 + 共享流
    │
    ▼
Phase 4  Lease：Grant + key 关联 + 到期撤销
```

每个 Phase 都是可编译、可测试、可单独提交的薄切片；不得在未验证的切片上继续叠加。

## Phase 1：领域契约、facade 与 KV

1. 在 `command/result.rs` 定义 `KeyValue`、`TxnResult`、`ApplyResult`、`AppliedEvent`；MVCC 改为单向依赖 command 的共享结果类型。
2. 定义 `RaftCommand::{Txn, Compact, LeaseGrant, LeaseRevoke}`，Range 不进入 proposal。
3. 新增 `RevisionError::{Compacted, FutureRev}` 和 `LeaseError::NotFound`；Service 映射为 etcd v3.6.5 相同 gRPC code 与消息。
4. 新增 `RaftFacade` trait 与 `FakeRaftFacade`：Mutex 内只同步 apply，不持锁 `.await`；ArcSwap 发布与 AppliedEvent broadcast 完成后 proposal 才返回。
5. `KvStore<R: RaftFacade>` 接通 Range/Txn；子集外顶层 Put/DeleteRange 返回 `UNIMPLEMENTED`，不 panic。
6. 验证：Txn 写后 Range 立即可见；compare 失败不推进 revision；FutureRev 返回 `OutOfRange` 与正确消息。

## Phase 2：物理压缩

1. `AppliedState` 增加 `compacted_revision`，与 state/revision 同 Arc 发布。
2. `MvccSnapshot::range`：`at_revision > current` → FutureRev；`0 < at_revision < compacted` → Compacted；等于 compacted revision 仍可读。
3. `MvccStateMachine::apply_compact`：`revision > current` → FutureRev；`revision <= compacted` → Compacted。
4. `Backend::compact` 三实现：每 key 保留 `<= compacted` 的最大 base revision 与所有新 revision；仅删除水位之前已由墓碑关闭且之后未重建的旧 generation，等于水位的墓碑保留给 Watch 回放；双树同步裁剪。
5. 接通 Compact RPC；物理裁剪同步完成后才返回。
6. 验证：latest 不变、等于水位可读、水位以下 Compacted、FutureRev、重复 Compact、tombstone/recreate 与三后端差分。

## Phase 3：Watch 事件流

1. 状态机 apply 对每个真实 keyspace change 产生 `AppliedEvent { kv, prev_kv }`；compare 失败和空删除不产生事件。
2. Backend 增加 `scan_events(range, start, end)`；Etcd 扫全局 revision tree，Prefix 扫单资源 tree，TripleMap 扫描归并；结果按 revision 升序。
3. facade 使用固定容量 broadcast 发送 AppliedEvent；每个 Watch gRPC stream 持有一个 receiver、本 stream 的 watcher map 和有界响应 mpsc。
4. `Lagged` 后按各 watcher 的 next_revision 从 MVCC 历史回放；仍可回放则无事件丢失，已压缩则只取消该 watcher。
5. Create：0 从 current+1 开始；future revision 等待；`0 < start < compacted` canceled；其余先回放再 live。Cancel/Progress 不终止共享流。
6. 验证：live、历史回放、future start、compacted cancel、prev_kv、多 watcher 隔离、lag-replay 与三后端事件序列一致。

## Phase 4：Lease 到期

1. 内部 `KeyValue` 增加 `lease_id`；三个后端完整历史记录保留 lease 信息。
2. AppliedState 增加确定性 LeaseState（lease→有序 keys、key→lease）；本地 deadline heap 归 facade 所有，不进入复制状态。
3. LeaseGrant：ID=0 由 facade 先分配具体 ID；apply 创建 lease，不推进 MVCC revision。
4. Put：未知/已到期 lease → LeaseNotFound；成功写才修改关联；覆盖/删除解除旧关联。
5. ticker 只负责提出 `LeaseRevoke`；apply 在一次独占过程中按 key 字典序逐 key 删除，每 key 推进一次 revision、产生一个 Watch 删除事件。
6. 测试注入时钟/显式到期点，不等待真实时间。
7. 验证：ID 分配、未知 lease、重关联、删除解绑、到期撤销、revision 与 Watch 事件顺序。

## 最终验证

- `cargo test -p server`
- `cargo fmt --all -- --check`
- `cargo clippy -p server --all-targets -- -D warnings`
- 真实 tonic 服务进程的端到端 smoke test：Txn/Range、Compact 错误、Watch live/replay、Lease 到期删除
- 错误 code 与消息文本逐字对齐 etcd v3.6.5
