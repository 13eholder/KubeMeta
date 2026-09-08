# KV 服务基础数据结构与项目布局

**日期**：2026-08-31
**状态**：设计已收敛，基础文件迁移已完成
**所属 Stage**：[002-project-skeleton-data-model](./STAGE.md)
**关联设计**：[KV-STATE-MACHINE-DESIGN.md](./KV-STATE-MACHINE-DESIGN.md)

## 1. 项目定位

- 本系统唯一服务的上层应用是 Kubernetes v1.35.5。
- 本系统的协议与行为对标 etcd v3.6.5。
- 实现范围以 Kubernetes v1.35.5 实际使用的 etcd API 子集为准，不以覆盖 etcd 全部通用能力为目标。

## 2. 当前目标

本 Stage 只建立清晰、可扩展的基础数据结构和项目布局：

- 定义 RPC、Raft 与 MVCC 之间的内部 Command 边界；
- 建立 tonic Service 适配层；
- 将内存 MVCC 实现收敛到独立模块；
- 隐藏 `State` 和 `KeyIndex`；
- 为唯一 Raft apply writer 和并发快照 reader 提供能力式接口；
- 保持 proto、Service、Command 和 MVCC 的依赖方向单一。

当前不实现：

- 完整 KV Service 行为；
- Lease、Watch、Maintenance Service 业务逻辑；
- 具体 Raft handle、proposal、ReadIndex 和 apply waiter；
- 持久化与快照恢复；
- 尚未进入当前 Kubernetes API 子集的通用 etcd 能力。

## 3. 当前文件布局

项目采用 Rust 的 `模块名.rs + 模块名/` 布局，不使用 `mod.rs`：

```text
server/src/
├── lib.rs
│
├── command.rs
├── command/
│   ├── kv.rs
│   └── result.rs
│
├── service.rs
├── service/
│   └── kv.rs
│
├── mvcc.rs
└── mvcc/
    ├── state.rs
    ├── key_index.rs
    ├── revision_value.rs
    ├── state_machine.rs
    ├── backend.rs
    └── backend/
        ├── etcd.rs
        ├── prefix.rs
        └── triple_map.rs
```

尚未实现的 Lease、Watch、Maintenance 不创建空业务模块。真正开始实现对应领域时，再追加：

```text
service/lease.rs
service/watch.rs
service/maintenance.rs
command/lease.rs
lease.rs + lease/
watch.rs + watch/
```

## 4. 文件职责

### 4.1 `lib.rs`

只声明顶层模块并导出真正需要的 crate API：

```rust
mod command;
mod mvcc;
mod service;
```

默认使用 `pub(crate)`；只有 server crate 的真实外部入口才使用 `pub`。

### 4.2 `command.rs + command/`

Command 是 RPC 与内部执行能力之间的领域契约；其中写 Command 也是未来 Raft log entry 的稳定载荷。

约束：

- 不依赖 proto 和 tonic；
- 不保留 proto oneof 或未知 enum 整数；
- 使用拥有所有权的内部类型；
- 不携带锁、ArcSwap 或 channel sender 等进程内句柄；
- 只表达本系统支持的 Kubernetes 请求子集；
- 相同命令在每个副本上产生相同结果。

KV 协议无关操作统一使用 `KvCommand`：

```rust
pub(crate) enum KvCommand {
    Range(RangeCommand),
    Txn(TxnCommand),
    Compact(CompactCommand),
}
```

`KvCommand` 是 Service 与内部能力之间的统一操作类型，不代表所有变体都写入 Raft log：Range 分派给 MVCC reader，Txn 和 Compact 才进入写入/压缩路径。Put 和 DeleteRange 在 proto 转换阶段收敛为单点事务命令；`TxnCommand.compare` 为必选字段，failure 只表达无操作或回读当前值。Delete 使用 `DeleteCommand { key }`，转换层拒绝 `range_end`、`prev_kv` 及其他非 key 参数。

Watch、Lease 和 Maintenance 按 Kubernetes 实际子集定义独立类型：

```rust
pub(crate) enum WatchCommand {
    Create(WatchCreateCommand),
    Cancel { watch_id: i64 },
    Progress,
}

pub(crate) enum LeaseCommand {
    Grant(LeaseGrantCommand),
}

pub(crate) enum MaintenanceCommand {
    Status,
}
```

### 4.3 `service.rs + service/`

每个 tonic service 对应 `service/` 下的一个入口文件。当前已有：

```text
service/
├── kv.rs
├── lease.rs
├── maintenance.rs
└── watch.rs
```

Service 层只负责：

1. proto 请求的协议级、无状态校验；
2. proto 类型转换为内部 Command 或 Query；
3. 调用 Raft facade 或 MVCC reader；
4. 内部结果转换为 proto response；
5. 内部错误映射为 `tonic::Status`。

Service 层不执行：

- compare 的状态判定；
- revision 推进；
- 直接修改 `State`；
- Watch 历史管理；
- Lease 状态管理；
- Raft apply。

### 4.4 `mvcc.rs + mvcc/`

`mvcc/state.rs`、`mvcc/key_index.rs`、`mvcc/revision_value.rs` 和 `mvcc/backend*.rs` 是私有实现；`mvcc/state_machine.rs` 承载对外能力：

```rust
// mvcc.rs
mod backend;
mod key_index;
mod revision_value;
mod state;
mod state_machine;

pub(crate) use state_machine::{MvccReader, MvccSnapshot, MvccStateMachine};
```

`TxnResult` 等跨层结果类型已迁至 `command/result.rs`，不由 `mvcc.rs` 导出。

外部模块不能直接获取：

- `State`；
- `KeyIndex`；
- `&mut State`；
- 内部 generation/revision map。

MVCC 对外暴露能力，而不是裸数据结构：

```rust
pub(crate) struct MvccStateMachine {
    // 唯一 Raft apply writer
}

#[derive(Clone)]
pub(crate) struct MvccReader {
    // 并发 reader
}

pub(crate) struct MvccSnapshot {
    // 不可变的已应用点时间快照
}
```

权限边界：

```text
Raft apply loop ──独占──> MvccStateMachine
RPC handlers    ──共享──> MvccReader
单次读请求      ──持有──> MvccSnapshot
```

`MvccStateMachine` 只通过 `apply` 修改状态，不提供 `state_mut()`。`MvccSnapshot` 只提供 range 等查询方法以及 applied index、revision 等一致性元数据，不暴露内部 `&State`。

## 5. MVCC 事务与 revision

本系统支持的 Kubernetes MVCC 写事务满足：

> 每个写事务最多产生一个 keyspace change。

支持的操作：

```text
单点 Put
单点 Delete
compare 一个 key
├── success：一次 Put 或 Delete
└── failure：一次单点 Range
```

不支持的操作必须在 proto 转换阶段拒绝：

- 多 success/failure operation；
- 嵌套事务；
- 范围删除；
- 一个事务修改多个 key。

因此内部 revision 使用 `i64`：

```rust
rev_value: imbl::OrdMap<i64, Value>
```

并保持：

```text
一个 revision
↕
一个 keyspace change
↕
一个历史 Value
```

成功的单点 Put/Delete 推进 revision；Range、只读失败分支和未实际删除 key 的 Delete 不推进 revision。

## 6. Lease 最新结论

etcd v3.6.5 的 lessor 会保存 lease 关联的 key。撤销时，它创建一个删除事务，按确定顺序逐 key 调用单点 `DeleteRange`，最后统一结束事务。单点调用本身不决定 revision 表示；决定因素是一次 MVCC transaction 包含多少个 keyspace change。

KubeMeta 当前只需要支持 Kubernetes v1.35.5 使用的 `LeaseGrant`：

- LeaseGrant 创建 lease 状态；
- LeaseGrant 不修改 MVCC keyspace；
- LeaseGrant 不推进 MVCC revision；
- 当前 Lease 支持范围不会破坏“一个写事务最多一个 keyspace change”的数据模型不变量；
- 当前内部 revision 继续统一使用 `i64`。

Lease 到期、撤销和多 key 关联不属于本 Stage 的实现范围，不在当前数据模型中预设额外结构。

## 7. ArcSwap 快照边界

当前发布对象包含状态和 revision；applied index 与 proposal/read waiter 的关联随 Raft 接入再设计：

```rust
#[derive(Clone)]
struct AppliedState {
    state: State,
    revision: i64,
}
```

`MvccStateMachine` 独占可变状态并持有发布点；`MvccReader` 只持有相同 ArcSwap 发布点。

apply 顺序固定为：

```text
执行写事务
→ 完整修改 writer 私有状态并推进 revision
→ 仅在 keyspace 变化时 ArcSwap::store(Arc<AppliedState>)
```

compare 失败和空删除不产生 keyspace change，快照内容不变，不重新发布。接入 Raft 后，发布对象需要扩展 applied index，且每次 apply（包括无 keyspace change 的 apply）都必须推进 applied index、先发布快照再通知 waiter——不能先通知 waiter 再发布快照。详见 [KV-STATE-MACHINE-DESIGN.md](./KV-STATE-MACHINE-DESIGN.md)。

## 8. 模块依赖方向

```text
service
├── command
├── Raft facade
└── mvcc::MvccReader

Raft apply
├── command
└── mvcc::MvccStateMachine

mvcc
└── command

command
└── bytes 等基础类型
```

禁止：

```text
command → proto/tonic
mvcc → proto/tonic
mvcc → 具体 Raft 库
command → mvcc 内部 State
state/key_index → service
```

## 9. 当前实现状态

已完成：

- 创建 `command.rs + command/`；
- 创建 `service.rs + service/`；
- 创建 `mvcc.rs + mvcc/`；
- 将原 `kv_service.rs` 迁移为 `service/kv.rs`；
- 将原 `state.rs` 中的 State 和 KeyIndex 拆分到 `mvcc/`；
- 已创建 KV、Watch、Lease、Maintenance Service trait 骨架；
- 已定义 Kubernetes 使用的 KV、Watch、Lease、Maintenance Command/Query 子集；
- 已将 proto 校验和内部类型转换收敛到 Service；
- Command 模块不依赖 proto/tonic；
- 迁移和 Command 转换后 server crate 测试通过；
- 已实现 `MvccStateMachine`、`MvccReader` 和 `MvccSnapshot`（`mvcc/state_machine.rs`），引入 ArcSwap 发布边界；
- compare、success/failure 分支选择、revision 分配和状态修改已收敛到 `MvccStateMachine::apply_txn`；仅在 keyspace 变化时发布新快照。

待完成：

- 定义顶层 `RaftCommand`（随 Raft 接口接入）；
- 将 `apply_txn` 接入真实 Raft apply loop 与 proposal waiter。

## 10. 最终结论

- 本系统只服务 Kubernetes v1.35.5，对标 etcd v3.6.5；
- 采用 `模块名.rs + 模块名/`，不使用 `mod.rs`；
- Service 是 tonic/proto 适配层；
- Command 是 Service 与内部执行能力之间的协议无关操作契约；只有写操作进入 replicated log；
- MVCC 是确定性内存状态机；
- `State` 和 `KeyIndex` 完全隐藏在 `mvcc/`；
- MVCC 对外暴露状态机、reader 和 snapshot 能力；
- 唯一 Raft apply writer 修改状态，RPC 通过 ArcSwap 快照并发读取；
- 当前受支持的事务只修改一个 key，revision 使用 `i64`；
- 当前 Lease 支持限定为 LeaseGrant，不影响 MVCC revision 模型。
