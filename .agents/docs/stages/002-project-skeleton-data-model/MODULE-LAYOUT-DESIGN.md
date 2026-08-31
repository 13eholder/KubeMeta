# KV 服务基础数据结构与项目布局讨论记录

**日期**：2026-08-31
**状态**：设计已收敛，待重构实现
**所属 Stage**：[002-project-skeleton-data-model](./STAGE.md)
**关联设计**：[KV-STATE-MACHINE-DESIGN.md](./KV-STATE-MACHINE-DESIGN.md)

## 1. 当前目标

本阶段只建立清晰、可扩展的基础数据结构和项目布局，为后续接入 Raft、Watch、Lease 和 Maintenance Service 保留正确边界。

当前重点：

- 定义 RPC、Raft 与 MVCC 之间的内部命令；
- 建立 tonic service 适配层；
- 将内存 MVCC 实现收敛到独立模块；
- 隐藏 `State` 和 `KeyIndex` 实现；
- 对外暴露受约束的状态机写能力和不可变快照读能力；
- 保持模块依赖单向，避免 proto、tonic 和具体 Raft 实现侵入 MVCC。

当前不做：

- Lease 到期、多 key 删除和内部 `(main, sub)` revision；
- Watch session、事件回放和慢消费者处理；
- Maintenance 各 RPC 的具体实现；
- 具体 Raft handle、proposal result 和 ReadIndex API；
- 为尚未实现的领域创建空模块或占位类型。

Lease 的多 key 到期删除可能要求扩展内部 revision 表示，但该问题推迟到真正实现 Lease 绑定和到期语义时处理，不阻塞当前重构。

## 2. 模块职责

### 2.1 Service：协议适配层

Service 层负责：

1. proto 请求的协议级、无状态校验；
2. proto 类型转换为内部 `Command` 或查询类型；
3. 调用 Raft facade、MVCC reader 或其他领域服务；
4. 将内部结果转换为 proto response；
5. 将内部错误映射为 `tonic::Status`。

Service 层不负责：

- compare 的状态判定；
- revision 分配；
- 直接调用 `State::put` 或 `State::delete`；
- Watch 历史存储；
- Lease 定时器和租约表；
- Maintenance 的 hash、snapshot 或 Raft 控制实现。

### 2.2 Command：内部领域契约

Command 不是 proto 胶水类型，而是 RPC、Raft 和状态机之间的内部领域契约。它将来会成为 Raft log entry 的稳定载荷。

Command 必须：

- 不依赖 proto 和 tonic；
- 不保留 proto oneof 或未知 enum 整数；
- 使用拥有所有权的内部类型；
- 排除当前服务不支持的非法组合；
- 能被稳定序列化和确定性 apply；
- 不携带 `ArcSwap`、锁、channel sender 等进程内句柄。

真正的 proto 胶水位于 service 转换代码中，例如 `TryFrom<TxnRequest> for TxnCommand`。

### 2.3 MVCC：确定性内存状态机

MVCC 负责：

- key/version/revision 数据模型；
- compare；
- put/delete/range；
- transaction success/failure 分支选择；
- compaction；
- 生成状态机 apply 结果；
- 完整 apply 后发布不可变状态快照。

MVCC 不依赖：

- proto；
- tonic；
- 具体 Raft 库；
- RPC stream；
- gRPC 状态码。

## 3. 推荐项目布局

当前采用以下基础布局：

```text
server/src/
├── lib.rs
│
├── command/
│   ├── mod.rs
│   ├── kv.rs
│   └── result.rs
│
├── service/
│   ├── mod.rs
│   ├── kv.rs
│   ├── lease.rs
│   ├── watch.rs
│   └── maintenance.rs
│
└── mvcc/
    ├── mod.rs
    ├── state.rs
    └── key_index.rs
```

约束：

- 当前只实现实际需要的 `command/kv.rs`、`service/kv.rs` 和 `mvcc`；
- Lease、Watch、Maintenance 尚未实现时，不创建空业务模块；
- service 入口文件可以先存在为 trait 骨架，但不能包含伪实现或虚假的成功响应；
- 当单个文件明显膨胀后再按职责拆分，不提前创建无内容的 `machine.rs`、`snapshot.rs` 等文件。

如果当前 Command 类型数量仍然很少，也可以暂时保留 `server/src/command.rs`。一旦加入第二个 replicated command 领域，应迁移为 `command/` 目录。考虑到已经明确计划接入 Lease，最终推荐直接采用 `command/` 模块。

## 4. Command 命名和分层

顶层 replicated command 使用 `RaftCommand`：

```rust
pub(crate) enum RaftCommand {
    Kv(KvCommand),
    // 真正实现 Lease replicated state 后再增加：
    // Lease(LeaseCommand),
}
```

KV 子域命令：

```rust
pub(crate) enum KvCommand {
    Txn(TxnCommand),
    Compact(CompactCommand),
}
```

Put 和 DeleteRange 在 RPC 转换阶段收敛为事务命令，不需要独立顶层 Raft command：

```text
PutRequest         ─┐
DeleteRangeRequest ─┼─→ KvCommand::Txn
TxnRequest         ─┘
```

Range 是查询，不进入 Raft log：

```rust
pub(crate) struct RangeQuery {
    pub(crate) key: Bytes,
    pub(crate) range_end: Bytes,
    pub(crate) revision: i64,
    pub(crate) limit: i64,
    pub(crate) count_only: bool,
    pub(crate) keys_only: bool,
}
```

Watch create/cancel/progress 是连接级控制消息，不属于 `RaftCommand`。Maintenance 的 Status、Hash、Snapshot、MoveLeader 等也不能整体映射为一个 replicated command；应在实现相应 RPC 时逐项判断其属于本地查询、Raft 控制还是 replicated state。

## 5. MVCC 对外暴露能力而非裸状态

`state.rs` 和 `key_index.rs` 必须保持 `mvcc` 私有实现：

```rust
// mvcc/mod.rs
mod key_index;
mod state;
```

不应写成：

```rust
pub(crate) mod key_index;
pub(crate) mod state;
```

外部模块不能直接获得：

- `State`；
- `KeyIndex`；
- `&mut State`；
- 内部 generation/revision map。

MVCC 对外提供三个受约束类型：

```rust
pub(crate) struct MvccStateMachine {
    // 唯一 Raft apply writer
}

#[derive(Clone)]
pub(crate) struct MvccReader {
    // 可复制给并发 RPC reader
}

pub(crate) struct MvccSnapshot {
    // 一个不可变的已应用点时间快照
}
```

权限边界：

```text
Raft apply loop  ──独占──> MvccStateMachine
RPC handlers     ──共享──> MvccReader
单次读请求       ──持有──> MvccSnapshot
```

`MvccStateMachine` 只通过 `apply` 修改状态：

```rust
impl MvccStateMachine {
    pub(crate) fn apply(
        &mut self,
        index: u64,
        command: RaftCommand,
    ) -> Result<ApplyResult, ApplyError>;
}
```

不暴露：

```rust
pub(crate) fn state_mut(&mut self) -> &mut State;
```

`MvccSnapshot` 只暴露查询能力和一致性元数据：

```rust
impl MvccSnapshot {
    pub(crate) fn applied_index(&self) -> u64;
    pub(crate) fn revision(&self) -> i64;
    pub(crate) fn range(&self, query: RangeQuery) -> RangeResult;
}
```

不暴露内部 `&State`，避免上层依赖 MVCC 数据布局。

## 6. ArcSwap 快照边界

完整发布对象包含状态、revision 和 applied index：

```rust
#[derive(Clone)]
struct AppliedState {
    state: State,
    applied_index: u64,
    revision: i64,
}
```

`MvccStateMachine` 独占可变状态，并持有发布点：

```rust
pub(crate) struct MvccStateMachine {
    current: AppliedState,
    published: Arc<ArcSwap<AppliedState>>,
}
```

`MvccReader` 只持有相同发布点：

```rust
#[derive(Clone)]
pub(crate) struct MvccReader {
    published: Arc<ArcSwap<AppliedState>>,
}
```

apply 的固定顺序：

```text
执行 committed command
→ 完整修改 writer 私有状态
→ 更新 applied_index/revision
→ ArcSwap::store(Arc<AppliedState>)
→ 通知 applied/proposal waiter
```

不能先通知 waiter 再发布快照。

## 7. Service 文件组织

每个生成的 tonic service 对应一个入口文件：

```text
service/kv.rs
service/lease.rs
service/watch.rs
service/maintenance.rs
```

这些文件只实现生成的 trait 和协议适配。领域实现应位于相应模块，而不是堆积到 service 文件中。

例如未来实现 Watch 时：

```text
service/watch.rs     # tonic 双向流适配
watch/hub.rs         # watcher 注册和实时事件分发
watch/history.rs     # 如不由 mvcc event history 提供，则放领域实现
```

未来实现 Lease 时：

```text
service/lease.rs     # proto 转换和调用编排
lease/state.rs       # lease 状态
lease/expiration.rs  # 到期调度
```

当前不为这些未来模块创建空文件。

## 8. 模块依赖方向

推荐依赖关系：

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

该方向避免循环依赖，并允许分别测试协议转换和状态机语义。

## 9. 可见性策略

除真正需要作为 server crate 外部 API 的类型外，默认使用 `pub(crate)`：

```rust
mod command;
mod mvcc;
mod service;

pub use service::KvService;
```

不要直接公开整个内部模块：

```rust
// 非必要不采用
pub mod command;
pub mod mvcc;
```

如果未来 scheduler 作为独立 crate 必须消费 `RaftCommand`，应重新评估是否把稳定命令契约抽到共享 crate，而不是公开 server 的所有内部实现。

## 10. 当前重构顺序

1. 创建 `mvcc/`，将 `State` 和 `KeyIndex` 分别迁入私有文件。
2. 在 `mvcc/mod.rs` 定义 `MvccStateMachine`、`MvccReader` 和 `MvccSnapshot`。
3. 引入 ArcSwap，建立完整 `AppliedState` 发布边界。
4. 创建 `command/`，定义 `RaftCommand`、`KvCommand`、事务操作和内部结果。
5. 创建 `service/`，将现有 `kv_service.rs` 迁为 `service/kv.rs`。
6. 将 proto 校验和转换留在 service 层。
7. 将 compare、revision、分支选择和状态修改收敛到 MVCC apply。
8. 更新 `lib.rs`，只导出必要入口。
9. 保持现有状态机测试，并按新模块边界补充命令转换和快照一致性验证。

## 11. 延后决策

以下问题记录但不在当前重构解决：

- Lease 是否复用以及一个 lease 可绑定多少 key；
- Lease 到期删除多个 key 时的内部 revision 表示；
- Watch event history 的最终存储布局；
- Watch 从历史回放切换到实时流的无缝边界；
- Maintenance 中哪些状态需要复制；
- multiple-Raft 下 revision 的全局或 group-local 语义；
- Raft command 的具体持久化编码与版本演进策略。

当 Lease 真正支持 key 绑定和自动到期时，必须重新审查单 `i64 revision` 是否仍满足多 key 原子删除和 Watch 事件排序要求。

## 12. 最终结论

当前重构采用以下边界：

- `service` 是 tonic/proto 适配层；
- `command` 是内部 replicated contract，不是 proto 胶水；
- `mvcc` 是确定性内存状态机；
- `State` 和 `KeyIndex` 完全隐藏在 `mvcc/`；
- MVCC 对外暴露 `MvccStateMachine`、`MvccReader` 和 `MvccSnapshot`；
- 唯一 Raft apply writer 修改状态，RPC 通过 ArcSwap 快照并发读取；
- Lease revision 等扩展语义推迟到对应功能真正实现时处理。
