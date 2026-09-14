# KV 状态机、ArcSwap 与 RPC 分层设计讨论记录

**日期**：2026-08-31
**状态**：设计已收敛，待随 Raft 接入实现
**所属 Stage**：[002-project-skeleton-data-model](./STAGE.md)

> **决策更新（2026-09-12）**：本文保留 Raft 接入前的设计推导；§9 的“State 无独立 get”和 §9.1 的 Backend 范围正规化方案已被 [ADR-011：在 RangeRequest 到 RangeCommand 边界完成范围正则化](../003-fake-raft-facade/docs/adr/ADR-011-validate-range-at-command-boundary.md) 取代，不再作为实现要求。现行路径由 Request→Command 完成无状态标量校验与 owned `ValidatedRange` 正规化，State/Backend 消费已验证范围；事务 compare 使用独立 point-get。FutureRev 仍由掌握同一快照水位的 Peer 判定。此调整将不可信输入校验集中在唯一边界，避免下层重复校验或用断言处理客户端输入。

## 1. 背景

KV Service 最终会接入 Raft。Raft committed log 由唯一 apply 协程按顺序应用到内存状态机；与此同时，RPC 读请求可能并发读取当前已应用状态。

本次讨论需要确定：

- 内存状态机如何支持单写、多读；
- 是否使用 `std::sync::RwLock`；
- 是否使用 ArcSwap 发布不可变快照；
- RPC、Raft 和状态机各自承担哪些职责；
- 线性一致读如何与已应用状态关联。

## 2. 已确认的运行模型

- 写入只通过 Raft proposal 进入 replicated log。
- Raft apply loop 是内存状态机的唯一 writer。
- RPC handler 不直接修改 `State`。
- 多个 RPC 可以并发读取最近一次完整发布的状态快照。
- 当前过渡阶段不作为目标形态；只实现接入 Raft 后的最终结构。

## 3. 关于 `RwLock` 的结论

`std::sync::RwLock` 在以下条件下可以工作：

- 状态原地修改；
- 读操作持有读锁；
- 唯一 writer 仍持有写锁；
- 临界区短，且持锁期间没有 `.await`。

但“只有一个 writer，因此写操作也可以持有读锁”不成立。读锁只提供 `&State`，不能调用需要 `&mut State` 的方法；单 writer 只消除了 writer-writer 冲突，没有消除 reader-writer 冲突。原地写入时，如果读写不互斥，读者可能观察到 `key_index` 和 `rev_value` 不一致的中间状态。

本项目最终不采用 `RwLock<State>`，原因不是它不正确，而是目标模型允许通过不可变快照彻底分离 reader 和 writer。

## 4. 最终决策：ArcSwap 发布不可变已应用快照

最终结构遵循以下原则：

> Raft apply loop 独占可变 `State`；ArcSwap 只负责原子发布完整、不可变的已应用快照；RPC 只能读取快照。

```text
Put / Txn / Delete RPC
          │
          ▼
  Raft::propose(command)
          │
          ▼
   Raft committed log
          │
          ▼
 StateMachine::apply(&mut self)
   ├── 执行 compare
   ├── 选择 success/failure 分支
   ├── 分配或使用确定的 revision
   ├── 修改 writer 私有 State
   ├── 发布 Arc<AppliedState>
   └── 唤醒 proposal/read-index waiter
                              │
                              ▼
Range RPC ─────────── ArcSwap::load_full()
```

ArcSwap 保证快照指针的原子替换。读者通过 `load_full()` 获得独立的 `Arc<AppliedState>`：

- 新快照发布后，已经开始的读请求继续使用旧快照；
- 读请求不会观察到 apply 的中间状态；
- 旧快照在最后一个 reader 释放 `Arc` 后回收；
- 读路径不获取互斥锁或读写锁。

ArcSwap 只保证单次指针加载和存储的原子性，不保证 `load -> clone -> modify -> store` 是多 writer 事务。因此所有状态修改必须由唯一 Raft apply loop 完成，不使用 `ArcSwap::rcu` 补救多 writer。

## 5. 发布对象必须包含完整一致性边界

不能分别发布 `State`、`applied_index` 和 `revision`，否则读者可能观察到新 index 配旧状态。三者必须在同一个 `Arc` 中原子发布：

```rust
#[derive(Clone)]
pub(crate) struct AppliedState {
    pub(crate) state: State,
    pub(crate) applied_index: u64,
    pub(crate) revision: i64,
}
```

错误示例：

```rust
// 可能产生跨版本组合，不采用。
state: ArcSwap<State>,
applied_index: AtomicU64,
revision: AtomicI64,
```

## 6. 状态发布组件

### 6.1 StateReader

`StateReader` 只暴露读取能力：

```rust
use std::sync::Arc;
use arc_swap::ArcSwap;

#[derive(Clone)]
pub(crate) struct StateReader {
    published: Arc<ArcSwap<AppliedState>>,
}

impl StateReader {
    pub(crate) fn load(&self) -> Arc<AppliedState> {
        self.published.load_full()
    }
}
```

### 6.2 StateMachine

`StateMachine` 由唯一 apply loop 独占，因此使用普通 `&mut self`，不需要锁：

```rust
pub(crate) struct StateMachine {
    current: AppliedState,
    published: Arc<ArcSwap<AppliedState>>,
}
```

初始化时同时创建 writer 和 reader：

```rust
impl StateMachine {
    pub(crate) fn new(
        state: State,
        applied_index: u64,
        revision: i64,
    ) -> (Self, StateReader) {
        let current = AppliedState {
            state,
            applied_index,
            revision,
        };

        let published = Arc::new(ArcSwap::from_pointee(current.clone()));
        let reader = StateReader {
            published: Arc::clone(&published),
        };

        (
            Self {
                current,
                published,
            },
            reader,
        )
    }
}
```

apply 顺序必须固定：

1. 按 committed log index 接收内部命令；
2. 基于当前状态执行 compare；
3. 选择 success/failure 分支；
4. 必要时推进 revision；
5. 完整修改 writer 私有状态；
6. 更新 `applied_index`；
7. `ArcSwap::store` 发布完整快照；
8. 发布完成后，才能唤醒 applied-index waiter 或完成 proposal。

```rust
impl StateMachine {
    pub(crate) fn apply(
        &mut self,
        index: u64,
        command: KvCommand,
    ) -> Result<KvApplyResult, ApplyError> {
        assert!(index > self.current.applied_index);

        let result = self.apply_command(command)?;
        self.current.applied_index = index;

        self.published
            .store(Arc::new(self.current.clone()));

        Ok(result)
    }
}
```

`State` 和 `KeyIndex` 需要实现 `Clone`。它们主要由 `imbl::OrdMap` 组成，可以利用持久化数据结构的结构共享；但 `KeyGeneration` 内部 `Vec` 在修改对应 key 时仍可能发生路径复制，后续需通过 benchmark 验证长版本链成本。

## 7. RPC 层职责

RPC 是协议适配层，不是业务状态机。职责限定为：

1. 协议级、无状态参数校验；
2. proto 类型转换为内部强类型 `Command` 或 `Query`；
3. 调用 Raft proposal 或一致性读服务；
4. 将内部结果转换为 proto response；
5. 将内部错误映射为稳定的 `tonic::Status`。

### 7.1 RPC 层执行的校验

适合在进入 Raft 前执行：

- 必填 oneof 是否存在；
- key 是否为空；
- 请求大小和字段范围是否超限；
- 是否使用不支持的 compare target 或 operation；
- 当前服务是否只允许一个 compare/success/failure；
- 是否禁止嵌套事务；
- 是否只支持单点 delete/range；
- proto 数值能否安全转换为内部类型。

客户端输入不得使用 `unwrap()`。缺失或非法字段应返回 `INVALID_ARGUMENT`，而不是触发 panic。

### 7.2 RPC 层不执行的逻辑

以下逻辑依赖当前状态或影响一致性，必须在 Raft apply 阶段执行：

- key 当前是否存在；
- `mod_revision` 或 version compare 是否成功；
- 选择事务 success/failure 分支；
- revision 分配；
- put/delete；
- created revision、mod revision 和 version 更新；
- 生成与实际 apply 结果对应的事务结果。

如果 RPC handler 在 proposal 前执行 compare，则 compare 和 apply 之间可能插入其他 committed entry，形成 TOCTOU。一致性判断必须作为命令的一部分进入 Raft，并在确定的 apply 顺序中执行。

## 8. 内部命令应排除非法状态

RPC 不应把 proto `TxnRequest` 直接交给状态机。建议转换成内部强类型：

```rust
pub(crate) struct TxnCommand {
    pub(crate) compare: Compare,
    pub(crate) success: WriteOperation,
    pub(crate) failure: ReadOperation,
}

pub(crate) enum Compare {
    ModRevisionEquals {
        key: Bytes,
        revision: i64,
    },
    VersionEquals {
        key: Bytes,
        version: i64,
    },
}

pub(crate) enum WriteOperation {
    Put {
        key: Bytes,
        value: Bytes,
    },
    Delete {
        key: Bytes,
    },
}

pub(crate) struct ReadOperation {
    pub(crate) key: Bytes,
}
```

通过 `TryFrom<ProtoRequest>` 完成协议结构校验和类型转换。转换成功后，内部命令不再包含 proto oneof、未知枚举值和业务上不支持的组合。

## 9. KvStore 最终边界

> 本节下述原始 Range 调用形状及“State 不提供独立 get”是历史方案，已被 ADR-011 取代，见文首决策更新；响应与数据来自同一快照的约束继续有效。

`KvStore` 只保留 Raft handle 和只读快照句柄：

```rust
pub struct KvStore<R> {
    raft: Arc<R>,
    state_reader: StateReader,
}
```

写 RPC：

```text
proto request
→ 无状态校验
→ KvCommand
→ raft.propose(command).await
→ 等待 apply result
→ proto response
```

禁止：

```rust
// 绕过 Raft，不允许。
self.state.put(...);
```

读 RPC：

```text
proto request
→ KvCommand::Range(RangeCommand)
→ 获取满足一致性要求的 AppliedState
→ 固定该快照的全局 cur_revision
→ 校验 RangeCommand.revision 对应的 FutureRev
→ State::range(key, range_end, cur_revision, RangeOption { at_revision, ... })
→ proto response（header revision 使用 cur_revision）
```

`cur_revision` 是执行上下文，由上层以正数委派并在一次 Range 内保持不变；`RangeOption.at_revision` 来自请求，`0` 表示读取 `cur_revision`，正数表示指定历史快照。负 revision 与 FutureRev 均由掌握全局 watermark 的读取上层拒绝，State 和 Backend 不重复断言 revision 合法性，也不自行推导当前 revision。

State 不提供独立的公共 `get`。单点读取统一使用空 `range_end` 的 Range；Backend 可以保留私有 `get` 作为实现优化，但不得形成另一套读取契约。具体查询逻辑属于 `State` 或 query service，不应堆积在 tonic handler 中。

### 9.1 Range 正规化边界

> **已被 ADR-011 取代**：以下为历史方案。现行正规化发生在 Request→Command 边界，结果以 owned `ValidatedRange` 跨层传递；State/Backend 不再接收原始范围参数进行正规化，也不以断言拒绝客户端非法范围。

`State::range(key, range_end, cur_revision, option)` 保持简单的原始借用参数接口。`Backend::range` 是 trait 默认方法，在每次调用开始时统一：

1. 将原始 key 范围正规化为完整 key 视图、canonical resource 和资源内 suffix 视图；
2. 当 `at_revision == 0` 时选择上层委派的 `cur_revision`，否则选择指定历史 revision；
3. 调用具体后端的 `range_normalized`。

正规化结果只在本次同步调用内存在，使用借用切片；仅 `[/registry/pods, /registry/podt)` 这类无尾 `/` 资源范围需要分配一次 `/registry/pods/` canonical prefix。EtcdBackend 读取完整 key 视图，PrefixBackend 和 TripleMapBackend 只定位一棵资源树并读取 suffix 视图。

支持范围是 Kubernetes v1.35.5 已验证调用构成的单资源语义子集：单点、带或不带尾 `/` 的资源 LIST、资源内续页、namespace 范围以及其他同资源有界区间。跨资源、逆序、etcd `[0]` 全 keyspace 和非 registry 范围属于内部调用契约违例，以断言拒绝；不得返回空结果掩盖错误。详见 [ADR-003](./docs/adr/ADR-003-backend-range-normalization.md)。

## 10. 线性一致读

ArcSwap 只解决内存快照发布，不自动提供 Raft 线性一致性。

对于 `serializable = true` 的读取，可以直接加载本地最新快照：

```rust
let snapshot = self.state_reader.load();
```

对于默认的线性一致读取：

1. 从 Raft 获取 ReadIndex 或完成等价的 leader read barrier；
2. 等待本地状态机应用到该 index；
3. 等待条件返回前，目标快照必须已经通过 ArcSwap 发布；
4. 加载快照并检查 `snapshot.applied_index >= read_index`；
5. 从该快照读取。

```rust
let read_index = self.raft.linearizable_read_index().await?;
self.raft.wait_applied(read_index).await?;

let snapshot = self.state_reader.load();
if snapshot.applied_index < read_index {
    return Err(Status::unavailable("published state is behind read index"));
}
```

发布和通知顺序必须是：

```text
apply command
→ ArcSwap::store(snapshot)
→ notify applied index
→ complete proposal/read waiter
```

不能先通知 waiter 再发布快照。

## 11. Revision 与 Lease 最新结论

本系统唯一服务的上层应用是 Kubernetes v1.35.5，协议与行为对标 etcd v3.6.5，但只实现 Kubernetes 实际使用的 etcd API 子集。

当前数据模型的核心不变量是：

> 每个受支持的 MVCC 写事务最多产生一个 keyspace change。

受支持的写入包括单点 Put、单点 Delete，以及 compare 一个 key 后在成功分支执行一次 Put/Delete、失败分支执行一次单点 Range 的事务。RPC 转换层必须拒绝多操作事务、嵌套事务和范围删除，使非法组合无法进入内部 Command。

在该不变量下，revision 数据布局已决定如下：

- MVCC revision 统一使用 `i64`；
- 每次成功的单点 keyspace 修改递增一次 revision；
- Range 和 compare 失败后的只读分支不递增 revision；
- 每个 revision 直接对应一个完整 `KeyValue`，包含完整外部 `key: Bytes`、`value: Option<Bytes>`、`create_revision`、`mod_revision` 和 `version`；
- `value = None` 是可存储的删除墓碑，也是未来 Watch replay 的删除事件载荷；
- `Bytes` clone 只是共享底层字节的轻量句柄。本设计选择以重复句柄空间换取读取时直接取得完整 key，不在读取路径重建 key；
- 普通 Get/Range 过滤 `value = None` 的墓碑，只返回 `value = Some(...)` 的可见版本；`keys_only` 将可见版本的 value 改为 `Some(empty Bytes)`，不使用 `None`；
- 删除的 `PutResult` 继续为 `Applied(None)`，但底层 revision 历史保留完整墓碑 `KeyValue`。

三个候选后端均遵循该记录契约：

- EtcdBackend 的 `KeyIndex(full_key → generations/revisions)` 与 `RevisionValueStore(revision → full KeyValue)` 组成双树；KeyIndex 负责定位 revision，revision store 直接提供完整 key，因此 Range 不需要 `result_key` 重建闭包；
- PrefixBackend 的每个 `ResourceState` 使用 `KeyIndex(suffix → generations/revisions)` 与 `RevisionValueStore(revision → full KeyValue)`；suffix 只用于定位，历史记录仍保存完整外部 key；
- TripleMapBackend 使用 `prefix → suffix → revision_be → full KeyValue`，每个历史版本直接保存完整记录，`mod_revision` 不从 map key 推导。

EtcdBackend 的全局 revision store 可直接按 revision 回放完整 `KeyValue`，PrefixBackend 可在单资源内按 revision 回放；TripleMapBackend 虽能直接取得完整事件载荷、无需重建 key，但跨 key 回放仍需扫描归并或增加可重建派生索引。墓碑 `None` 保留为事件载荷，普通读取过滤它。当前 Stage 只记录契约，不实现 Watch。

这里的“唯一”是串行 apply 层必须满足的调用契约，不是三个候选 Backend 当前都能独立验证的结构性保证：EtcdBackend 可通过全局 revision store 检测跨 key 重复，PrefixBackend 只能检测单资源内重复，TripleMapBackend 只能检测单 key 历史内重复。未来 apply/revision allocator 必须统一保证全局唯一和单调推进。

etcd v3.6.5 的 lessor 会记录 lease 关联的 key；撤销时创建一个删除事务，排序 key 后逐个调用单点 `DeleteRange`，最后统一结束事务。这里决定 revision 语义的是这些删除是否属于同一个 MVCC transaction，而不是 `DeleteRange` 是否按单点调用。

KubeMeta 当前只需要支持 Kubernetes v1.35.5 使用的 `LeaseGrant`。LeaseGrant 创建 lease 状态但不修改 MVCC keyspace，因此不递增 MVCC revision，也不改变当前单 `i64` revision 模型。

Revision 必须在确定性的状态机 apply 顺序中推进，不由 RPC handler 分配；`RevisionAllocator` 不属于 `KvStore`。

## 12. 最终不采用的方案

- `Arc<RwLock<State>>`：正确但读写会互斥，不是最终目标。
- `Arc<Mutex<State>>`：所有读写串行。
- 写操作持有读锁：无法获得 `&mut State`，且存在 reader-writer 数据竞争。
- `RefCell<State>`：不满足 tonic 服务所需的 `Sync`。
- RPC handler 直接修改 `State`：绕过 Raft。
- 多个 writer 执行 `load -> clone -> store`：会丢失更新。
- 使用 `ArcSwap::rcu` 包裹事务：更新闭包可能重试，不适合 revision 分配和响应生成等副作用。
- 分别发布状态和 applied index：可能形成跨版本组合。

## 13. 实施清单

1. 在 workspace 和 server crate 中添加 `arc-swap`。
2. 为 `State`、`KeyIndex` 添加 `Clone`。
3. 定义 `AppliedState`、`StateReader` 和 `StateMachine`。
4. 将 compare、分支选择、revision 和状态修改迁入 `StateMachine::apply`。
5. 定义不包含 proto oneof 的内部 `KvCommand`、`TxnCommand` 和 `RangeCommand`。
6. 将 `KvStore` 改为只依赖 Raft handle 与 `StateReader`。
7. 写 RPC 只提交 proposal 并等待 apply result。
8. serializable read 直接加载快照。
9. linearizable read 增加 ReadIndex/apply barrier。
10. 确保快照发布发生在 applied/proposal waiter 通知之前。
11. 增加并发读、顺序 apply、快照一致性和 ReadIndex 边界验证。

## 14. 尚待 Raft 接口确定的内容

当前仓库尚未定义 Raft handle、committed entry、proposal result 和 applied-index waiter 接口，因此以下类型需随 Raft 选型落定：

- `KvCommand` 的序列化格式；
- `KvApplyResult` 如何关联原始 proposal；
- ReadIndex API；
- applied-index 等待与通知机制；
- snapshot restore 后如何初始化 `AppliedState`；
- multiple-Raft 下 revision 是 group 内局部值还是 scheduler 分配的全局值。

这些接口未确定前，不应在 `kv_service.rs` 中虚构具体 Raft 类型。

## 15. 参考资料

- [Rust `std::sync::RwLock`](https://doc.rust-lang.org/stable/std/sync/struct.RwLock.html)
- [ArcSwap API](https://docs.rs/arc-swap/latest/arc_swap/struct.ArcSwapAny.html)
- [ArcSwap 数据共享模式](https://docs.rs/arc-swap/latest/arc_swap/docs/patterns/index.html)
