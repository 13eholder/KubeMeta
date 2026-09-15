# ADR-020：PutResult 四态与 compare 单次求值

## 状态

已接受并实现，全量测试通过；实施记录见[规格](../../spec/put-result-single-evaluation.md)。

## 日期

2026-09-15

## 上下文

当前单点写事务的 compare 在两个层级各求值一次：

```text
state_machine::apply_txn_inner
  1. state.get(&key, LATEST)            → 读 current
  2. condition_matches(current, option) → 判条件
  3. 条件成立 → state.put(...)
                ↓
DualTree::put / TripleMapBackend::put
  4. self.get(key, LATEST)              → 重读 current
  5. condition_matches(current, option) → 重判条件
```

每个 txn 付出两次 key_index lookup + revision_values 记录克隆，两次条件求值。
两层之间靠断言桥接：Put 路径 `else unreachable!("compare already evaluated on the same
state")`，Delete 路径 `debug_assert!(matches!(result, PutResult::Applied(None)))`——
与已被 ADR-019 消灭的 `Compare → TxnOption` 中继同族：**用断言而非类型结构维护的不变量**。

同时 `PutResult::Applied(Option<KeyValue>)` 一词二义：`None` 既表示墓碑删除（推进
revision），又表示未命中删除（无 keyspace change，不推进 revision）；且不携带
`TxnResult::AppliedDelete`（ADR-018）所需的被删原记录。

根因：`Backend::put` 是自足的条件写原语（校验+写入一体，契约测试直接消费），
而 state_machine 为选择 failure 分支需要先拿到 `current`，于是先行读取判定，
再调用原语重复同一工作。

## 决定

### PutResult 收敛为四态

```rust
pub(crate) enum PutResult {
    /// 条件成立，新记录已写入。
    Put(KeyValue),
    /// 条件成立，墓碑已写入；prev 为删除前最新记录。
    Delete { prev: KeyValue },
    /// 条件成立但 key 不存在且为删除：无 keyspace change。
    Noop,
    /// 条件不成立，携带判定时的当前值。
    CompareFailed(Option<KeyValue>),
}
```

- `Put`/`Delete` 变体与 `TxnSuccess`、`TxnResult::AppliedPut/AppliedDelete` 词汇一致；
- struct 方案 `Applied { record, prev }` 被拒绝：它允许 record 与 prev 同 Some/同 None
  的非法组合，四变体枚举从类型上排除非法状态；
- `Delete { prev }` 使引擎边界显式携带被删原记录，对接 ADR-018 的
  `TxnResult::AppliedDelete(Option<KeyValue>)`。

### 条件检查唯一归属 Backend::put

CAS 原子性（条件判定与写入一体）保留在引擎原语内部，三个后端实现与契约测试
直接依赖该全语义；OpenRaft 重放确定性同样依赖原语自足。不采用把 compare
上移到 state_machine、put 无条件化的方案——那会把 read-then-write 拆散到调用方。

### state_machine 消费结果分类

`apply_txn_inner` 改为先调 `put`、按 `PutResult` 分支：

```rust
let result = match success {
    TxnSuccess::Put(put) => self.current.state.put(key, Some(put.value), write_revision, option),
    TxnSuccess::Delete(_) => self.current.state.put(key, None, write_revision, option),
};
match result {
    PutResult::Put(record) => { self.current.revision = write_revision; TxnResult::AppliedPut(Some(record)) }
    PutResult::Delete { prev } => { self.current.revision = write_revision; TxnResult::AppliedDelete(Some(prev)) }
    PutResult::Noop => TxnResult::AppliedDelete(None),
    PutResult::CompareFailed(current) => match failure {
        TxnFailure::Nothing => TxnResult::FailedNothing,
        TxnFailure::ReadCurrent => TxnResult::FailedReadCurrent(current),
    },
}
```

failure 分支所需的当前值来自 `CompareFailed` 载荷（原语已携带，此前未被消费）。
`unreachable!` 与 `debug_assert` 桥接随双重求值一起消失；state_machine 不再
调用 `state.get` 与 `condition_matches`。

### revision 语义不变

`write_revision` 仍由 state_machine 乐观分配（当前水位 +1），仅在 `Put`/`Delete`
变体（keyspace 实际变化）时推进；`Noop` 与 `CompareFailed` 不推进。
`apply_txn` 的"revision 变化才发布快照"条件不变。

### 附带修正（不构成本 ADR 的架构决策）

`ServerError::PeerUnavailable(PeerError)` 变体名与载荷错配（载荷可为
`FutureRevision`/`RegionMismatch`），更名为 `Peer(PeerError)` 并把展示消息从
`"shut down peer: {0}"` 修正为 `"peer command failed: {0}"`；`server_status` 的
Status 映射与 wire 错误行为不变。详见实施规格。

## 不变量

```text
Put/Delete 变体返回时，后端两棵树已完成对应更新
Delete{prev} 的 prev 是墓碑写入前的最新记录
Noop 与 CompareFailed 不改变任何树
条件求值在整条执行路径上恰好发生一次（Backend::put 内部）
state_machine 仅在 Put/Delete 变体推进 revision
wire Txn 行为与错误码不变
```

## 考虑的替代方案

- **`Applied { record: Option<KeyValue>, prev: Option<KeyValue> }`**：拒绝——允许
  `record`/`prev` 同时为 Some 或同时为 None 的非法状态，靠文档而非类型约束。
- **compare 上移、put 无条件化**：拒绝——破坏自足原语；三个后端与契约测试、
  OpenRaft 重放都依赖"条件判定与写入一体"。
- **维持现状**：拒绝——双求值是每事务的固定开销，两个桥接断言是永久的脆弱点。

## 后果

- 每个事务少一次 get（lookup + 记录克隆）与一次条件求值；
- `apply_txn_inner` 从"预读预判 + 带断言的写入"塌缩为"写入 + 结果分类匹配"；
- 引擎契约显式区分墓碑删除与未命中删除，删除路径的原记录在引擎边界可得；
- `state.rs` 契约测试断言需按四态更新（机械替换为主，墓碑断言顺带补强 prev 内容）。
- 2026-09-15（用户决策）：`Backend::get` 从 trait 移除、`State::get` 删除，`DualTree::get`
  降为私有并注明由 range 的 Point 分支与 put 条件判定共用；triple_map 抽取私有 `point`
  助手统一 Point 分支。点读语义此后只由 `range` 的 `Point` 分支承载，不再维护平行点读
  路径；get↔range 等价性契约测试改写为特殊 key（无 `/registry` 前缀）的 range 点读断言。

## 关联

- [ADR-002：MVCC 状态后端候选](../../002-project-skeleton-data-model/docs/adr/ADR-002-mvcc-state-backend-candidates.md)
- [ADR-012：Peer 直接持有状态机](../../003-fake-raft-facade/docs/adr/ADR-012-peer-direct-state-ownership.md)
- [ADR-018：事务结果自包含响应分类](./ADR-018-txn-result-response-classification.md)
- [ADR-019：TxnCommand 直接携带 TxnOption](./ADR-019-txn-command-txn-option.md)
- [实施规格：PutResult 四态与 compare 单次求值](../../spec/put-result-single-evaluation.md)
