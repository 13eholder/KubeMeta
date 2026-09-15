# ADR-018：事务结果自包含响应分类

## 状态

已接受并实现，全量测试通过。取代 [ADR-010](../../003-fake-raft-facade/docs/adr/ADR-010-txn-response-kind.md)。

## 日期

2026-09-15

## 上下文

ADR-010 为解决「`TxnCommand` 所有权移交给 Router/Peer 后 Service 仍需知道响应形状」的问题，引入 Copy 枚举 `TxnResponseKind`，Service 在移交前保存 `response_kind` 与 `TxnFailure` 两个 Copy 值。

实践暴露三处冗余：

- `TxnResult::Applied(Option<KeyValue>)` 用载荷 Some/None 隐式区分 Put/Delete，与 Service 层的显式分类并存，同一事实有两套表达；
- `TxnOutcome` 不自包含：响应编码需要 outcome 之外的静态形状参数，`txn_response` 三参数；
- 状态机在 compare 失败时本就要按 `TxnFailure` 分支决定是否回读当前值，该分支事实没有进入结果。

## 决定

### TxnResult 收敛为四变体

```rust
pub(crate) enum TxnResult {
    AppliedPut(Option<KeyValue>),
    AppliedDelete(Option<KeyValue>),
    FailedNothing,
    FailedReadCurrent(Option<KeyValue>),
}
```

- `AppliedPut` 携带写入后的新记录；`AppliedDelete` 携带被删除的原记录，未命中删除为 `None`。载荷按用户决策保留，供后续接口（watch prev_kv、delete prev_kvs 等）消费。
- `FailedNothing`/`FailedReadCurrent` 对应 compare 失败后 failure 分支的两种执行事实；后者携带回读的当前值，key 不存在时为 `None`。

### 删除响应形状预提取

- 删除 `TxnResponseKind` 与 `TxnCommand::response_kind()`；
- Service 不再在移交前提取任何形状，`txn_response(outcome)` 单参数，按变体穷举匹配；
- 状态机生产端不新增决策：compare 失败分支原有的 `TxnFailure` 匹配直接升格为结果变体。

### 与 ADR-010 拒绝理由的关系

ADR-010 拒绝「从 TxnResult 推断 Put/Delete」针对的是 `Applied(Some)`/`Applied(None)` 的载荷隐式绑定——载荷语义变化会静默改变响应类型，且 compare 失败结果无法表达 failure 分支策略。显式四变体没有该缺陷：分类由变体名承载，载荷只携带数据；`FailedNothing`/`FailedReadCurrent` 完整表达 failure 分支。ADR-010 的「响应分类不得进入 MVCC」不变量随之废除：变体描述的是执行事实（哪个分支被应用、是否发生回读），不是响应规划。

## 实现范围

修改：

- `server/src/command/result.rs`：`TxnResult` 四变体；
- `server/src/command/kv.rs`、`server/src/command.rs`：删除 `TxnResponseKind` 及导出；
- `server/src/mvcc/state_machine.rs`：`apply_txn_inner` 结果构造，`AppliedDelete` 携带被删原记录；
- `server/src/peer.rs`、`server/src/service/kv.rs`、`server/src/service/kv/convert.rs`：消费端与测试断言。

不修改：proto 定义、wire `TxnResponse` 行为、Txn 支持形状、revision 语义、Router/Peer 结构。

## 不变量

```text
TxnResult 自包含响应编码所需的全部分类
AppliedPut 携带写入后的新记录
AppliedDelete 携带被删除的原记录（未命中删除为 None）
FailedReadCurrent 携带回读的当前值（key 不存在为 None）
wire TxnResponse 行为保持不变
```

## 后果

- `KvStore::txn` 跨 await 不再持有任何形状副本，Service 层减少一个概念与两行提取；
- `TxnOutcome` 可独立完成响应编码，未来跨节点回传 outcome 的路径无需携带原 Command 形状；
- 删除分支新增被删记录回传，当前 Service 丢弃该载荷，待 watch/prev_kv 接口消费。

## 关联

- 取代 [ADR-010：使用 TxnResponseKind 保存事务响应类型](../../003-fake-raft-facade/docs/adr/ADR-010-txn-response-kind.md)
- [Stage 004](../../STAGE.md)
