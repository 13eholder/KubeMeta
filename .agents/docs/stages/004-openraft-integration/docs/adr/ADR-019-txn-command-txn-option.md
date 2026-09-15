# ADR-019：TxnCommand 直接携带 TxnOption

## 状态

已接受并实现，全量测试通过。ADR-010「与后续 TxnCommand 重构解耦」一节预留的方向在此落地。

## 日期

2026-09-15

## 上下文

`Compare`（`command/kv.rs`）与引擎写条件 `PutOption`（原 `mvcc/backend.rs`）完全同构：

```text
Compare::ModRevision(i64) ↔ PutOption::IfModRevision(i64)
Compare::Version(i64)     ↔ PutOption::IfVersion(i64)
```

`state_machine::apply_txn_inner` 进入时把 `Compare` 做 1:1 中继转换成 `PutOption`，之后引擎侧（`condition_matches`、`Backend::put`、`State::put`）只消费 `PutOption`。`Compare` 除被转换外没有任何独立消费者，是纯粹的过渡表示。

## 决定

### 写条件类型上移到 command 层并更名 TxnOption

command 是叶子模块，mvcc 已消费 `crate::command::{KeyValue, RangeOption, ValidatedRange, ...}`。
写条件枚举定义移入 `command/kv.rs` 并定名 `TxnOption`——它由事务请求的 compare 派生，
是事务命令自身的选项，命名与 `RangeOption` 对应；mvcc 各模块改为从 `crate::command` 导入，
依赖方向保持 command ← mvcc ← peer ← node ← service 的无环结构。不采用让 command 反向依赖 mvcc 的方案。

```rust
pub(crate) enum TxnOption {
    IfModRevision(i64),
    IfVersion(i64),
}
```

### TxnCommand 字段替换

```rust
pub(crate) struct TxnCommand {
    pub(crate) key: Bytes,
    pub(crate) option: TxnOption,   // 原 compare: Compare
    pub(crate) success: TxnSuccess,
    pub(crate) failure: TxnFailure,
}
```

字段命名 `option` 与 `RangeCommand { range, option: RangeOption }` 对称。

### 转换边界直接产出 TxnOption

`convert_compare` 完成 proto `Compare` 的全部校验（result=Equal、key 非空、range_end 为空、
target 与 target_union 匹配且非负）后直接构造 `TxnOption`；五种 Kubernetes 写形状校验改为
匹配 `TxnOption` 变体，delete 形状的 `IfModRevision(revision) → revision > 0` 约束不变。
proto `Compare` 的协议语义（等值、目标匹配）仍由该函数独占承载。

### 删除 Compare 与中继转换

`state_machine::apply_txn_inner` 解构 `option` 后直接使用，删除原 match 转换；
`Compare` 枚举与导出删除。

## 实现范围

修改：

- `server/src/command/kv.rs`：新增 `TxnOption`（含文档），`TxnCommand.compare` → `.option`，删除 `Compare`；
- `server/src/command.rs`：导出 `TxnOption`，移除 `Compare`；
- `server/src/mvcc/backend.rs`：删除本地 `PutOption` 定义，改从 `crate::command` 导入 `TxnOption`；
- `server/src/mvcc/state.rs`、`backend/{etcd,prefix,triple_map}.rs`：导入来源调整；
- `server/src/mvcc/state_machine.rs`：删除中继转换；
- `server/src/service/kv/convert.rs`：`convert_compare` 返回 `TxnOption`，形状校验与测试断言更新；
- `server/src/peer.rs`、`server/src/router.rs` 测试构造更新。

不修改：proto 定义与校验语义、wire 行为、`Backend::put`/`condition_matches` 签名形状、
「key 不存在按 0 匹配」语义（由 `condition_matches` 实现与 `TxnOption` 文档共同保持）。

## 不变量

```text
proto Compare 校验语义全部位于 convert_compare，边界之外无二次校验
TxnOption 是唯一的写条件表示，从 Service 到 Backend 不再发生形态转换
key 不存在时按 0 匹配 ModRevision/Version
依赖方向保持 command 为叶子模块
wire Txn 行为不变
```

## 后果

- apply 热路径少一次枚举转换（本为常量折叠级成本，收益主要是概念收敛）；
- 「客户端写什么」与「引擎如何守卫写入」合并为同一词汇，五形状表直接读作引擎条件；
- 若未来引擎需要非协议来源的写条件变体（如 lease 回收的无条件删除），可在 `TxnOption`
  增加变体，Service 转换边界天然不可构造它，不污染协议子集。

## 关联

- [ADR-010：使用 TxnResponseKind 保存事务响应类型](../../003-fake-raft-facade/docs/adr/ADR-010-txn-response-kind.md)（预留本方向）
- [ADR-011：在 command 边界完成 Range 正规化](../../003-fake-raft-facade/docs/adr/ADR-011-validate-range-at-command-boundary.md)（同族：转换前置到 command 边界）
- [ADR-018：事务结果自包含响应分类](./ADR-018-txn-result-response-classification.md)
