# ADR-010：使用 TxnResponseKind 保存事务响应类型

## 状态

已被 [ADR-018](../../004-openraft-integration/docs/adr/ADR-018-txn-result-response-classification.md) 取代（2026-09-15）：响应分类折叠进 `TxnResult` 四变体。以下为当时的决策记录。

## 日期

2026-09-07

## 上下文

`KvStore::txn` 当前先把proto `TxnRequest` 转换为已验证的 `TxnCommand`，再把Command所有权交给Router和Peer：

```rust
let command = TxnCommand::try_from(request.into_inner())?;
let success = command.success.clone();
let failure = command.failure;
let outcome = self.router.txn(command).await.map_err(peer_status)?;
Ok(Response::new(txn_response(outcome, success, failure)))
```

Command移交后，Service仍需知道如何把 `TxnOutcome` 编码为proto响应：

- 成功时返回 `PutResponse` 还是 `DeleteRangeResponse`；
- compare失败时返回空responses还是回读当前值的 `RangeResponse`。

但响应编码不需要完整的执行载荷：

- Put value；
- lease ID；
- Delete key。

当前克隆整个 `TxnSuccess` 会额外复制这些无关字段。`Bytes::clone` 不复制底层value，但仍执行引用计数操作，并让响应层暂时持有不需要的执行数据。

需要一个Copy-only分类，在Command被移动前提取最小响应信息。

## 决定

### 使用 TxnResponseKind

新增：

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TxnResponseKind {
    Put,
    Delete,
}
```

选择 `TxnResponseKind`，不使用 `TxnResponseType`。

理由：

- `Kind` 在Rust代码中通常表示某个值的运行时分类；
- `Type` 容易与Rust静态类型、proto message类型或响应结构体本身混淆；
- 该枚举只选择响应分支，不定义新的响应数据类型；
- 与 `std::io::ErrorKind` 等惯用命名一致，读者无需额外解释。

### 从TxnCommand派生，不允许独立输入

由 `TxnCommand` 提供：

```rust
impl TxnCommand {
    pub(crate) fn response_kind(&self) -> TxnResponseKind {
        match &self.success {
            TxnSuccess::Put(_) => TxnResponseKind::Put,
            TxnSuccess::Delete(_) => TxnResponseKind::Delete,
        }
    }
}
```

`TxnResponseKind` 只能从已验证Command派生，不参与 `TxnRequest → TxnCommand` 校验，也不允许根据未验证proto请求单独构造执行决策。

### 继续复用TxnFailure

`TxnFailure` 已经是Copy-only领域枚举：

```rust
pub(crate) enum TxnFailure {
    Nothing,
    ReadCurrent,
}
```

它准确描述compare失败后的响应策略，因此不再增加 `TxnResponsePlan` 或 `TxnResponseShape` 结构体包装两个字段。

Service在Command移交前只保存：

```rust
let response_kind = command.response_kind();
let failure = command.failure;
```

然后：

```rust
let outcome = self.router.txn(command).await.map_err(peer_status)?;
Ok(Response::new(txn_response(
    outcome,
    response_kind,
    failure,
)))
```

`txn_response` 改为：

```rust
fn txn_response(
    outcome: TxnOutcome,
    response_kind: TxnResponseKind,
    failure: TxnFailure,
) -> TxnResponse
```

成功分支根据 `TxnResponseKind` 选择Put/Delete proto响应；compare失败分支仍根据 `TxnFailure` 选择空responses或RangeResponse。

### TxnResponseKind不进入执行路径

边界保持：

```text
TxnRequest
  → TxnCommand                 // 校验并描述执行
      ├── response_kind()      // 移交前提取Copy分类
      └── Router → Peer → MVCC // 执行路径

TxnOutcome + TxnResponseKind + TxnFailure
  → TxnResponse                // Service响应编码
```

`TxnResponseKind` 不得：

- 进入Router、Peer或MvccStateMachine；
- 携带key、value、lease或revision；
- 包含proto `ResponseOp`；
- 决定compare结果；
- 替代TxnCommand；
- 演变为第二套执行计划。

### 与后续TxnCommand重构解耦

后续可以把 `Compare` 收敛为状态机直接消费的 `PutOption`，但该变化不影响本ADR：只要TxnCommand仍能区分Put和Delete，就可以派生相同的 `TxnResponseKind`。

如果未来TxnCommand改为封闭枚举，`response_kind()` 只需改为匹配新的Command变体，Service接口不变。

## 实现范围

修改：

- `server/src/command/kv.rs`
  - 新增 `TxnResponseKind`；
  - 新增 `TxnCommand::response_kind()`；
- `server/src/command.rs`
  - crate内导出 `TxnResponseKind`；
- `server/src/service/kv.rs`
  - 不再克隆 `TxnSuccess`；
  - `txn_response` 接收 `TxnResponseKind` 和 `TxnFailure`；
  - 更新Command转换与KvStore行为测试。

不修改：

- proto定义；
- gRPC响应内容；
- Txn支持形状；
- Router、Peer、MvccStateMachine；
- revision语义；
- Put/Delete执行数据结构。

## 测试要求

Command转换测试必须覆盖：

```text
Create/Upsert/Update/Version → TxnResponseKind::Put
Delete                       → TxnResponseKind::Delete
```

KvStore行为测试继续覆盖：

- Put成功生成 `ResponsePut`；
- Delete成功生成 `ResponseDeleteRange`；
- compare失败且 `TxnFailure::Nothing` 返回空responses；
- compare失败且 `TxnFailure::ReadCurrent` 返回 `ResponseRange`；
- 外层与嵌套header revision一致。

不得新增只验证枚举一行映射的独立测试；response kind断言应并入现有Txn支持形态和KvStore行为测试。

## 考虑的替代方案

### TxnResponseType

优点：直观表达“响应类型”。

拒绝原因：`Type` 容易被理解为Rust类型或proto message类型，而该值只是Put/Delete两种运行时分类。`Kind` 更符合Rust惯例。

### TxnResponsePlan

优点：可以同时保存success和failure策略。

拒绝原因：`Plan` 暗示执行规划，容易与TxnCommand职责重叠；现有 `TxnFailure` 已经是Copy枚举，没有必要再增加一层结构体。

### TxnResponseShape

优点：强调响应结构。

拒绝原因：仍需额外结构体包装 `TxnResponseKind + TxnFailure`，没有增加类型安全或消除非法状态。

### 继续克隆TxnSuccess

优点：无需新增类型。

拒绝原因：响应层持有不需要的value、lease和key；发生可避免的Bytes引用计数操作；Command载荷与响应选择不应耦合。

### 从TxnResult推断Put或Delete

优点：Service不需要在执行前保存额外信息。

拒绝原因：会把 `TxnResult::Applied(Some(_))` 与Put、`Applied(None)` 与Delete隐式绑定；结果载荷变化会静默改变响应类型，且compare失败结果无法完整表达原请求的响应策略。

## 后果

- `KvStore::txn` 不再克隆完整TxnSuccess；
- Service跨await只保存两个Copy值：`TxnResponseKind` 和 `TxnFailure`；
- 执行Command与响应编码信息明确分离；
- wire响应、错误码和MVCC行为保持不变；
- 新增一个两变体enum和一个派生方法，没有新增运行时分配；
- 后续TxnCommand结构变化不会迫使Service重新持有完整执行载荷。

## 不变量

```text
TxnResponseKind只区分Put与Delete响应
TxnResponseKind只能从已验证TxnCommand派生
TxnResponseKind不进入Router、Peer或MVCC
TxnFailure继续独立决定compare失败响应
Service不克隆完整TxnSuccess
wire TxnResponse行为保持不变
```

## 关联

- [Stage 003](../../STAGE.md)
- [ADR-008：当前阶段采用 Server、Router、Peer 最小门面](./ADR-008-minimal-server-router-peer-facade.md)
- [ADR-009：按契约边界精简 Server 测试并保留预留 Command](./ADR-009-test-suite-contract-boundaries.md)
- [Server 测试契约边界清理规格](../../spec/test-suite-contract-boundaries.md)
- [TxnResponseKind验证记录](../../verify/txn-response-kind.md)
