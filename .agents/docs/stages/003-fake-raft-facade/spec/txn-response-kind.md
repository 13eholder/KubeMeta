# 规格：使用 TxnResponseKind 解耦事务执行载荷与响应编码

**日期**：2026-09-07
**状态**：已批准
**所属 Stage**：[003-fake-raft-facade](../STAGE.md)
**架构决策**：[ADR-010：使用 TxnResponseKind 保存事务响应类型](../docs/adr/ADR-010-txn-response-kind.md)

## 已确认假设

1. 本规格只消除 `KvStore::txn` 对完整 `TxnSuccess` 的克隆，不修改Txn支持形状、执行结果、错误码或wire响应。
2. 新类型命名为 `TxnResponseKind`，只有 `Put`、`Delete` 两个变体。
3. `TxnFailure` 继续独立决定compare失败后返回空responses还是RangeResponse，不增加Plan/Shape包装结构。
4. `TxnResponseKind` 只能从已验证 `TxnCommand` 派生，不参与Request校验，不进入Router、Peer或MVCC。
5. 不改变 `TxnCommand`、`TxnSuccess`、`PutCommand`、`DeleteCommand` 的执行字段。
6. 本轮完成后必须通过聚焦测试、Server全量测试、格式、clippy、workspace check和独立代码评审。
7. 本轮不提交；用户审阅后再决定提交。

## 目标

将当前跨await保存的完整执行载荷：

```rust
let success = command.success.clone();
let failure = command.failure;
```

替换为两个Copy值：

```rust
let response_kind = command.response_kind();
let failure = command.failure;
```

完成后，Service只保留构造TxnResponse所需的最小分类，不持有Put value、lease ID或Delete key。

## 技术栈

不新增依赖或feature。沿用Rust 2024、Tokio、tonic、prost、bytes及现有测试框架。

## 命令

```bash
cargo test -p server service::kv
cargo test -p server
cargo test -p server --test server
cargo fmt --all -- --check
cargo clippy -p server --all-targets -- -D warnings
cargo check --workspace
```

## 项目结构

```text
server/src/command/kv.rs   → TxnResponseKind与TxnCommand::response_kind
server/src/command.rs      → crate内导出TxnResponseKind
server/src/service/kv.rs   → 提取分类并据此编码TxnResponse
```

Router、Peer、MVCC、proto和真实TCP接口不因本规格发生结构变更。

## 代码风格

### 领域分类

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TxnResponseKind {
    Put,
    Delete,
}
```

- 使用 `Kind`，不用 `Type`；
- 变体只表达响应类别；
- 类型必须为Copy且不持有任何载荷；
- 不添加Default，避免产生无业务依据的默认响应类别。

### 从已验证Command派生

```rust
impl TxnCommand {
    pub(crate) fn response_kind(&self) -> TxnResponseKind {
        match self.success {
            TxnSuccess::Put(_) => TxnResponseKind::Put,
            TxnSuccess::Delete(_) => TxnResponseKind::Delete,
        }
    }
}
```

该方法不得复制Put/Delete载荷，不得消费Command，不得执行校验。

### Service使用

```rust
let command = TxnCommand::try_from(request.into_inner())?;
let response_kind = command.response_kind();
let failure = command.failure;
let outcome = self.router.txn(command).await.map_err(peer_status)?;
Ok(Response::new(txn_response(
    outcome,
    response_kind,
    failure,
)))
```

`txn_response` 成功分支匹配 `TxnResponseKind`；失败分支继续匹配 `TxnFailure`。

## 测试策略

### Command转换契约

在现有 `test_txn_supported_shapes` 中增加response kind期望：

```text
Create  → Put
Upsert  → Put
Update  → Put
Version → Put
Delete  → Delete
```

不得新建只测试一行枚举映射的独立测试。

### KvStore行为

复用现有行为测试证明wire结果不变：

- `test_kv_txn_range`：Put成功生成ResponsePut，Delete成功生成ResponseDeleteRange；
- `test_kv_txn_upsert`：compare失败生成ResponseRange；
- `test_kv_txn_version`：stale Version生成ResponseRange；
- 外层与嵌套header revision一致。

如果现有测试未覆盖create compare失败且Failure为空，则在现有行为测试中补充，不单独为TxnResponseKind创建测试。

### 静态边界

源码检查必须满足：

- `command.success.clone()` 不存在；
- `TxnResponseKind` 不被Router、Peer或MVCC导入；
- `TxnResponseKind` 不含字段；
- `txn_response` 不接收 `TxnSuccess`。

## 边界

### 始终做到

- 从已验证TxnCommand派生TxnResponseKind；
- 继续由TxnFailure表达compare失败响应；
- 保持wire响应和错误行为不变；
- 把response kind断言并入现有契约测试；
- 实现完成后执行独立代码评审并处理重要发现；
- 保持全部变更未提交。

### 先询问

- 修改Txn支持形状；
- 删除TxnSuccess或TxnFailure；
- 修改TxnResult或TxnOutcome；
- 把Compare改为PutOption；
- 修改Router、Peer或MVCC接口；
- 创建Git提交。

### 永远不做

- 不把TxnResponseKind作为第二套执行命令；
- 不让它携带key、value、lease、revision或proto对象；
- 不从TxnResult载荷隐式推断Put/Delete；
- 不增加TxnResponsePlan或TxnResponseShape包装层；
- 不把响应编码类型传入Router、Peer或MVCC。

## 成功标准

1. `TxnResponseKind::{Put, Delete}` 位于 `command/kv.rs` 并由 `command.rs` 导出；
2. `TxnCommand::response_kind(&self)` 无分配、无克隆、无校验；
3. `KvStore::txn` 不再克隆 `TxnSuccess`；
4. `txn_response` 接收 `TxnResponseKind` 和 `TxnFailure`；
5. 成功Put/Delete及compare失败wire响应与修改前一致；
6. 现有Txn支持形态测试同时断言正确response kind；
7. Router、Peer、MVCC不引用TxnResponseKind；
8. 聚焦、全量、真实TCP、fmt、clippy和workspace check全部通过；
9. 独立代码评审结论为PASS，或所有关键/重要发现已修复并复审通过；
10. 工作区保持未提交，等待用户审阅。

## 待解决问题

无。名称、职责、实现范围、评审和提交门禁均已由ADR-010及用户指令确定。
