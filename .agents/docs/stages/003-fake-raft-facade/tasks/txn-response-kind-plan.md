# Stage 003 实现计划：TxnResponseKind

**日期**：2026-09-07
**状态**：已批准
**规格**：[TxnResponseKind规格](../spec/txn-response-kind.md)
**ADR**：[ADR-010](../docs/adr/ADR-010-txn-response-kind.md)

## 目标

用Copy-only `TxnResponseKind` 替代KvStore跨await保存的完整TxnSuccess克隆，保持Txn校验、执行和wire响应不变。

## 依赖顺序

```text
领域枚举与派生方法
        ↓
Service响应编码迁移
        ↓
现有契约测试扩展
        ↓
全量验证
        ↓
独立代码评审与修复
```

## 阶段一：领域类型

1. 在 `command/kv.rs` 定义 `TxnResponseKind::{Put, Delete}`；
2. 为TxnCommand实现无分配 `response_kind(&self)`；
3. 在 `command.rs` crate内导出。

检查点：command模块不新增proto、tonic或mvcc依赖。

## 阶段二：Service迁移

1. `KvStore::txn` 在移动Command前提取response kind和TxnFailure；
2. 删除 `command.success.clone()`；
3. `txn_response` 成功分支改匹配TxnResponseKind；
4. compare失败分支继续匹配TxnFailure。

检查点：Router、Peer、MVCC不发生结构修改。

## 阶段三：测试

1. 在现有Txn支持形态表中加入预期response kind；
2. 复用KvStore行为测试验证ResponsePut、ResponseDeleteRange和失败RangeResponse；
3. 不新增trivial独立映射测试。

检查点：聚焦Service测试通过。

## 阶段四：门禁与评审

执行：

```bash
cargo test -p server service::kv
cargo test -p server
cargo test -p server --test server
cargo fmt --all -- --check
cargo clippy -p server --all-targets -- -D warnings
cargo check --workspace
```

随后进行独立代码评审。关键或重要发现必须修复并复审。完成后保持工作区未提交，等待用户审阅。

## 风险与缓解

| 风险 | 缓解 |
|---|---|
| Put/Delete响应分支颠倒 | 支持形态表断言kind，KvStore行为测试断言proto ResponseUnion |
| compare失败响应被response kind干扰 | txn_response失败分支只读取TxnFailure |
| 新类型泄漏到执行层 | 源码引用检查限定在command与service |
| 为消除轻量clone增加过度抽象 | 只增加两变体Copy enum和一个派生方法，不增加Plan/Shape结构 |
| 未经用户审阅提交 | 不执行git commit |
