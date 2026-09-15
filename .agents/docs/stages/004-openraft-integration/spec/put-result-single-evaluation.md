# 规格：PutResult 四态与 compare 单次求值

**日期**：2026-09-15
**状态**：已批准并实施
**所属 Stage**：[004-openraft-integration](../STAGE.md)
**架构决策**：[ADR-020：PutResult 四态与 compare 单次求值](../docs/adr/ADR-020-put-result-single-evaluation.md)

## 已确认假设

1. 本规格消除 apply 路径上 compare 的双重求值与两个桥接断言，不修改 Txn 支持形状、
   `TxnOption`、`TxnResult`、revision 语义、错误码或 wire 行为。
2. `PutResult` 收敛为 `Put(KeyValue)`、`Delete { prev: KeyValue }`、`Noop`、
   `CompareFailed(Option<KeyValue>)` 四态；不采用 struct 双 Option 方案。
3. 条件求值唯一归属 `Backend::put`；state_machine 不再调用 `state.get` 与
   `condition_matches`。
4. failure 分支当前值来自 `PutResult::CompareFailed` 载荷，不另行回读。
5. `ServerError::PeerUnavailable` 更名 `Peer` 属命名修正，不设独立 ADR。
6. 本轮完成后必须通过聚焦测试、Server 全量测试、真实 TCP 集成测试、格式、clippy、
   workspace check；工作区保持未提交，等待用户审阅。

## 目标

apply 路径上每个事务的当前值读取与条件求值从两次降为一次；
`apply_txn_inner` 塌缩为"调用 put → 匹配 PutResult"；引擎边界显式区分
墓碑删除与未命中删除，并携带被删原记录。

## 技术栈

不新增依赖或 feature。沿用 Rust 2024 与现有测试框架。

## 命令

```bash
cargo test -p server mvcc
cargo test -p server
cargo test -p server --test server
cargo fmt --all -- --check
cargo clippy -p server --all-targets -- -D warnings
cargo check --workspace
```

## 项目结构

```text
server/src/mvcc/backend.rs            → PutResult 四态定义；DualTree::put 重写
server/src/mvcc/backend/triple_map.rs → put 结果映射对齐四态（保留其单调性断言）
server/src/mvcc/backend/etcd.rs       → 无变更（委托 DualTree）
server/src/mvcc/state_machine.rs      → apply_txn_inner 重写；移除 condition_matches 导入
server/src/mvcc/state.rs              → 契约测试断言按四态更新
server/src/server.rs                  → ServerError::PeerUnavailable → Peer
server/src/node.rs                    → 构造处改名（2 处）
server/src/service.rs                 → match 臂改名
```

Router、Peer、proto、command 层不因本规格发生结构变更。

## 代码风格

### PutResult 定义

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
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

不添加 Default；不引入包装结构。

### DualTree::put 行为表

| 条件判定 | key 现存 | value | 结果 | 树更新 | revision 推进（state_machine 侧） |
|---|---|---|---|---|---|
| 不成立 | 任意 | 任意 | `CompareFailed(current)` | 无 | 否 |
| 成立 | 否 | None | `Noop` | 无 | 否 |
| 成立 | 否 | Some | `Put(stored)` | insert + index.put | 是 |
| 成立 | 是 | Some | `Put(stored)` | insert + index.put | 是 |
| 成立 | 是 | None | `Delete { prev: current }` | insert + index.tombstone | 是 |

`stored` 构造规则不变：现存 key 继承 `create_revision`、`version + 1`；
新建 key 取 `create_revision = write_revision`、`version = 1`。

实现形态：`current` 判定后用 `let-else` 绑定，None 分支先处理 `Noop` 与新建；
墓碑分支消费 `current` 作为 `prev`，不再二次读取。

### triple_map::put

结果映射与行为表一致；保留既有断言（同 key revision 单调递增、
同 revision 只插入一次）；`prev` 取判定时的 `current`。

### apply_txn_inner

```rust
fn apply_txn_inner(&mut self, txn: TxnCommand) -> TxnResult {
    let TxnCommand { key, option, success, failure } = txn;
    // write_revision 乐观分配，仅 keyspace 变化时消费
    let write_revision = self.current.revision + 1;
    let result = match success {
        // lease_id 随 Lease 支持落地，当前不写入 MVCC 记录。
        TxnSuccess::Put(put) => {
            self.current.state.put(key, Some(put.value), write_revision, option)
        }
        TxnSuccess::Delete(_) => self.current.state.put(key, None, write_revision, option),
    };
    match result {
        PutResult::Put(record) => {
            self.current.revision = write_revision;
            TxnResult::AppliedPut(Some(record))
        }
        PutResult::Delete { prev } => {
            self.current.revision = write_revision;
            TxnResult::AppliedDelete(Some(prev))
        }
        PutResult::Noop => TxnResult::AppliedDelete(None),
        PutResult::CompareFailed(current) => match failure {
            TxnFailure::Nothing => TxnResult::FailedNothing,
            TxnFailure::ReadCurrent => TxnResult::FailedReadCurrent(current),
        },
    }
}
```

### ServerError 改名

```rust
#[error("peer command failed: {0}")]
Peer(#[source] PeerError),
```

`server_status` 仅改 match 臂名；三种 `PeerError` 的 Status 映射与消息
（内层 `to_string`）不变。

## 测试策略

### state.rs 契约断言更新（三后端共用）

| 现断言 | 新断言 |
|---|---|
| `Applied(Some(_))`（写入成功，多处） | `Put(_)` |
| `Applied(None)`（真实删除） | `Delete { .. }`（`prev` 结构性恒在） |
| `Applied(None)`（未命中删除，missing-delete 用例） | `Noop` |
| `CompareFailed(None/Some(_))` | 不变 |

墓碑断言至少一处补强为解构校验：`prev.value`/`prev.mod_revision` 与删除前
记录一致。不得新建只验证一行变体映射的独立测试。

### 回归证明（不修改的测试）

- `state_machine.rs` 全部测试：TxnResult 变体、revision 推进、快照可见性——
  引擎重塑不得改变事务级可观测行为；
- `service/kv.rs` 与 `tests/server.rs`：wire 响应与错误码；
- `peer.rs`、`router.rs` 测试。

### 静态边界

- `state_machine.rs` 不再导入或调用 `condition_matches`；
- `state_machine.rs` 的 apply 路径不再出现 `state.get`；
- `unreachable!` 与该处 `debug_assert!` 桥接删除；
- `PutResult::Applied` 标识符不再存在；
- `ServerError::PeerUnavailable` 标识符不再存在。

## 边界

### 始终做到

- 条件求值只在 `Backend::put` 内发生一次；
- `Put`/`Delete` 返回时后端两棵树已完成更新；
- `Noop`/`CompareFailed` 不改变任何树；
- 保持 wire 响应、错误码与 revision 语义不变；
- 契约断言并入现有测试，不新增映射专项测试。

### 先询问

- 修改 `Backend` trait 签名或增删后端；
- 修改 `TxnResult`/`TxnOutcome`；
- 把 compare 移出 `Backend::put`；
- 创建 Git 提交。

### 永远不做

- 不引入 `Applied { record, prev }` 双 Option 结构；
- 不让 state_machine 预读预判；
- 不在本轮实现 watch/lease 对 `prev`/`record` 的消费。

## 成功标准

1. `PutResult` 四态位于 `backend.rs`，无 `Applied` 变体；
2. apply 路径每事务恰好一次当前值读取与条件求值（位于 `Backend::put`）；
3. `apply_txn_inner` 无 `unreachable!`、无桥接 `debug_assert!`；
4. `state_machine.rs` 全部测试、service 测试、真实 TCP 集成测试不改一行且通过；
5. `state.rs` 契约断言按映射表更新且至少一处墓碑 `prev` 内容断言；
6. `ServerError::Peer` 命名落地，wire 错误行为不变；
7. 聚焦、全量、集成、fmt、clippy、workspace check 全部通过；
8. 工作区保持未提交，等待用户审阅。

## 实施记录（2026-09-15）

- 断言映射表初稿将真实删除写作 `Delete { prev: Some(_) }`，与 ADR-020 类型定义
  （`prev: KeyValue`，非 Option）不一致；以类型定义为准，断言使用 `Delete { .. }`。
- `Backend::get`/`State::get` 曾在实施时按预留边界惯例加 `#[allow(dead_code)]`；
  同日按用户决策进一步收缩：两者从公共面移除，`DualTree::get` 降为私有
  （range 的 Point 分支与 put 条件判定共用），triple_map 抽取私有 `point` 助手
  供 count_only 与 values 的 Point 分支；`assert_get_contract` 改写为
  `assert_special_key_contract`（特殊 key 走 range 点读，覆盖保留）。
- triple_map 的 revision 插入抽取为 `insert_record`（`&Bytes` 参数保零拷贝切片），
  避免 let-else 双分支重复插入块。
- 全部成功标准达成：39 测试通过（37 单测 + 2 集成；state_machine/service/集成测试未改一行）、
  fmt/clippy/workspace check 通过、五项静态边界 grep 清零、工作区未提交。

## 待解决问题

无。四态命名、行为表、测试策略与附带修正范围均已由 ADR-020 及本规格确定。
