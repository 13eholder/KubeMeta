# Spec：单元测试文件迁移（r1）

**状态**：已批准（2026-10-07，用户给定规则并授权执行）
**依据**：ADR-039

## 目标

server crate 全部内联单元测试模块从 src 迁至 `server/tests/unit/`，源文件以 `#[path]` 引用；迁移前后测试集合与行为完全一致。

## 迁移规则

源文件尾部内联块：

```rust
#[cfg(test)]
mod tests {
    ...
}
```

替换为：

```rust
#[cfg(test)]
#[path = "<相对路径>"]
mod tests;
```

- `#[path]` 相对源文件所在目录解析。
- 新文件内容 = 原测试模块体**逐字保留**（不改写字符串字面量），缩进规范化交给 rustfmt。
- `use super::*`、`crate::…`、`test_support` 引用一律不改。

## 迁移范围（15 个文件）

| # | 源文件 | 迁出行范围 | 新文件 | `#[path]` 值 |
|---|---|---|---|---|
| 1 | `src/mvcc/state_machine.rs` | 84–223 | `tests/unit/mvcc/state_machine.rs` | `../../tests/unit/mvcc/state_machine.rs` |
| 2 | `src/mvcc/state.rs` | 44–657 | `tests/unit/mvcc/state.rs` | `../../tests/unit/mvcc/state.rs` |
| 3 | `src/config.rs` | 96–143 | `tests/unit/config.rs` | `../tests/unit/config.rs` |
| 4 | `src/service.rs` | 59–82 | `tests/unit/service.rs` | `../tests/unit/service.rs` |
| 5 | `src/service/lease.rs` | 72–102 | `tests/unit/service/lease.rs` | `../../tests/unit/service/lease.rs` |
| 6 | `src/service/watch.rs` | 81–174 | `tests/unit/service/watch.rs` | `../../tests/unit/service/watch.rs` |
| 7 | `src/service/kv.rs` | 153–754 | `tests/unit/service/kv.rs` | `../../tests/unit/service/kv.rs` |
| 8 | `src/service/kv/convert.rs` | 251–760 | `tests/unit/service/kv/convert.rs` | `../../../tests/unit/service/kv/convert.rs` |
| 9 | `src/node.rs` | 300–690 | `tests/unit/node.rs` | `../tests/unit/node.rs` |
| 10 | `src/peer.rs` | 222–407 | `tests/unit/peer.rs` | `../tests/unit/peer.rs` |
| 11 | `src/raft.rs` | 118–196 | `tests/unit/raft.rs` | `../tests/unit/raft.rs` |
| 12 | `src/raft/log_store.rs` | 373–475 | `tests/unit/raft/log_store.rs` | `../../tests/unit/raft/log_store.rs` |
| 13 | `src/raft/state_machine.rs` | 168–280 | `tests/unit/raft/state_machine.rs` | `../../tests/unit/raft/state_machine.rs` |
| 14 | `src/router.rs` | 84–177 | `tests/unit/router.rs` | `../tests/unit/router.rs` |
| 15 | `src/server.rs` | 72–89 | `tests/unit/server.rs` | `../tests/unit/server.rs` |

## 排除项

| 位置 | 性质 | 处置 |
|---|---|---|
| `src/node.rs:265–299` `#[cfg(test)] pub(crate) mod test_support` | 跨模块共享测试基础设施 | 保留原位 |
| `src/raft/state_machine.rs:34` 方法级 `#[cfg(test)] fn membership()` | 条件编译的生产 API | 保留原位 |
| `server/tests/server.rs` | 集成测试（独立 crate） | 不动 |

## 硬性约束

1. 禁止创建 `server/tests/unit.rs` 与 `server/tests/unit/main.rs`（Cargo 集成测试自动发现边界，见 ADR-039 D5）。
2. 不改任何测试逻辑、命名与断言；不改模块树与可见性。
3. 字符串字面量内容（含 raw string 内部缩进）零改动。

## 验收标准

- AC-01：15 个源文件的内联 `#[cfg(test)] mod tests {}` 全部移除，替换为三行 `#[path]` 声明，路径与映射表一致；源文件不再含测试体。
- AC-02：`server/tests/unit/` 下新增且仅新增映射表列出的 15 个文件，内容为原测试模块体，除缩进规范化外与原文一致。
- AC-03：`cargo test --lib -- --list` 清单与基线（`verify/baseline-tests.txt`，50 项）逐名一致。
- AC-04：`cargo test`（全目标）通过；`cargo fmt --check` 无 diff；`cargo clippy --all-targets` 无新警告。
- AC-05：排除项三处原样保留；`tests/unit.rs`、`tests/unit/main.rs` 不存在；`test_support` 消费方引用未改动。
