# 手写 Error 收敛规范

## 1. 范围

KubeMeta Rust workspace（`server/`、`scheduler/` 及其内部 crate）中的手写 `std::error::Error` 实现。当前清单为：

| 文件 | 类型 | 现状 |
|---|---|---|
| `server/src/command/control.rs` | `RemoteRejection` | 手写 Display + 空 Error |
| `server/src/server.rs` | `BindError` | 手写 Display + source 转发 |
| `server/src/server.rs` | `RunError` | 手写 Display（含 cleanup source 链）+ source 转发 |

不包含仅实现 Display、未实现 Error 的类型。

## 2. 替换要求

### R1：RemoteRejection

- 派生 `thiserror::Error`，`#[error("{message}")]`。
- 保留 `Debug, Clone, PartialEq, Eq` 与所有字段/方法。
- 删除手写 Display 与 Error 实现。

### R2：BindError

- 保留 opaque 结构体与构造方式 `BindError { source: BindErrorSource }`。
- 派生 `thiserror::Error`，标注 `#[error(transparent)]`。
- Display 与 `source()` 必须继续等价于 `BindErrorSource` 的实现；不得改变 `source().downcast_ref::<IdentityError>()` 等行为。

### R3：RunError 与 cleanup 链

- 保留 opaque 结构体与构造方式 `RunError { source: Box<RunFailure> }`。
- 派生 `thiserror::Error`，标注 `#[error(transparent)]`；`source()` 必须继续等价于 `RunFailure::source()`。
- 将原 `RunError::Display` 追加 cleanup source 链的逻辑移入 `RunFailure::Cleanup` 的 `#[error(...)]`，输出必须与旧文本逐字一致：
  - 主失败 Display；
  - `; stop cleanup failed: ` + 各 cleanup 的 Display（`; ` 分隔）；
  - 随后按 cleanup 顺序追加每条 cleanup 的 source 链，每级前缀 `: `。
- 辅助函数只做格式化，不实现 Error；不得改变 `display_cleanup` 的现有语义。

### R4：清零检查

实施后以下命令在 `server/src`、`scheduler/src` 无命中：

- `rg 'impl .*error::Error|impl Error for|fn source\('`

仅允许 `thiserror` derive 生成的实现。

## 3. 行为保持

- 错误消息文本、Display 输出、source 链、downcast 类型与顺序不变。
- `BindError`/`RunError` 的公开类型形态与构造点不变。
- 不新增错误变体、不改变日志/CLI 输出、不改变控制流。
- Display-only 类型（`OutcomeUnknownCause`、`ControlPlaneOperation`、`CanonicalAddress`）保持现状。

## 4. 验证

- `rg` 清零检查。
- `cargo fmt --all -- --check`
- `cargo clippy --workspace --all-targets -- -D warnings`
- `cargo test -p server -p scheduler`
- `go test ./...`（无 Rust 变更影响，但保留基线）
- 重点回归：`server::tests::test_cleanup_failure_preserves_primary_and_cleanup_sources` 与所有 `BindError`/`RunError` source 下转型测试。

## 5. 非目标

- 不重构 `BindErrorSource`/`RunFailure` 的变体集合。
- 不把所有错误集中到一个 crate 或统一错误码。
- 不修改 Scheduler、proto、client/go。
