# 实施与验证记录

## 清单与替换

| 类型 | 原实现 | 现实现 |
|---|---|---|
| `RemoteRejection` | 手写 Display + 空 `impl Error` | `#[derive(thiserror::Error)]` + `#[error("{message}")]` |
| `BindError` | 手写 Display + `source()` 转发 `BindErrorSource` | `#[derive(thiserror::Error)]` + `#[error(transparent)]` |
| `RunError` | 手写 Display（含 cleanup source 链）+ `source()` 转发 `RunFailure` | `#[derive(thiserror::Error)]` + `#[error(transparent)]`；cleanup 链格式下沉到 `RunFailure::Cleanup` |

## 关键实现

- `BindError` 保持具名单字段结构体与 `BindError { source }` 构造；`transparent` 让 Display/source 继续指向 `BindErrorSource`。
- `RunError` 保持 opaque 结构体与 `RunError { source: Box<RunFailure> }`；`source()` 仍落到 `RunFailure::source()`，`Box<RunFailure>` 下转型不变。
- `RunFailure::Cleanup` 新增辅助函数 `display_cleanup_with_sources`：先 `display_cleanup` 拼接各 cleanup Display，再按顺序追加每条 cleanup 的 source 链，前缀 `: `，与旧 `RunError::Display` 逐字一致。
- `RemoteRejection` 的 `message`、`kind` 与 downcast/分类方法不变。
- 未修改 `OutcomeUnknownCause`、`ControlPlaneOperation`、`CanonicalAddress`：三者只有 Display，不实现 Error。

## 清零检查

`rg 'impl .*error::Error|impl Error for|fn source\(' server/src scheduler/src`：无命中。

剩余 Display-only 实现：

- `server/src/command/error.rs::OutcomeUnknownCause`
- `server/src/scheduler.rs::ControlPlaneOperation`
- `scheduler/src/config.rs::CanonicalAddress`

## 本轮真实验证

| 检查 | 结果 | 证据 |
|---|---|---|
| 定向 cleanup/source 回归 | 通过 | `test_cleanup_failure_preserves_primary_and_cleanup_sources` |
| 定向 bind 回归 | 通过 | `test_peer_bind_failure_precedes_scheduler_effects`、`test_bind_conflict` |
| `cargo fmt --all -- --check` | 通过 | 无格式差异 |
| `cargo clippy --workspace --all-targets -- -D warnings` | 通过 | 无警告 |
| `cargo test -p server -p scheduler` | 394 项通过 | server 225 + scheduler 169 |
| `go test ./...` | 通过 | client/go 全包（缓存命中） |
| 手写 Error 清零 | 通过 | rg 无命中 |

## 行为保持

错误文本、cleanup source 顺序、`source()` 下转型、公开错误类型形态与所有构造点未变；仅删除手写实现并移动格式化辅助。
