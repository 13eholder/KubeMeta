# 任务与验收条件

## TASK-001：建立 Stage、ADR 与规范

- [x] AC-01：Stage 022、ADR-069、Spec、Plan/Todo 落盘并登记 INDEX。
- [x] AC-02：清单确定为三处手写 Error，Display-only 类型明确排除。

依赖：无。验证：文档链接与 INDEX 检查。范围：当前 Stage 文档。

## TASK-002：替换 BindError 与 RunError

- [x] AC-01：`BindError`、`RunError` 改为 `#[derive(thiserror::Error)] + #[error(transparent)]`，删除手写 Display/Error。
- [x] AC-02：cleanup 链格式移入 `RunFailure::Cleanup`，输出与旧 `RunError::Display` 逐字一致。
- [x] AC-03：`source()` 仍分别转发到 `BindErrorSource` 与 `RunFailure`，downcast 行为不变。

依赖：TASK-001。验证：`cargo test -p server`，重点 cleanup 与 bind 测试。范围：server/src/server.rs。

## TASK-003：替换 RemoteRejection 并清零检查

- [x] AC-01：`RemoteRejection` 派生 thiserror，`#[error("{message}")]`，删除手写实现。
- [x] AC-02：`rg 'impl .*error::Error|impl Error for|fn source\(' server/src scheduler/src` 无命中。
- [x] AC-03：`ControlDecodeError::Remote` 的 Display/source 行为不变。

依赖：TASK-002。验证：`cargo test -p server`、rg 清零。范围：server/src/command/control.rs。

## TASK-004：验证与封版

- [x] AC-01：`cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets -- -D warnings` 通过。
- [x] AC-02：`cargo test -p server -p scheduler`、`go test ./...` 取得本轮真实结果。
- [x] AC-03：Stage 实然/差异/验证/学习摘要填实，链接与 INDEX 检查通过。

依赖：TASK-002～003。验证：命令输出与文档检查。范围：Stage 文档与 INDEX。
