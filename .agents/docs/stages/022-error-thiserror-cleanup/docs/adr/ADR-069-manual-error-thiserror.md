# ADR-069：手写 Error 实现收敛到 thiserror

## 状态

已接受（2026-10-24，用户要求先写 ADR/SPEC 后由主模型实施）。

## 日期

2026-10-24

## 上下文

KubeMeta Rust workspace 仅剩三处手写 `std::error::Error`：

- `server/src/command/control.rs` 的 `RemoteRejection`：空 Error 实现，Display 直接输出 `message`。
- `server/src/server.rs` 的 `BindError`：opaque wrapper，Display/source 都转发给私有 `BindErrorSource`。
- `server/src/server.rs` 的 `RunError`：opaque wrapper，Display 除转发 `RunFailure` 外，还逐个追加 cleanup 错误的 source 链；`source()` 转发给 `RunFailure::source()`。

`BindErrorSource` 与 `RunFailure` 已经使用 thiserror。直接给 wrapper 加一个普通 `#[error("...")]` 会改变错误文本或 `source()` 的具体类型，影响 `source().downcast_ref::<BootstrapError>()` 与 cleanup 回归测试。

## 决定

### D1：`RemoteRejection` 直接派生 thiserror

保留字段与 `Clone/PartialEq/Eq`，使用 `#[error("{message}")]`；删除手写 Display 与空 Error 实现。`ControlDecodeError::Remote` 的 `#[source]` 行为不变。

### D2：`BindError` 使用透明 wrapper

`BindError` 保持 opaque 结构体与现有构造字段，派生 `thiserror::Error` 并标注 `#[error(transparent)]`。Display 与 `source()` 自动转发给 `BindErrorSource`，与现有手写实现逐字等价。

### D3：`RunError` 使用透明 wrapper，cleanup 格式下沉到 `RunFailure`

`RunError` 同样保持 opaque 结构体并标注 `#[error(transparent)]`，使 Display/source 转发给 `Box<RunFailure>`，保持 `source()` 仍落到 `RunFailure::source()`。

原 `RunError::Display` 在 `RunFailure::Cleanup` 文本之后追加每条 cleanup 错误的 source 链。将该逻辑移入 `RunFailure::Cleanup` 的 `#[error(...)]` 表达式，由辅助函数生成与旧输出完全一致的字符串：

`run failed: <primary>; stop cleanup failed: <cleanup...>: <source...>: <source...>`

辅助函数只负责格式化，不实现 Error。

### D4：范围只限 Error trait

`OutcomeUnknownCause`、`ControlPlaneOperation`、`CanonicalAddress` 只有 Display，不实现 Error，不属于本轮；不为了统一而给它们增加 Error 语义。

## 替代方案

- 把 `RunError` 改成公开 enum：可省 wrapper，但暴露内部失败变体与字段，改变公开 API，拒绝。
- 保留 `RunError::Display` 手写、只替换 Error 实现：仍是手写错误展示逻辑，且 thiserror 无法与手写 Display 共存，拒绝。
- 让 `RunError` source 指向外层 `RunFailure`：更常见，但会改变现有 source 下转型与 cleanup 测试语义，拒绝。
- 为 source 转发再写一个 wrapper Error：只是把手写实现换个位置，拒绝。

## 后果

- 三处手写 Error 全部删除；`rg 'impl .*error::Error|fn source\('` 在 KubeMeta Rust 源码中无命中。
- `server.rs` 新增一个纯格式化辅助函数；错误文本、source 链、公开类型与调用点不变。
- Display-only 类型保持现状，不引入无意义的 Error 实现。
