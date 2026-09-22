# 模块边界：封装单元与依赖禁令

**来源**：提升自 Stage 002 `MODULE-LAYOUT-DESIGN.md` §8、Stage 005 差异裁定（ADR-030）
**最后核实**：2026-09-22（核对 GlobalCtx 消费权限、范围门禁错误面与当前模块出口）

## 核心规则

- 顶层业务模块（如 service、node、router、peer、raft、mvcc、command）是封装边界；通过模块根的声明或 re-export 明确对外出口。
- 内部子模块由所属顶层模块管理，可以按内部职责协作；禁止其他顶层模块经内部子模块路径依赖其实现。
- 可见性默认 `pub(crate)`，但它只表示 Rust 可见范围，不自动授予对外 API 身份；crate 对外入口经 `lib.rs` 导出，当前为 `Config`、`CONFIG_FILE`、`Server`。
- 返回值及其公开字段/方法也是出口契约的一部分；允许消费不透明返回值，不因此允许访问其私有实现或扩大导出面。
- 封装同时限定功能、错误暴露与处理责任；读取内部实现的任务授权不改变代码依赖边界。
- 本次边界规范从 Stage 005 之后的新 Stage 起适用，不据此追溯重构 Stage 005。

## 允许依赖与装配白名单

下表限定 `server` crate 生产代码的顶层模块间依赖，不包含标准库和外部依赖；模块内部子模块协作不属于跨顶层依赖。

| 调用/使用方 | 允许依赖的顶层模块 | 范围 |
|---|---|---|
| service | node、command、peer | 请求入口、领域转换、PeerError 映射；不直读 MVCC |
| router | peer、command；node 的 `GlobalCtx` | 注册 Peer、精确派发、传递命令与结果；`GlobalCtx` 只读 command_timeout_ms，不调用 node 装配 |
| peer | raft、command；node 的 `GlobalCtx` | Raft 调用及读视图；`GlobalCtx` 只读本 Region 描述与 admission_permits，不反向调用节点装配 |
| raft | mvcc、command | 驱动状态机、发布完整视图、组装含 term 的 outcome |
| mvcc | command | 纯领域数据与执行，不依赖 raft 或协议层 |
| command、config | 无其他顶层业务模块 | 领域类型或配置 schema |
| server（进程装配） | config、node、service | 监听、装配节点与 gRPC 服务、管理进程生命周期；由 Config 构造 StoreMeta/GlobalCtx 并调用 bootstrap |
| node（节点装配） | config、router、peer、raft、command | 上下文、目录及资源装配；创建/登记 Peer，运行身份从 StoreMeta 消费 |

装配层不享有任意跨层访问权，只能消费白名单模块的对外出口；新增依赖需先明确职责并获批准，再更新白名单。测试装配依赖须在具体任务中明确，不据此扩大生产依赖。

```rust
// service/kv.rs：请求经节点入口执行，领域命令来自 command。
use crate::command::TxnCommand;
use crate::node::NodeStorage;

// raft/state_machine.rs：raft 消费 MVCC 对外能力。
use crate::command::RaftCommand;
use crate::mvcc::{MvccStateMachine, MvccView};
```

禁止的依赖（机械检查清单）：

```text
command → proto/tonic          Command 是协议无关契约，不感知 wire 类型
command → mvcc 内部 State      command 只定义数据形状，不触碰状态实现
mvcc    → proto/tonic          状态机不感知 RPC 层
mvcc    → 具体 Raft 库          mvcc 不依赖 openraft；apply 由 raft 层驱动
mvcc    → raft 概念            mvcc 不感知 raft_term（见下方裁定案例）
state/key_index → service      mvcc 内部实现对上层完全隐藏
```

对应出口示例：`mvcc.rs` 隐藏内部模块，只导出 writer 与不可变读取视图：

```rust
// mvcc.rs
mod backend;
mod key_index;
mod revision_value;
mod state;
mod state_machine;
mod view;

pub(crate) use state_machine::MvccStateMachine;
pub(crate) use view::MvccView;
```

外部模块无法获取 `State`、`KeyIndex`、`&mut State` 或内部 generation/revision map。

## 裁定案例：mvcc 不得感知 raft_term（Stage 005）

应然计划最初让 mvcc 构造完整 outcome、由 raft 补填字段。用户裁定：mvcc 不得感知 `raft_term`。

实然边界：

```rust
// mvcc 返回不含 term 的结果
pub(crate) struct MvccApplied { revision, result }   // apply_txn 的返回
pub(crate) struct MvccRead { revision, result }      // view::range 的返回

// raft 层在 apply 臂组装 outcome 并补填 term
RaftOutcome::Txn(TxnOutcome { revision, raft_term: entry.log_id.leader_id.term, result })
```

同类概念照此处理：下层模块返回纯领域结果，上层（更靠近调用方的层）负责组装含自身概念的完整结果。

## 错误的统一暴露

- 共享 `PeerError` 经 peer/router/node 传递；不要求每个透传层额外包装一套错误类型。
- `service` 将内部错误映射为 `tonic::Status`；proto 业务形状校验失败直接 `Status::invalid_argument`，不经过内部错误类型。
- raft/openraft 原生错误在 Peer 边界收敛，不直接漏给 service；config 暴露 `ConfigError`（Serde schema 解析失败）。
- 写结果三分支：成功 → outcome；未入队/原生确定拒绝 → `Unavailable`；admission 后超时/回执丢失 → `OutcomeUnknown`（不可区分已提交与否）。
- gRPC 映射：`Unavailable` → `Unavailable`，`OutcomeUnknown` → `DeadlineExceeded`，`FutureRevision` → `OutOfRange`，`RegionMismatch` → `Internal`，`KeyOutOfRegion` → `FailedPrecondition`（Peer 范围门禁在 admission 前拒绝越界 key，不产生写入副作用）。
