# Spec：Raft 私有 wire 契约与快照头部归属

**版本**：修订 1
**日期**：2026-10-21
**状态**：已批准，待实施；实施状态与证据以本轮验证记录为准。

上游决定见 [ADR-059](../docs/adr/ADR-059-raft-wire-and-snapshot-format-ownership.md)。

## 1. 目标、用户与完成定义

把 Raft 数据面私有 payload 的 codec、请求/响应类型和错误投影归入 `raft::wire`；把快照头部读取归入 `snapshot::format`。两项都只收敛知识归属，不改变协议、文件格式或可观察行为。

用户：后续实施者、reviewer、维护 Raft 数据面与快照模块的工程师。

完成定义：AC01～AC08 全部有本次真实证据；Raft 数据面 bincode 只出现在 `wire`，快照头部布局只出现在 `format`；既有错误映射与测试断言不退化；`cargo test -p server` 与 workspace clippy 通过。仅有可编译结构、未迁移全部消费者或仅通过局部测试不算完成。

## 2. 前提与范围

固定前提：

- 当前为 beta 重构阶段；允许结构调整，不承诺 wire 或快照格式兼容性变更。
- 不改变 `bincode::config::standard()`、OpenRaft 0.9.25 类型或现有 envelope 字段。
- 代码不新增注释；迁移代码原样保留已有注释。
- 不新增依赖、不新增 DTO、不新增兼容包装。

| 纳入 | 排除 |
|---|---|
| Raft 三种 RPC 的私有 payload codec、响应类型与 `WireError` 归属 | 问题 1 的组/节点关闭与 Peer 执行队列生命周期 |
| `net.rs` 传输适配与 `server/raft.rs` 入站适配的职责收口 | 问题 4 的 `PutCommand.lease_id` 与 Raft 日志布局变更 |
| 快照头部读取从 `store` 收口到 `format` | ADR-058 登记的启动扫描/完整校验顺序、同 LogId 重建、快照 current 生命周期 |
| wire 投影测试迁移与 header-only 边界测试 | 新协议、新快照格式、格式版本字段、membership 双事实源 |
| 既有错误文案、状态映射与行为保持 | 活文档回写、Stage 封版、Task Contract 创建 |

## 3. 目标接口与行为

### 3.1 Raft wire

`server/src/raft.rs` 根拟声明：

```rust
pub(crate) mod wire;
```

`server/src/raft/wire.rs` 拥有：

- 请求 payload 类型别名：`VoteRequestPayload`、`AppendEntriesRequestPayload`、`InstallSnapshotRequestPayload`。
- 响应 payload 类型别名：
  - `VoteResponsePayload = Result<VoteResponse<u64>, Fatal<u64>>`
  - `AppendEntriesResponsePayload = Result<AppendEntriesResponse<u64>, Fatal<u64>>`
  - `InstallSnapshotResponsePayload = Result<InstallSnapshotResponse<u64>, RaftError<u64, InstallSnapshotError>>`
- `WireError`：只包 `bincode::error::EncodeError` / `DecodeError`，不依赖 tonic 或 OpenRaft network 错误。
- 私有泛型 `encode`/`decode`，统一使用 `bincode::config::standard()`。
- 每个 RPC 的 typed `encode_*`/`decode_*` 函数；泛型 codec 不对外公开。
- wire 的类型别名、`WireError` 与 typed 函数限 `pub(crate)`，不进入 crate 公共 API；类型别名只服务 typed 函数签名与测试。

`raft/net.rs` 保持：连接、deadline、envelope 构造/校验、`TransportFailure`、`RPCError` 映射。`WireError` 映射为 `TransportFailure::Network`。

`server/raft.rs` 保持：envelope 路由、tonic `Status`、OpenRaft 调用。`WireError` 映射为 `Status::invalid_argument`；Vote/AppendEntries 继续 `into_fatal()`，InstallSnapshot 继续保留完整 `RaftError`。

错误文案保持：

- `bincode encode failed: …`
- `bincode decode failed: …`

适配层不重复添加前缀；`Network`/`Unreachable`/`Timeout` 分类与 `InvalidArgument` 映射不变。

### 3.2 快照头部

`server/src/raft/snapshot/format.rs` 拟新增：

```rust
pub(super) fn read_meta(
    file: fs_err::File,
) -> io::Result<SnapshotDataMeta>;
```

行为：

- 从文件当前位置读取第一个 bincode 值。
- 不读取 records，不校验 checksum。
- 使用现有 `standard()` 配置。

`server/src/raft/snapshot/store.rs` 的 `SnapshotStore::recover` 改用 `read_meta`：

- 删除 bincode/`standard()` 与 `SnapshotDataMeta` 的直接导入。
- 保留文件打开、目录扫描、文件名解析、Region 与 term/index 校验、集合/current 管理。
- 错误继续包装为 `SnapshotStoreError::InvalidSnapshot { path, .. }`，不丢失路径。

## 4. 验收

### AC01：wire 唯一归属

- `server/src/raft/wire.rs` 存在并由 `raft.rs` 根声明 `pub(crate) mod wire;`。
- `server/src/raft/net.rs` 与 `server/src/server/raft.rs` 不再包含 `bincode`、`standard()` 或本地 payload codec。
- Raft 数据面 bincode 配置只在 `wire` 出现。
- 证据：静态检索与代码审阅。

### AC02：三种 RPC 契约固定

- `wire` 为三种 RPC 提供 typed request/response `encode_*`/`decode_*`，泛型 codec 不公开。
- Vote/AppendEntries 响应 payload 为 `Result<_, Fatal<u64>>`；InstallSnapshot 为 `Result<_, RaftError<u64, InstallSnapshotError>>`。
- 请求/响应类型继续使用 OpenRaft 类型，不新增 DTO。
- 证据：wire 单测、入站/出站真实路径测试。

### AC03：错误与行为不退化

- 发送端 codec 错误仍映射为 `TransportFailure::Network`；`Unavailable`、deadline、其他状态分类不变。
- 接收端 codec 错误仍映射为 `Status::invalid_argument`。
- Vote/AppendEntries 的远端 `Fatal` 仍重建为 `RemoteError(RaftError::Fatal)`；InstallSnapshot 仍保留 API error。
- envelope 校验、codec 配置、trailing-bytes 行为不变。
- 证据：现有状态分类、远端错误、malformed payload、snapshot offset/envelope 拒绝测试。

### AC04：wire 测试迁移完整

- 三个 wire 投影测试从 `tests/unit/raft/net.rs` 移到 `tests/unit/raft/wire.rs`。
- `wire.rs` 按测试规范增加 `#[cfg(test)] #[path = "../../tests/unit/raft/wire.rs"] mod tests;`。
- `tests/unit/raft/net.rs` 只保留传输层测试。
- `tests/unit/server/raft.rs` 的 `ObservedRaft` 与 `tests/unit/server/snapshot_replication.rs` 的 codec 消费点全部改用 typed 函数，不保留旧泛型 codec 调用。
- 证据：测试文件、`grep` 检查、`cargo test -p server --lib`。

### AC05：快照头部唯一归属

- `SnapshotStore::recover` 通过 `format::read_meta` 读取头部，不直接解码 `SnapshotDataMeta`。
- `store.rs` 不再包含 bincode、`standard()` 或头部布局知识。
- 目录、文件名、Region 与 term/index 校验、集合/current 管理仍在 `store`。
- 错误继续携带路径。
- 证据：静态检索、reopen/corrupt header 测试。

### AC06：header-only 边界

- 新增最小测试：用 `encode_payload` 生成合法快照后截掉尾部 1 字节；`format::read_meta` 成功，完整 `decode_payload` 返回错误。
- 两次读取分别重新打开文件，避免文件游标影响结果。
- 该测试只锁定头部读取行为，不测试“坏快照被 store 选中并删除旧文件”，不宣称修复 ADR-058 的启动完整性残留。
- 证据：`tests/unit/raft/snapshot.rs` 新增用例。

### AC07：既有快照测试保持

- `test_snapshot_file_recovers_after_reopen`
- `test_snapshot_store_rejects_corrupt_file`
- `test_restart_keeps_only_newest_snapshot`
- `test_snapshot_payload_checksum_roundtrip`
- `test_snapshot_payload_rejects_bad_checksum`

以上测试继续通过；文件布局、checksum、current 生命周期不变。

### AC08：范围与最终验证

- 不新增依赖、DTO、代码注释或兼容包装。
- 不修改 wire 编码、快照字节布局、OpenRaft 类型或 proto。
- 不处理问题 1、问题 4、ADR-058 残留或活文档回写。
- 最终执行：
  ```bash
  cargo test -p server
  cargo clippy --workspace --all-targets -- -D warnings
  ```
- 静态检查：
  ```bash
  grep -R "bincode" server/src/raft/net.rs server/src/server/raft.rs
  grep -R "bincode" server/src/raft/snapshot/store.rs
  ```
  均无输出。

## 5. 任务分解

### T2.1：建立 wire 并迁移全部消费者

- 文件：`server/src/raft.rs`、`server/src/raft/wire.rs`（新增）、`server/src/raft/net.rs`、`server/src/server/raft.rs`、`server/tests/unit/raft/net.rs`、`server/tests/unit/server/raft.rs`、`server/tests/unit/server/snapshot_replication.rs`。
- 新增 wire 类型、`WireError`、私有泛型 codec、typed 函数。
- 迁移生产与测试中的全部 codec 调用；删除本地 codec。
- 此阶段暂不移动三个 wire 投影测试。
- 验收：AC01～AC03；`cargo test -p server --lib` 编译并通过。

### T2.2：迁移 wire 投影测试

- 文件：`server/src/raft/wire.rs`、`server/tests/unit/raft/wire.rs`（新增）、`server/tests/unit/raft/net.rs`。
- 移动三个投影测试；在 `wire.rs` 尾部增加测试挂载。
- 验收：AC04；测试仍断言成功与原有错误分支。

### T3.1：增加 `format::read_meta`

- 文件：`server/src/raft/snapshot/format.rs`。
- 只读取第一个 bincode 值；不读取 records/checksum。
- 验收：AC05 的接口部分。

### T3.2：迁移 `SnapshotStore::recover`

- 文件：`server/src/raft/snapshot/store.rs`。
- 改用 `read_meta`；删除 bincode/`standard()` 与 `SnapshotDataMeta` 直接导入；保留路径错误与语义校验。
- 验收：AC05；AC07 的 reopen/corrupt header 测试。

### T3.3：增加 header-only 测试

- 文件：`server/tests/unit/raft/snapshot.rs`。
- 截掉合法快照尾部 1 字节；`read_meta` 成功，`decode_payload` 拒绝；两次读取重新打开文件。
- 验收：AC06；AC07 全部通过。

### T4：统一验证

- 所有编辑完成后由主 agent 执行 AC08 的命令与静态检查。
- 不与其他未完成编辑交错执行。

## 6. 依赖与并行

- T2.1 → T2.2；T3.1 → T3.2 → T3.3。
- T2 与 T3 无代码依赖，可并行编辑；T2.1/T2.2 必须由同一 owner 顺序完成，因为二者都涉及 `wire.rs` 的测试挂载。
- 最终验证在 T2、T3 全部编辑完成后执行，不在半成品上运行。

## 7. 已知残留

- header-only 读取不证明快照完整；ADR-058 登记的启动扫描先于完整校验、同 LogId 重建与 current 生命周期问题仍独立存在。本 Spec 不修复、不加重，也不把它们纳入验收。
- 问题 1 的节点/组关闭与问题 4 的 `lease_id`/日志布局继续独立处理。
