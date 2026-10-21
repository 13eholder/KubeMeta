# ADR-059：Raft 私有 wire 与快照格式的单一契约归属

## 状态

已接受（2026-10-21，实施前）

## 日期

2026-10-21

## 上下文

Raft 数据面的私有 payload 目前由两处解释：

- 发送端 `server/src/raft/net.rs` 的 `encode_payload`/`decode_payload`；
- 接收端 `server/src/server/raft.rs` 的 `encode`/`decode`。

两处都使用 `bincode::config::standard()`，并各自固定 Vote/AppendEntries 的 `Result<Response, Fatal<u64>>` 与 InstallSnapshot 的 `Result<Response, RaftError<u64, InstallSnapshotError>>`。修改 payload 类型、错误投影或编码配置时，需要同时修改两端；两端没有共享的唯一契约定义。

快照路径存在同类问题：`server/src/raft/snapshot/store.rs` 的 `SnapshotStore::recover` 直接从文件开头 bincode 解码 `SnapshotDataMeta`，而 `server/src/raft/snapshot/format.rs` 才定义“meta → records → checksum”的布局和编码配置。文件头变化时，`store` 也必须同步修改。

本轮只处理“契约归属”，不改变 Raft wire 编码、不改变快照文件格式、不改变现有错误语义。问题 1（组/节点生命周期）与问题 4（`PutCommand.lease_id`）不在本 ADR 范围。

约束：

- `server` 可依赖 `raft` 的数据面出口，`raft` 不得反向依赖 `server`。
- 不新增 DTO、不新增依赖、不新增代码注释。
- 现有错误文案、gRPC 状态、`Fatal`/`RaftError` 投影和 trailing-bytes 行为保持不变。

## 决定

1. **Raft 数据面 payload 归 `raft::wire`。**
   - 在 `server/src/raft.rs` 根声明 `pub(crate) mod wire;`，作为 raft 数据面协议的窄出口。
   - `wire` 拥有三种 RPC 的请求/响应 payload 类型别名、`bincode::config::standard()`、私有泛型 codec、`WireError`，以及每个 RPC 的 typed `encode_*`/`decode_*` 函数。
   - 泛型 codec 不公开；调用方只能使用 typed 函数，避免请求/响应类型关联散落在两端。
   - `raft/net.rs` 保留连接、deadline、envelope 构造/校验、`TransportFailure` 与 `RPCError` 映射；`server/raft.rs` 保留 envelope 路由、tonic `Status` 与 OpenRaft 调用。
   - `WireError` 由适配层映射：发送端映射为 `TransportFailure::Network`，接收端映射为 `Status::invalid_argument`。
   - Vote/AppendEntries 的响应投影继续使用 `Fatal<u64>`；InstallSnapshot 继续保留完整 `RaftError<u64, InstallSnapshotError>`。该不对称由 OpenRaft 0.9.25 的接口决定，必须保留。
   - envelope 字段与校验仍由 proto 和现有适配层拥有，不进入 `wire`。

2. **快照文件头归 `snapshot::format`。**
   - `format` 增加 `pub(super) fn read_meta(file: fs_err::File) -> io::Result<SnapshotDataMeta>`，只读取文件当前位置的第一个 bincode 值，不读取 records、不校验 checksum。
   - `SnapshotStore::recover` 改用 `read_meta`，删除对 bincode 和 `standard()` 的直接依赖；目录扫描、文件名解析、Region 与 term/index 校验、集合/current 管理仍归 `store`。
   - `SnapshotDataMeta`、`SnapshotData`、完整 payload codec 与 CRC 仍归 `format`；不新增 header DTO。

3. **测试与验证跟随契约归属。**
   - 三个 wire 响应投影测试移到 `server/tests/unit/raft/wire.rs`，由 `wire.rs` 的 `#[path]` 声明挂载。
   - `tests/unit/raft/net.rs` 只保留传输层测试；`tests/unit/server/raft.rs` 与 `tests/unit/server/snapshot_replication.rs` 中所有 codec 消费点改用 typed 函数。
   - `snapshot` 增加一个 header-only 测试：合法快照截掉尾部 1 字节后，`read_meta` 成功，完整 `decode_payload` 返回错误；两次读取分别重新打开文件。
   - 现有 malformed payload、remote Stopped、snapshot offset error、snapshot envelope 拒绝、reopen、corrupt header、newest snapshot 与 bad checksum 断言保持不变。

## 考虑的替代方案

### 保留两端各自 codec

优点：改动最小。

拒绝原因：payload 类型、编码配置和错误投影仍有两个解释位置；后续修改可能只更新一端。

### 公开泛型 codec 与类型别名

优点：代码更少，不需要 12 个薄函数。

拒绝原因：公开泛型 codec 允许调用方自行选择另一种 payload 形状，类型别名无法约束调用点的类型参数；typed 函数才能把三种 RPC 的请求/响应契约固定在唯一入口。

### 把 wire 放到 server 或顶层模块

优点：`server` 访问更直接。

拒绝原因：wire 是 Raft 数据面协议，不是入站适配器实现；放到 server 会让 raft 的数据面契约依赖上层模块，违反依赖方向。

### 让 store 继续读取快照头部

优点：不新增 format 接口。

拒绝原因：store 仍必须知道头部是第一个 bincode 值及其编码配置；文件布局变化仍需双改。

### 让 store 读取并完整校验整个快照

优点：store 可在扫描阶段发现所有损坏。

拒绝原因：扫描需要保持便宜的 header-only 语义；完整 records/CRC 校验属于 `format` 的完整 payload 路径，且与 ADR-058 的启动完整性残留是独立问题。

### 新增 header DTO

优点：store 看到的字段更窄。

拒绝原因：store 需要消费 `SnapshotMeta` 与 Region 语义；现有 `SnapshotDataMeta` 已由 format 拥有，新增 DTO 只增加转换而无新边界。

### 更换 codec 或修改文件格式

优点：可同时引入版本或更严格的校验。

拒绝原因：超出本次“契约归属”范围；会改变 wire/持久化兼容性，需独立决策。

## 后果

- 新增 `server/src/raft/wire.rs`、`server/tests/unit/raft/wire.rs`；修改 `raft.rs`、`net.rs`、`server/raft.rs`、`snapshot/format.rs`、`snapshot/store.rs` 及相关测试。
- Raft 数据面的 bincode 配置只在 `wire` 出现；快照路径的 bincode/头部布局只在 `format` 出现。
- 错误文案、gRPC 状态、envelope 校验、codec 配置和 trailing-bytes 行为保持不变；不新增依赖、DTO 或代码注释。
- `wire` 作为 raft 根出口供 server 使用，依赖方向仍是 `server → raft`。
- header-only 读取仍不证明快照完整；ADR-058 登记的“启动扫描先于完整校验”残留不由本 ADR 修复，也不因此加重。
- 问题 1 的生命周期和问题 4 的 `lease_id` 继续独立处理。
- 执行安排、验收编号和验证命令见 [Spec](../../spec/raft-wire-snapshot-ownership.md)。
