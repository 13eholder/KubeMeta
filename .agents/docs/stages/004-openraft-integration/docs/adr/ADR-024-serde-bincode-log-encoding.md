# ADR-024：OpenRaft serde feature 与 bincode 日志编码

## 状态

已接受。取代 [ADR-017](./ADR-017-openraft-skeleton.md) 中"不开启 serde、不借骨架确定磁盘编码"的条款；其余骨架约束保持。本轮随 log 存储轮实现。

## 日期

2026-09-15

## 上下文

ADR-021 把 value 的序列化格式留给实现规格。备选方案有三：显式 protobuf DTO（复用 prost 工具链）、手写版本化二进制、开 openraft serde feature 走 serde 生态。

已核实 openraft v0.9.25 本地源码：开启 `serde` feature 后 `AppData`/`AppDataResponse` 的 `OptionalSerde` 变为 `Serialize + Deserialize`，即 `D=PeerCommand`、`R=PeerOutcome` 必须可 serde；`Entry`/`EntryPayload`/`LogId`/`Vote` 上游已带条件 derive。openraft 自身不依赖任何 bincode，data format 由应用选择。

用户裁定（2026-09-15）：现在使用 openraft serde feature，遇到性能问题再修改。

## 决定

1. `openraft = { version = "=0.9.25", features = ["storage-v2", "serde"] }`。
2. `bytes` 开启 `serde` feature，`Bytes` 直接 serde 编码。
3. value 编码使用 bincode 2（`bincode::serde::encode_to_vec`/`decode_from_slice`，`config::standard()`）。
4. **不加格式版本前缀、不加应用层 checksum**：本轮为 fresh-start 语义（ADR-025），磁盘格式无兼容义务；RocksDB 自带 block checksum；解码失败映射为 `StorageError` 的 IO 错误。恢复路径立项时再引入版本门禁。
5. derive 面限定为会进入 `Entry` 载荷或其结果类型的最小集合：`PeerCommand`/`PeerOutcome`、kv 命令树（`TxnCommand`/`TxnOption`/`TxnSuccess`/`TxnFailure`/`PutCommand`/`DeleteCommand`/`RangeCommand`/`RangeOption`/`KeyRange`/`ValidatedRange`）、result 树（`KeyValue`/`TxnResult`/`TxnOutcome`/`RangeResult`/`RangeOutcome`）。`CommandMeta`、Watch/Lease/Maintenance/Compact 命令不在 D 的载荷空间内，不加 derive。
6. serde derive 加在 `command/` 模块——serde 是编码库不是协议依赖，`command` 不依赖 proto/tonic 的既有约束保持成立。

## 考虑的替代方案

- **显式 protobuf DTO**：不采用。第二套 schema 与转换维护；字段编号门禁在无兼容义务的本轮是预付成本。
- **手写二进制**：不采用。逐类型编解码代码量大，正确性靠人肉。
- **serde_json**：不采用。字节数组 base64 膨胀 33%，Kubernetes value 可达 MiB 级。
- **加版本前缀/checksum**：不采用。fresh-start 下无消费者，违背不预留无消费者抽象的纪律；恢复轮再引入。

## 后果

- 磁盘格式绑定 Rust 类型布局与 serde 表示：字段增删即格式变化。fresh-start 语义下格式漂移只影响"换库重开"，无升级负担；恢复路径立项时必须重新评审并引入显式版本。
- `PeerCommand`/`PeerOutcome` 的公开形状增加 serde bound 传导，后续新增变体必须可 serde。
- bincode 2 `config::standard()` 使用 LittleEndian + Varint；数值 value 为变长编码，与 key 的固定宽度大端编码（ADR-021，服务前缀扫描）互不影响——key 手写、value serde，两者解耦。

## 来源与关联

- [ADR-017：OpenRaft 骨架](./ADR-017-openraft-skeleton.md)（被本决策修订 serde 条款）
- [ADR-021：WAL 与 RocksDB](./ADR-021-wal-rocksdb-storage.md)（key 布局与持久化语义）
- [ADR-025：fresh-start 配置与装配](./ADR-025-fresh-start-config-assembly.md)
- openraft v0.9.25 本地源码：`src/lib.rs`（AppData/AppDataResponse 的 OptionalSerde）、`src/entry/mod.rs`、`src/entry/payload.rs`、`src/log_id/mod.rs`、`src/vote/vote.rs`
