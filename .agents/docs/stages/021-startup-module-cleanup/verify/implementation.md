# 实施与验证记录

## 实施范围

- `command/meta.rs` 成为 Server 侧 meta 唯一正本；`RegionEpoch` 由 `command.rs` re-export，不再重复定义。
- 删除 `PeerIdentity`、`StoreRecord`、`CommandMeta` 与扁平 `RegionRoute`；生产与测试统一使用 `Peer`、`Store`、`RegionContext` 与嵌套 `RegionRoute`。
- 删除 `kv::KeyRange`；生产与测试统一使用 `meta::KeyRange::{PointKey, Interval(KeyInterval)}`。
- `codec/control.rs` 解码构造 `Region { range: Interval, epoch, peers }`；原有区间、peer/store 唯一性、leader 成员校验与顺序不变。
- `codec/heartbeat.rs` 使用 `StoreState::from_i32`，仍只接受 `Up`，`Unspecified` 与未知值继续拒绝。
- `bootstrap.rs` 从 854 行降至 413 行；拓扑发现、等待、创建/采纳、路由映射与严格校验移入 `bootstrap/topology.rs`（456 行）。根模块保留 `prepare_bind`、`assemble`、错误、期限、取消与阻塞辅助。
- `bootstrap/identity.rs` 与 `bootstrap/node.rs` 未改行为；身份文件格式与启动计划规则不变。
- `meta::KeyRange`/`KeyInterval` 已接线，`#[allow(dead_code)]` 全部删除；技术债条目标记 resolved。

## 关键回归测试

`command::codec::kv::tests::test_key_range_bincode_compatibility` 覆盖：

- 点读、有界区间、无界区间的新旧 `KeyRange` bincode 字节完全一致；
- 旧字节可由 `meta::KeyRange` 解码；
- 新字节可由旧镜像类型解码，且无尾随字节。

因此 `RangeCommand` 的 Raft 日志编码不因类型迁移改变。

## 本轮真实验证

| 检查 | 结果 | 证据 |
|---|---|---|
| `cargo check -p server --tests` | 通过 | 全测试目标编译完成 |
| `cargo test -p server` | 225 项通过 | 213 单元 + 12 集成；含编码兼容回归 |
| `cargo test -p scheduler` | 169 项通过 | 151 单元 + 18 集成 |
| `cargo fmt --all -- --check` | 通过 | 格式化无差异 |
| `cargo clippy --workspace --all-targets -- -D warnings` | 通过 | 无警告 |
| `go test ./...` | 通过 | client/go 全包（缓存命中） |

## 类型迁移结果

- `rg '\b(PeerIdentity|StoreRecord|CommandMeta)\b' server/src server/tests`：无命中。
- `rg 'KeyRange::(Point\b|Interval\s*\{)' server/src server/tests`：无命中。
- 扁平 `RegionRoute` 字段访问已改为 `route.region.*`；启动与控制面测试断言同步。
- `Peer` 与 `peer::Peer` 冲突只出现在 `peer.rs`、`node.rs` 及其测试的导入别名 `CommandPeer`。
- `bootstrap.rs` 的 `mod topology` 为私有子模块；测试通过 `super::topology` 导入拓扑函数。

## 行为保持

控制面 10s 绝对期限、拓扑等待 5s/轮询 50ms、Allocated→Bound 持久化顺序、`PutStore` 幂等与冲突规则、`AlreadyBootstrapped` 采纳校验、peer listener 先于 Raft、readiness 门禁与取消优先级均未改动；函数体从 `bootstrap.rs` 原样移动。

## 链接与索引

2026-10-24 封版检查：Stage 019/020/021、架构文档、技术债台账与 INDEX 的相对链接均可解析；21 个 Stage ID 与 INDEX 行一致。
