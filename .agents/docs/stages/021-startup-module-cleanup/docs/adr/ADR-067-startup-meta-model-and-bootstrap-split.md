# ADR-067：启动模块的单一 meta 模型与装配分层

## 状态

已接受（2026-10-24，用户要求创建本 Stage 并由主模型执行，实施前）。

## 日期

2026-10-24

## 上下文

Server 侧同时存在 `command/meta.rs` 的 proto 对应类型、`command/control.rs` 的 `PeerIdentity`/`StoreRecord`/扁平 `RegionRoute`、`command.rs` 的 `CommandMeta`，以及 `command/kv.rs` 的 `KeyRange`。启动路径在 `bootstrap.rs` 内直接消费这些扁平表示，`bootstrap.rs` 同时承担身份预检、Scheduler 发现、拓扑创建/采纳、严格校验、等待、资源准备与错误定义，文件约 850 行。重复表示让字段语义和校验点分散，启动代码与数据面 codec 容易各自演化。

`KeyRange` 参与 `RangeCommand` 的 bincode Raft 日志编码，本轮不纳入；其余 meta 类型不进入持久化 Raft 命令，迁移不改变日志字节。

## 决定

### D1：`command/meta.rs` 是 Server 侧 meta 的唯一正本

`RegionEpoch`、`Interval`、`Peer`、`Store`、`StoreState`、`Region`、`RegionRoute`、`RegionContext`、`KeyInterval`、`KeyRange` 按 `protos/kubemeta/meta.proto` 同名、同字段关系维护。必需 message 字段在领域类型中非 `Option`，存在性由 codec 边界保证；`leader`、`leader_term`、`KeyInterval.end_key` 保持可选。删除 `PeerIdentity`、`StoreRecord`、`CommandMeta` 与扁平 `RegionRoute`，不保留 alias。

### D2：`RegionRoute` 采用嵌套结构

`RegionRoute { region: Region, leader: Option<Peer>, leader_term: Option<u64> }`；`Region { region_id, range: Interval, epoch: RegionEpoch, peers: Vec<Peer> }`。codec 解码时完成缺失、区间、epoch、peer/store 唯一性和 leader 成员校验，消费方直接使用 `route.region.*`，不再从扁平字段重建关系。

### D3：bootstrap 按职责分层

`bootstrap.rs` 保留公共入口 `prepare_bind`/`assemble`、`AssembledNode`/`PreparedBind`、`BootstrapError`、期限常量、取消检查与阻塞辅助。`bootstrap/identity.rs` 继续拥有身份文件格式与原子持久化；`bootstrap/topology.rs` 拥有 Scheduler 发现、等待、Bootstrap/采纳、路由映射与严格校验；`bootstrap/node.rs` 继续只准备目录、共享存储与启动计划。子模块不依赖 `server`，不 spawn、不 listen。

### D4：启动行为冻结

控制面绝对期限、Store/Region 等待上限与轮询、Allocated→Bound 持久化顺序、`PutStore` 幂等规则、peer listener 先于 Raft 启动、readiness 门禁、错误分类与取消优先级全部保持不变。迁移只改类型位置与模块归属。

### D5：`KeyRange`/`KeyInterval` 本轮不迁移

两者属于 KV 数据面，`KeyRange` 参与 `RangeCommand` 的 bincode 日志编码。提前改形状会引入未验证的日志格式变化，与本轮“行为不变”冲突。保留现有 `kv::KeyRange` 与 `meta::KeyRange` 并存，由台账跟踪，待数据面 Stage 决定编码兼容策略后删除重复。

本决定已由 [ADR-068](./ADR-068-key-range-single-source.md) 取代：用户要求完成元数据迁移后，`meta::KeyRange` 成为唯一生产类型，编码兼容由回归测试固定。

## 替代方案

- 保留扁平 `RegionRoute` 并为新类型加转换：多一层转换且继续维护两套字段，拒绝。
- 用 type alias 保留旧名：调用点减少，但旧名与新名长期并存，违背单一正本，拒绝。
- 本轮同时迁移 `KeyRange`：类型数量减少，但改变 Raft 日志编码并扩大范围到 mvcc/peer/service，拒绝。
- 把 `assemble` 一并拆成小的 pipeline 框架：启动步骤有严格顺序和取消语义，抽象会掩盖顺序，拒绝；只按身份/拓扑/资源移动函数。

## 后果

- 启动路径的类型引用与字段访问集中到 `command/meta.rs`，bootstrap 文件显著缩短。
- 测试需要同步导入与字段路径；无行为变化，现有启动/恢复测试继续作为回归证据。
- `meta::KeyRange`/`KeyInterval` 当时保持未接线并登记技术债；后续由 ADR-068 完成迁移，旧类型与 `allow(dead_code)` 已删除。
- 不改 proto、Scheduler、client/go、持久化身份文件或 Raft 日志格式。
