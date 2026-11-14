# ADR-072：Scheduler 转换边界与受信解码

## 状态

已接受；错误面与重试由 [ADR-074](ADR-074-scheduler-client-fail-fast.md) 取代，异集群处理、worker 归属与 readiness 由 [ADR-075](ADR-075-scheduler-workers-and-single-heartbeat-stream.md) 取代。

## 日期

2026-11-02

## 上下文

控制面协议 `scheduler.proto` 的域类型与编解码当前分散在 `command/control.rs`、`command/heartbeat.rs`、`command/codec/{control,heartbeat,revision}.rs` 与 `codec.rs`。实际消费方只有 `scheduler.rs` 一个，转换却寄生在 `command` 命名空间，且以自由函数 `encode_*`/`decode_*` 表达，从类型上无法发现转换关系。

结构上还存在三处问题：

1. `cluster_id` 是 `scheduler::Client` 自持的上下文，校验必须发生在持有它的 RPC 调用边界；现状把它下沉进独立的 codec 函数，导致每次调用都要把 `cluster_id` 传参再校验。
2. 解码函数混装了契约校验（信封身份、错误传播）与对生产方已保证形状的复验（字段在场、数量匹配、重复检测、范围可用性）。后者违反受信部署前提：生产方是本仓库的 scheduler crate，同一部署内受信。
3. 错误类型 `ControlDecodeError` 只为 codec 存在，额外制造一层 `Error::Decode` 包装；`TryFrom` 形式的转换在信封校验上提后不再需要。

## 决定

### 模块边界

`mod scheduler` 拥有 scheduler wire 格式：

- `scheduler.rs`：Client 传输、重试策略、`Error`、worker 监督与观察模型（`HeartbeatState`/`RegionObservation`/`ObservationIdentity`）。
- `scheduler/convert.rs`（新增）：`scheduler.proto` 对应的域类型、`From` 转换、信封校验、远端拒绝映射。`native::` 类型不离开 scheduler 模块。
- `scheduler/{heartbeat,tso,discovery}.rs`：worker，逻辑不变，只调整 use。

`command` 只保留数据面命令模型与中立端口：`kv.rs`、`meta.rs`（Region/Peer/RegionEpoch/RegionRoute）、`revision.rs`（RevisionRequest/TsoRange 端口）、`discovery.rs`（PeerAddressRequest 端口）、`error.rs`、`result.rs`、`codec/kv.rs`。

### 转换表达

- 域→pb 的类型映射用 `From`（信封校验上提后剩余映射不可失败）。
- pb→域的 payload 映射用 `From`；`Option` 实体缺失直接 `expect`（生产方保证）。
- 请求信封（`header + payload`）由 Client 方法内组装，不引入 `From<(ClusterId, &T)>` 元组 impl。
- 不使用 `TryFrom`：失败的唯一边界是信封校验与请求-响应数值合同，均不属于类型转换。

### 边界校验与受信解码

- 保留信封校验：`header` 存在（expect）、`cluster_id` 一致（`Error::ClusterMismatch`）、`header.error` 转 `Error::Rejected`。
- 保留 TSO 数值合同（保护 revision 线性）：分配数量与请求一致、首 revision 超过下界（断言）；peek 当前 revision 不低于下界（断言）。
- 保留 store 心跳生命周期语义：`StoreState` 非 UP 返回 `Error::StoreNotUp`。
- 删除对生产方已保证形状的全部复验：字段在场、回显、重复、空范围、零 id、地址格式、范围覆盖等。

### 错误类型

删除 `ControlDecodeError`，并入 `scheduler::Error`：`Rejected(RemoteRejection)`、`ClusterMismatch`、`StoreNotUp` 等。`RemoteRejection` 保留 kind/message 与三个判定谓词。

## 考虑的替代方案

### 保留 `command/codec`，仅调整命名

优点是改动最小。拒绝原因：消费方唯一，转换与唯一消费者分居两模块，改协议需跨 4-5 个文件，且 `native::` 类型继续泄漏到非 scheduler 模块。

### 用 `TryFrom` 表达解码

优点是与 `From` 对称、强制处理失败。拒绝原因：`cluster_id` 校验上提到 Client 方法后剩余映射不可失败，`TryFrom` 的错误分支是假状态；而真正可失败的 TSO 合同需要请求参数，`TryFrom` 无法携带。

### 全部转换收敛到单个 `scheduler.rs`

优点是单文件。拒绝原因：Client 传输、观察模型与 pb 映射混在一个文件近 900 行；转换独立为 `scheduler/convert.rs` 保持模块边界不变且文件职责清晰。

### 保留结构复验作为防御

拒绝原因：违反受信部署前提（不变量 L12/L14）；生产方在同一仓库同一部署，违约即不变量破坏，应 fail-fast 而非降级为可恢复错误。TF：TSO 数值合同例外，因其直接影响 MVCC revision 线性，保留断言。

## 后果

- `command` 模块缩减为数据面命令模型与中立端口；`native::` 引用只存在于 scheduler 模块、raft 协议与 kv codec。
- `command` 中 `ControlDecodeError/RemoteRejection/IdRange/BootstrapInput/StoreHeartbeat/RegionHeartbeat/HeartbeatState/RegionObservation/ObservationIdentity` 迁入 scheduler 模块，所有 `use` 与测试路径同步修改。
- 受信生产方违约从 `Error::Protocol` 变为 `expect` panic，经 worker JoinError 进入既有监督终止路径；对应拒绝测试删除。
- 删除五个源文件（`command/control.rs`、`command/heartbeat.rs`、`command/codec/{control,heartbeat,revision}.rs`），`codec.rs` 收缩为 kv 封装。
- 转换测试迁移为 `tests/unit/scheduler/conversions.rs`，保留 wire 形状用例，删除已删检查的拒绝用例。
