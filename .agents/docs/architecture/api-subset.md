# API 子集：Kubernetes v1.35.5 实际使用的 etcd v3.6.5 调用面

**最后核实**：2026-12-10

## 目标范围与当前状态

当前业务 wire 为原生 `kubemeta.Kv`（Range、CompareAndMutate），经自研 Go 兼容客户端接入；Store 之间使用独立的内部 Raft RPC。业务拒绝经 `ResponseHeader.error` 类型化信封表达，gRPC 返回 OK；transport/codec 失败使用 `tonic::Status`。

| Service | 目标 RPC / 消息子集 | 内部表示 | 当前实现状态 |
|---|---|---|---|
| KV（native Kv） | Range、CompareAndMutate | `RangeCommand`、`TxnCommand` | 多 Store、同一 Region 的 Raft 业务路径 |
| KV | Compact | 无 Command | 服务端无 RPC；不实现，`compact_rev_key` 不放行 |
| Watch / Lease / Maintenance | K8s 实际使用的消息子集 | 无 Command | 服务端无 RPC；仅 Go 兼容侧消息/ABI 源码声明（client/go，源码级，不可用入口明确 panic） |
| Scheduler | 13 RPC | command 控制面、心跳与 revision 纯领域表达 | 11 个元数据/心跳 unary RPC 与 `RegionHeartbeat`/`Tso` 双向流由独立 scheduler 服务提供，server 内 `scheduler` 模块拥有控制面协议转换与通信，业务拒绝用响应头信封 |
| Raft（内部 peer 端点） | vote、append_entries、install_snapshot | OpenRaft 请求/结果 | 真实网络复制、成员成形与运行中快照追赶 |
| Cluster / Auth | 不使用 | 不定义 Command | 不属于目标子集；服务端与 Go 兼容侧均不定义兼容接口与协议 |

KV 顶层 Put/DeleteRange 不在 Kubernetes 实际调用子集；Put/单点 Delete 只作为 CompareAndMutate 的 mutation 出现。

## 当前请求头与错误边界

- 校验职责：业务形状矩阵由自研 Go Client 独占——空 key、负 revision/limit/compare、资源范围支持形状、CAS 四模板与不支持选项在发出数据 RPC 前拒绝；服务端不重复该校验，只保留 wire 解码（必需字段/oneof 完整性、未知 enum、区间 `end <= start`、数值可表示性）与无法正规化为单资源视图的类型化领域拒绝 `UnrepresentableRange`。
- 直接原生请求带负 revision 不在服务端拒绝面：revision 原样透传，MVCC 查询返回空结果（成功信封）；revision `0` 表示读最新（目标为本次新鲜 peek 的当前值 C），正数 R ≤ C 为历史快照目标（分页固定原快照），R > C 返回 `FutureRevision`。负值拒绝对应 Go Client 独占矩阵。
- 校验归属细化：负 limit 在服务端表现为 `i64→usize` 数值可表示性拒绝（InvalidRequest），Go Client 矩阵的非负拒绝是 etcd 兼容语义（InvalidArgument）；两者错误形态与职责不同，各自保留。原生 `KeyInterval` 是有限半开区间合同，`end_key` 缺失属 wire 完整性；proto 的 `optional` 是 prost 编码细节。Scheduler 控制面校验（形状与状态）不属客户端独占矩阵：控制面存在多类调用方（Rust store client、Go discovery、生成代码裸调）且 Scheduler 是元数据权威，校验留在服务端。
- 业务错误放在 `ResponseHeader.error`，不携带 execution/result。服务端内部路由与范围拒绝（`RegionMismatch`、`EpochMismatch`、`KeyOutOfRegion`）在 wire 层统一编码为 `RouteMismatch`（`Error.kind` 编号 17，原 4/5/6 编号 `reserved`）；Region 未注册或为 `0` 仍为 `RegionNotFound`。表示性拒绝使用独立空消息 `UnrepresentableRange`（编号 16），结构错误与集群不匹配仍为 `InvalidRequest`。
- 取号后、Raft admission 前的本地非 leader 检查（及读屏障 `Advance` 的 `ForwardToLeader`）对应 `NotLeader`，携带可得的 leader 身份且确定未提交；写回执的 `ForwardToLeader` 对应 `OutcomeUnknown`（`cause = FORWARD_TO_LEADER`）并携带可得 leader 身份，写路径绝不按确定失败重放，仅消费 leader hint 更新/失效路由缓存。Go 兼容侧将 `OutcomeUnknown` 统一映射为 gRPC `Unavailable`（其中 `TIMEOUT` 对应 `rpctypes.ErrTimeout` sentinel，`REPLY_LOST` 与 `FORWARD_TO_LEADER` 对应 `codes.Unavailable` 并附未知结果诊断）。确定性与重试行动见[错误合同](../conventions/error-handling.md)，诊断文本不参与分类。
- 验证顺序：header 存在且 CID 匹配 → context/epoch 存在 → wire 必需字段与 oneof、数值可表示（失败 → `InvalidRequest`）→ Region 精确匹配（未注册/0 → `RegionNotFound`）→ epoch 严格相等（不等 → 领域 `EpochMismatch`，wire `RouteMismatch`）→ Peer 范围门禁（不一致/越界 → 领域 `RegionMismatch`/`KeyOutOfRegion`，wire `RouteMismatch`）。
- Peer在admission前要求请求完整落入已描述的有限Region；越界不裁剪、不转发、不产生写入副作用。服务端内部围栏拒绝不外显，换号和完成流程由[请求生命周期](request-flow.md)维护。
- 快照为运行中复制与副本追赶提供状态基线；Store首次启动与当前实现重启遵循[部署前提](invariants.md#受信部署前提)。对外Maintenance API范围仍按下表约束。

## 内部 Raft 协议

peer端点按信封的cluster、Region与目标peer识别请求；错投/解码错误由gRPC拒绝，未知Region可重试且不隐式创建副本。已路由请求的Raft结果放在payload：vote/append保留实际可发生的Fatal，install_snapshot保留包含SnapshotMismatch的完整错误。该端点服务于Raft复制，Kubernetes客户端通过业务Kv端点访问数据。

消息大小采用 tonic 默认 gRPC 上限，不额外配置或预检；单条负载的受信前提见[系统不变量](invariants.md)。默认SnapshotTransport处理offset/done/snapshot_id分块与重传，安装失败不把半份业务状态暴露给客户端。

## Scheduler 发现

Scheduler 的 `Bootstrap(store_id)` 由配置 `bootstrap_peers`（默认 3）控制：凑齐参与者前返回 `BOOTSTRAP_PENDING`，凑齐后原子生成权威 `Region`（范围 `[/registry/, /registry0)`、epoch `(1, 1)`、`peers` 按 `store_id` 升序）并返回 `BOOTSTRAP_READY`；非成员返回 `AlreadyBootstrapped`。`GetStore` 返回当前运行登记，已 claim 但未登记时返回 `StoreNotFound`；`GetAllStores` 只列当前登记。`PutStore` 允许同一持久身份重登记本次地址，地址冲突保持原登记不变。

## KV 约束要点

以下形状是自研 Go Client 独占的业务形状矩阵：不满足者由客户端在发出数据 RPC 前拒绝，服务端不重复校验。

- **Range**：`sort_order=NONE`、`sort_target=KEY`、`serializable=false`（所有读 linearizable）、min/max mod/create revision 必须为 0、key 非空、limit/revision 非负。原生 `RangeResult` 仅含当前页 `kvs` 与匹配总数 `count`（不含冗余 `more` 字段）；Go 兼容侧由 `len(kvs) > 0 && count > len(kvs)` 还原 `RangeResponse.More`。
- **Txn**：所有写收敛为单点 CAS。领域写动作 `TxnSuccess`（`Put` / `Delete`）不携带租约字段；原生 `CasResult` 写成功时不回传冗余 `KeyValue`——`AppliedPut` 为空消息、`AppliedDelete` 仅含 `bool deleted`，比较失败且请求回读时由 `FailedReadCurrent` 按需携带当前 `KeyValue`。`compare` 必选且只有一个，result 只能 EQUAL，target 只能 MOD 或 VERSION；success 只有一个同 key 的 Put 或单点 Delete；failure 为空或一个同 key 最新值 Range。四种合法形状：

  | 模板 | Compare | Success | Failure |
  |---|---|---|---|
  | Create | `ModRevision(key) == 0` | Put | 无 |
  | Guaranteed Update | `ModRevision(key) == n`（n ≥ 0） | Put | 回读同 key 最新值 |
  | Delete | `ModRevision(key) == n`（n > 0） | 单点 Delete | 回读同 key 最新值 |
  | Version Compare | `Version(key) == v` | Put | 回读同 key 最新值 |

  客户端拒绝：嵌套 Txn、范围删除、多 success/failure operation、`prev_kv`、`ignore_value`、`ignore_lease`、跨资源范围与无界范围；资源范围算法与既有 Rust 资源根、prefix-end、分页续点和 namespace 子范围一致。不在四模板内的 Txn 同由客户端拒绝。
- **Compact**：revision > 0，`physical=false`。

## Watch / Lease / Maintenance 约束要点

- WatchCreate：key 非空、`start_revision ≥ 0`（wire 层 0 表示"从现在开始"，负数不是特殊值）、filters 空、watch ID=0（服务端分配）、`fragment=false`；WatchCancel 的 watch ID ≥ 0。
- LeaseGrant：TTL > 0；ID=0 由服务端分配。LeaseGrant 不修改 MVCC keyspace、不推进 revision。
- Maintenance 仅 Status；Defragment/Hash/HashKV/Snapshot/MoveLeader/Alarm/Downgrade 不定义 Command。

## 转换层边界

`service/kv` 拥有业务 wire 的纯转换、完整性/表示性校验与错误信封拼装，`command` 保持零 wire 依赖的纯领域模型与 `ExecutionError`；`service` 取得真实上下文后经 `NodeStorage` 执行。控制面 wire 转换位于 server 内 `scheduler` 客户端模块。Go 兼容层独占业务形状矩阵，先正规化参数、再绑定真实身份；结果解码与错误适配留在 `internal/compat`。Raft 内部编码留在专用数据面，完整依赖规则见[模块边界](module-boundaries.md)。
