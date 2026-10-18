# API 子集：Kubernetes v1.35.5 实际使用的 etcd v3.6.5 调用面

**最后核实**：2026-10-18

## 目标范围与当前状态

当前业务 wire 为原生 `kubemeta.Kv`（Range、CompareAndMutate），经自研 Go 兼容客户端接入；Store 之间使用独立的内部 Raft RPC。业务拒绝经 `ResponseHeader.error` 类型化信封表达，gRPC 返回 OK；transport/codec 失败使用 `tonic::Status`。

| Service | 目标 RPC / 消息子集 | 内部表示 | 当前实现状态 |
|---|---|---|---|
| KV（native Kv） | Range、CompareAndMutate | `RangeCommand`、`TxnCommand` | 多 Store、同一 Region 的 Raft 业务路径 |
| KV | Compact | `CompactCommand`（类型预留） | 服务端无 RPC；不实现，`compact_rev_key` 不放行 |
| Watch / Lease / Maintenance | K8s 实际使用的消息子集 | 无 Command | 服务端无 RPC；仅 Go 兼容侧消息/ABI 源码声明（client/go，源码级，不可用入口明确 panic） |
| Scheduler | 13 RPC | 无 Command | 12 个元数据 RPC 与 Tso 双向流已实现并由 `scheduler` 二进制独立运行（业务错误走 ResponseHeader 信封；Tso 逐请求同序响应，peek/count 模式与负下界经 InvalidRequest 信封拒绝，溢出 fail-fast 经 fatal 收束） |
| Raft（内部 peer 端点） | vote、append_entries、install_snapshot | OpenRaft请求/结果 | 真实网络复制、成员成形与运行中快照追赶 |
| Cluster / Auth | 不使用 | 不定义 Command | 不属于目标子集 |

KV 顶层 Put/DeleteRange 不在 Kubernetes 实际调用子集；Put/单点 Delete 只作为 CompareAndMutate 的 mutation 出现。

## 当前请求头与错误边界

- 校验职责：业务形状矩阵由自研 Go Client 独占——空 key、负 revision/limit/compare、资源范围支持形状、CAS 四模板与不支持选项在发出数据 RPC 前拒绝；服务端不重复该校验，只保留 wire 解码（必需字段/oneof 完整性、未知 enum、区间 `end <= start`、数值可表示性）与无法正规化为单资源视图的类型化领域拒绝 `UnrepresentableRange`。
- 直接原生请求带负 revision 不在服务端拒绝面：revision 原样透传，MVCC 查询返回空结果（成功信封）；revision `0` 表示读最新（目标为本次新鲜 peek 的当前值 C），正数 R ≤ C 为历史快照目标（分页固定原快照），R > C 返回 `FutureRevision`。负值拒绝对应 Go Client 独占矩阵。
- 数据面请求必需原生 `RequestHeader{cluster_id}` 与 `RegionContext{region_id, epoch}`；cluster_id 与节点身份严格相等，不符为 `InvalidRequest.cluster_id_mismatch`；context/epoch缺失为InvalidRequest，命中Region后的epoch与描述不等为EpochMismatch。Region/epoch没有默认兜底，部署形态由[系统不变量](invariants.md)维护。
- 验证顺序：header 存在且 CID 匹配 → context/epoch 存在 → wire 必需字段与 oneof、数值可表示（失败 → `InvalidRequest`）→ Region 精确匹配（未注册/0 → `RegionNotFound`）→ epoch 严格相等 → Peer 范围门禁。
- 业务错误放在`ResponseHeader.error`，不携带execution/result。ForwardToLeader对应`NotLeader`，可携带已知leader的Store/peer身份；未知时字段缺失，不能伪造hint。其他确定拒绝、读不可用、未知结果、未来revision、越界和表示性拒绝保持各自类型；确定性、重路由与重放行动以[错误合同](../conventions/error-handling.md)为准。
- Peer在admission前要求请求完整落入已描述的有限Region；越界不裁剪、不转发、不产生写入副作用。服务端内部围栏拒绝不外显，换号和完成流程由[请求生命周期](request-flow.md)维护。
- 快照为运行中复制与副本追赶提供状态基线；Store冷启动与旧目录处理遵循[部署前提](invariants.md#受信部署前提)。对外Maintenance API范围仍按下表约束。

## 内部 Raft 协议

peer端点按信封的cluster、Region与目标peer识别请求；错投/解码错误由gRPC拒绝，未知Region可重试且不隐式创建副本。已路由请求的Raft结果放在payload：vote/append保留实际可发生的Fatal，install_snapshot保留包含SnapshotMismatch的完整错误。该端点服务于Raft复制，Kubernetes客户端通过业务Kv端点访问数据。

消息限制计算完整bincode请求与protobuf信封开销；可拆分append超限返回PayloadTooLarge及entries hint。单条负载的受信前提见[系统不变量](invariants.md)。默认SnapshotTransport处理offset/done/snapshot_id分块与重传，安装失败不把半份业务状态暴露给客户端。

## KV 约束要点

以下形状是自研 Go Client 独占的业务形状矩阵：不满足者由客户端在发出数据 RPC 前拒绝，服务端不重复校验。

- **Range**：`sort_order=NONE`、`sort_target=KEY`、`serializable=false`（所有读 linearizable）、min/max mod/create revision 必须为 0、key 非空、limit/revision 非负。
- **Txn**：所有写收敛为单点 CAS。`compare` 必选且只有一个，result 只能 EQUAL，target 只能 MOD 或 VERSION；success 只有一个同 key 的 Put 或单点 Delete；failure 为空或一个同 key 最新值 Range。四种合法形状：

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

业务wire转换只处理字段/oneof完整性、表示性与无法正规化为单资源视图的领域拒绝；业务形状矩阵由Go兼容层拥有。Go侧先做不依赖身份的参数正规化，再把发现的cluster/Region身份绑定到请求；结果解码与错误适配保持在`internal/compat`。Raft内部编码与网络适配按[模块边界](module-boundaries.md)的专用数据面出口组织，Command保持协议无关。
