# API 子集：Kubernetes v1.35.5 实际使用的 etcd v3.6.5 调用面

**子集依据**：Kubernetes 源码、Sonobuoy、density 测试、etcd-proxy 请求日志。
**最后核实**：2026-10-17

## 目标范围与当前状态

当前数据面 wire 为原生 `kubemeta.Kv`（Range、CompareAndMutate），单节点业务路径已接通；业务错误经 `ResponseHeader.error` 类型化信封表达，gRPC 返回 OK，只有 transport/codec 失败返回 `tonic::Status`。

| Service | 目标 RPC / 消息子集 | 内部表示 | 当前实现状态 |
|---|---|---|---|
| KV（native Kv） | Range、CompareAndMutate | `RangeCommand`、`TxnCommand` | 原生 RPC 与单节点业务路径已接通 |
| KV | Compact | `CompactCommand`（类型预留） | 服务端无 RPC；不实现，`compact_rev_key` 不放行 |
| Watch / Lease / Maintenance | K8s 实际使用的消息子集 | 无 Command | 服务端无 RPC；仅 Go 兼容侧消息/ABI 源码声明（client/go，源码级，不可用入口明确 panic） |
| Scheduler | 13 RPC | 无 Command | 12 个元数据 RPC 与 Tso 双向流已实现并由 `scheduler` 二进制独立运行（业务错误走 ResponseHeader 信封；Tso 逐请求同序响应，peek/count 模式与负下界经 InvalidRequest 信封拒绝，溢出 fail-fast 经 fatal 收束） |
| Cluster / Auth | 不使用 | 不定义 Command | 不属于目标子集 |

KV 顶层 Put/DeleteRange 不在 Kubernetes 实际调用子集；Put/单点 Delete 只作为 CompareAndMutate 的 mutation 出现。

## 当前请求头与错误边界

- 校验职责：业务形状矩阵由自研 Go Client 独占——空 key、负 revision/limit/compare、资源范围支持形状、CAS 四模板与不支持选项在发出数据 RPC 前拒绝；服务端不重复该校验，只保留 wire 解码（必需字段/oneof 完整性、未知 enum、区间 `end <= start`、数值可表示性）与无法正规化为单资源视图的类型化领域拒绝 `UnrepresentableRange`。
- 直接原生请求带负 revision 不在服务端拒绝面：revision 原样透传，MVCC 查询返回空结果（成功信封）；revision `0` 表示读最新（目标为本次新鲜 peek 的当前值 C），正数 R ≤ C 为历史快照目标（分页固定原快照），R > C 返回 `FutureRevision`。负值拒绝对应 Go Client 独占矩阵。
- 数据面请求必需原生 `RequestHeader{cluster_id}` 与 `RegionContext{region_id, epoch}`；cluster_id 与节点 `StoreMeta` 严格相等，不符为 `InvalidRequest.cluster_id_mismatch`（参数类、永久拒绝，不透明切集群）；RegionContext 或其 epoch 缺失为 `InvalidRequest`（参数类，不重试）；Region 命中后请求 epoch 与不可变描述（Scheduler 装配固定 `(1,1)`）数值不严格相等才是 `EpochMismatch`（可修正元数据后重试）；无默认 Region/epoch 兜底。
- 验证顺序：header 存在且 CID 匹配 → context/epoch 存在 → wire 必需字段与 oneof、数值可表示（失败 → `InvalidRequest`）→ Region 精确匹配（未注册/0 → `RegionNotFound`）→ epoch 严格相等 → Peer 范围门禁。
- 业务错误（含上述拒绝）放 `ResponseHeader.error` 类型化信封且 gRPC 返回 OK，不携带 execution/result；只有 transport/codec 失败才是 `tonic::Status`。读等待/屏障失败 → `ReadUnavailable`；写未入队或 Raft 追加前确定拒绝 → `NotAdmitted`（确定未生效）；admission 后超时/回执丢失 → `OutcomeUnknown{Timeout|ReplyLost}`（结果未知，不可重放）；未来 revision → `FutureRevision`（以本次 peek 的 C 判定）；越界 key（含 compact_rev_key 等 /registry/ 外单点）→ `KeyOutOfRegion`，admission 前拒绝、不产生写入副作用；无法正规化为单资源视图 → `UnrepresentableRange`（wire 完整且整体落在 Region 范围内的跨资源区间不假定可执行）。服务端内部围栏拒绝不外显：携带旧号的提案经有限换号重提吸收，耗尽后按 `NotAdmitted` 返回。
- Peer 在 admission 前守住所属 Region 的有限区间 [/registry/, /registry0)（Scheduler 装配固定该范围）；本轮不实现 Compact，也不为特殊 key 添加绕过。
- 当前仅支持空数据目录启动，无恢复语义；完整请求路径见[请求生命周期](request-flow.md)。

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

proto/tonic 只在 service 边界：`TryFrom<native::RangeRequest/CasRequest>` 的拒绝面为缺失必需字段/oneof、未知 enum、区间 `end <= start` 与数值不可表示（返回类型化 `native::Error`，InvalidRequest 信封），以及无法正规化为单资源视图的 `UnrepresentableRange` 领域拒绝；业务失败不以 `tonic::Status` 表达。Command 模块不 import proto/tonic。Go 兼容侧的纯参数正规化、结果解码与错误适配在 `client/go/internal/compat`：拆为不依赖身份的参数正规化与路由发现后的身份绑定两阶段（只消费生成 DTO，不 import client/v3），分类确定性优先、再映射 etcd sentinel。
