# API 子集：Kubernetes v1.35.5 实际使用的 etcd v3.6.5 调用面

**来源**：提升自 Stage 002 `API-SUBSET.md`（证据：Kubernetes 源码、Sonobuoy、density 测试、etcd-proxy 请求日志）
**最后核实**：2026-10-11（Stage 009 原生协议切换：数据面改为 kubemeta.v1.Kv，旧 etcd wire 服务删除；Go 兼容产物为源码级声明）

## 目标范围与当前状态

下表的目标调用面不等于当前已可用能力。当前数据面 wire 为原生 `kubemeta.v1.Kv`（Range、CompareAndMutate），已接通单节点业务路径并以 `ResponseHeader.error` 表达业务错误；旧 etcd wire 服务（etcdserverpb 的 Range/Txn/Watch/Lease/Maintenance）与转换路径已在 Stage 009 删除，不存在双协议或 fallback。

| Service | 目标 RPC / 消息子集 | 内部表示 | 当前实现状态 |
|---|---|---|---|
| KV（native Kv） | Range、CompareAndMutate | `RangeCommand`、`TxnCommand` | 原生 RPC 与单节点业务路径已接通 |
| KV | Compact | `CompactCommand`（类型预留） | 服务端无 RPC；不实现，`compact_rev_key` 不放行 |
| Watch / Lease / Maintenance | K8s 实际使用的消息子集 | 无 Command | 服务端无 RPC；仅 Go 兼容侧消息/ABI 源码声明（client/go，源码级，不可用入口明确 panic） |
| Scheduler | 13 RPC | 无 | 仅 schema（kubemetapb/scheduler.proto），无 handler/运行 |
| Cluster / Auth | 不使用 | 不定义 Command | 不属于目标子集 |

KV 顶层 Put/DeleteRange 不属于 Kubernetes 实际调用子集；Put/单点 Delete 只作为 CompareAndMutate 的 mutation 出现。下述字段约束描述请求形状边界，不承诺未实现 RPC 的运行行为。

## 当前请求头与错误边界

- 数据面请求必需原生 `RequestHeader{cluster_id}` 与 `RegionContext{region_id, epoch}`；cluster_id 与节点 `StoreMeta` 严格相等，不符为 `InvalidRequest.cluster_id_mismatch`（参数类、永久拒绝，不透明切集群）；RegionContext 或其 epoch 缺失为 `InvalidRequest`（参数类，不重试）；Region 命中后请求 epoch 与不可变描述（初始 (1,1)）数值不严格相等才是 `EpochMismatch`（可修正元数据后重试）；无默认 Region/epoch 兜底。
- 验证顺序：header 存在且 CID 匹配 → context/epoch 存在 → 业务形状 → Region 精确匹配（未注册/0 → `RegionNotFound`）→ epoch 严格相等 → Peer 范围门禁。
- 业务错误（含上述拒绝）放 `ResponseHeader.error` 类型化信封且 gRPC 返回 OK，不携带 execution/result；只有 transport/codec 失败才是 `tonic::Status`。读等待/屏障失败 → `ReadUnavailable`；写未入队或 Raft 追加前确定拒绝 → `NotAdmitted`（确定未生效）；admission 后超时/回执丢失 → `OutcomeUnknown{Timeout|ReplyLost}`（结果未知，不可重放）；未来 revision → `FutureRevision`；越界 key（含 compact_rev_key 等 /registry/ 外单点）→ `KeyOutOfRegion`，admission 前拒绝、不产生写入副作用。
- Peer 在 admission 前守住所属 Region 的有限区间 [/registry/, /registry0)；本轮不实现 Compact，也不为特殊 key 添加绕过。
- 当前仅支持空数据目录启动，无恢复语义；完整请求路径见[请求生命周期](request-flow.md)。

## KV 约束要点

- **Range**：`sort_order=NONE`、`sort_target=KEY`、`serializable=false`（所有读 linearizable）、min/max mod/create revision 必须为 0、key 非空、limit/revision 非负。
- **Txn**：所有写收敛为单点 CAS。`compare` 必选且只有一个，result 只能 EQUAL，target 只能 MOD 或 VERSION；success 只有一个同 key 的 Put 或单点 Delete；failure 为空或一个同 key 最新值 Range。四种合法形状：

  | 模板 | Compare | Success | Failure |
  |---|---|---|---|
  | Create | `ModRevision(key) == 0` | Put | 无 |
  | Guaranteed Update | `ModRevision(key) == n`（n ≥ 0） | Put | 回读同 key 最新值 |
  | Delete | `ModRevision(key) == n`（n > 0） | 单点 Delete | 回读同 key 最新值 |
  | Version Compare | `Version(key) == v` | Put | 回读同 key 最新值 |

  拒绝：嵌套 Txn、范围删除、多 success/failure operation、`prev_kv`、`ignore_value`、`ignore_lease`。
- **Compact**：revision > 0，`physical=false`。

## Watch / Lease / Maintenance 约束要点

- WatchCreate：key 非空、`start_revision ≥ 0`（wire 层 0 表示"从现在开始"，负数不是特殊值）、filters 空、watch ID=0（服务端分配）、`fragment=false`；WatchCancel 的 watch ID ≥ 0。
- LeaseGrant：TTL > 0；ID=0 由服务端分配。LeaseGrant 不修改 MVCC keyspace、不推进 revision。
- Maintenance 仅 Status；Defragment/Hash/HashKV/Snapshot/MoveLeader/Alarm/Downgrade 不定义 Command。

## 转换层边界

proto/tonic 只在 service 边界：`TryFrom<native::RangeRequest/CasRequest>` 转换失败返回类型化 `native::Error`（InvalidRequest 信封），不再以 `tonic::Status` 表达业务失败。Command 模块不 import proto/tonic。Go 兼容侧的纯正规化/结果/错误适配在 `client/go/internal/compat`（只消费生成 DTO，不 import client/v3），分类确定性优先、再映射 etcd sentinel。
