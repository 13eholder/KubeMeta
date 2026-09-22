# API 子集：Kubernetes v1.35.5 实际使用的 etcd v3.6.5 调用面

**来源**：提升自 Stage 002 `API-SUBSET.md`（证据：Kubernetes 源码、Sonobuoy、density 测试、etcd-proxy 请求日志）
**最后核实**：2026-09-22（核对当前请求头、范围门禁与错误映射）

## 目标范围与当前状态

下表的目标调用面不等于当前已可用能力。Range/Txn 已接通单节点业务路径；其他列为“仅有转换”的 RPC 当前处理函数直接返回 `Unimplemented`，不会因转换器存在而执行校验或业务。

| Service | 目标 RPC / 消息子集 | 内部表示 | 当前实现状态 |
|---|---|---|---|
| KV | Range、Txn | `RangeCommand`、`TxnCommand` | 转换及单节点业务路径已接通 |
| KV | Compact | `CompactCommand` | 仅有转换；RPC 返回 `Unimplemented` |
| Watch | Watch RPC 内的 Create、Cancel、RequestProgress 消息 | `WatchCommand` | 仅有转换；Watch RPC 返回 `Unimplemented` |
| Lease | LeaseGrant | `LeaseCommand::Grant` | 仅有转换；RPC 返回 `Unimplemented` |
| Maintenance | Status | `MaintenanceCommand::Status` | 仅有转换；RPC 返回 `Unimplemented` |
| Cluster | 不使用 | 不定义 Command | 不属于目标子集 |
| Auth | 不使用 | 不定义 Command | 不属于目标子集 |

KV 顶层 Put/DeleteRange 不属于 Kubernetes 实际调用子集，当前 RPC 返回 `Unimplemented`；Put/单点 Delete 只作为 Txn success operation 出现。下述字段约束描述转换器接受的形状，不承诺尚未实现 RPC 的运行行为。

## 当前请求头与错误边界

- 当前接入前提是自研原生客户端显式指定非零 `region_id`；此处记录现有行为，长期兼容性层次与承诺待用户另行裁决。
- Range/Txn 入口将根请求头纯转换为 `CommandMeta`，不做身份校验；Router 精确匹配 Region，无 `0` 号默认路由。
- 在业务形状合法的前提下，Region 缺失、0、未注册 → `Unavailable`；根头的 cluster/member 与嵌套操作头未读即忽略。业务形状非法 → `InvalidArgument`，不能把上述未读字段自行补成校验项。
- Peer 在 admission 前守住所属 Region 的有限区间：生产唯一 Region 1 覆盖 [/registry/, /registry0)，点查要求 start <= key < end，区间要求完整包含；越界 key（含 compact_rev_key 等 /registry/ 外单点）→ `FailedPrecondition`，不裁剪、不转发、不产生写入副作用。本轮不实现 Compact，也不为特殊 key 添加绕过。
- 写 admission 后超时/回执丢失 → `DeadlineExceeded`，结果可能已提交；未入队或原生确定拒绝 → `Unavailable`。未来 revision → `OutOfRange`，内部 Region 不匹配 → `Internal`。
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

`TryFrom<ProtoRequest>` / `From<ProtoRequest>` 全部实现在 `service/` 适配层；转换失败直接返回 `tonic::Status`，不进入内部 Command 错误类型。Command 模块不 import proto/tonic。
