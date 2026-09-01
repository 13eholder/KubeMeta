# Kubernetes v1.35.5 使用的 etcd API 子集

**日期**：2026-08-31
**状态**：应然设计，随 Command 转换实现持续更新
**数据来源**：仓库根目录 [`ref.md`](../../../../ref.md)

## 1. 范围

本系统唯一服务的上层应用是 Kubernetes v1.35.5，协议与行为对标 etcd v3.6.5。根据 Kubernetes 源码、Sonobuoy、density 测试和 etcd-proxy 请求日志，只实现以下 API 子集：

| Service | 对外 RPC 子集 | 内部表示 |
|---|---|---|
| KV | Range、Txn、Compact | `KvCommand::{Range, Txn, Compact}` |
| Watch | WatchCreate、WatchCancel、WatchRequestProgress | `WatchCommand` |
| Lease | LeaseGrant | `LeaseCommand::Grant` |
| Maintenance | Status | `MaintenanceCommand::Status` |
| Cluster | 不使用 | 不定义 Command |
| Auth | 不使用 | 不定义 Command |

KV 的顶层 Put/Delete 不属于 Kubernetes 实际调用子集；它们只作为 Txn success operation 出现。

## 2. KV 子集

### 2.1 Range

保留字段：

- `key`、`range_end`：单点读或前缀范围读；
- `limit`：分页限制；
- `revision`：最新读或指定 revision 快照读；
- `count_only`；
- `keys_only`。

固定约束：

- `sort_order` 必须为 NONE，`sort_target` 必须为 KEY；
- `serializable` 必须为 false，所有读保持 linearizable；
- min/max mod revision 必须为 0；
- min/max create revision 必须为 0；
- key 不能为空；
- `RangeRequest` 转换为 `RangeCommand`，随后包装为 `KvCommand::Range`。
- limit 和 revision 不能为负数。

### 2.2 Txn

Kubernetes 所有写操作收敛为单点 CAS 事务。内部 `TxnCommand.compare` 是必选字段，不使用 `Option`。

只支持四种形状：

| 模板 | Compare | Success | Failure |
|---|---|---|---|
| Create | `ModRevision(key) == 0` | Put | 无 |
| Guaranteed Update | `ModRevision(key) == n`，`n >= 0` | Put | 回读同一个 key 最新值 |
| Delete | `ModRevision(key) == n`，`n > 0` | 单点 Delete | 回读同一个 key 最新值 |
| Version Compare | `Version(key) == v` | Put | 回读同一个 key 最新值 |

GuaranteedUpdate 在 `ignoreNotFound = true` 且 key 尚不存在时仍设置 GetOnFailure，因此会产生 `ModRevision(key) == 0 / Put / Else Get`；该形状必须与无 failure 的 Create 同时支持。

转换约束：

- compare 必须且只能有一个；
- compare result 只能是 EQUAL；
- compare target 只能是 MOD 或 VERSION；
- compare 不能包含 `range_end`；
- success 必须且只能有一个 Put 或单点 Delete；
- success operation 的 key 必须与 compare key 相同；
- failure 只能为空，或者只包含一个同 key 单点 Range；
- failure Range 必须读取最新 revision，且使用 clientv3 `OpGet(key)` 的默认 `limit = 0`；
- 不支持嵌套 Txn；
- 不支持范围删除；
- Put 保留 key、value、lease ID；
- Put 不支持 `prev_kv`、`ignore_value`、`ignore_lease`；
- Delete 内部使用 `DeleteCommand { key }`；除 `key` 外不接受 `range_end` 或 `prev_kv`。

内部 failure 使用 `TxnFailure::Nothing` 或 `TxnFailure::ReadCurrent` 表达，避免把完整 RangeRequest 带入状态机。

### 2.3 Compact

保留 `revision`。Kubernetes 默认每五分钟先 CAS 更新 `compact_rev_key`，再执行 Compact。

转换约束：

- revision 必须大于 0；
- 当前子集不使用 physical compact，因此 `physical` 必须为 false。

## 3. Watch 子集

只支持：

- WatchCreate；
- WatchCancel；
- WatchRequestProgress。

WatchCreate 保留：

- `key`、`range_end`；
- `start_revision`；
- `progress_notify`；
- `prev_kv`。

固定约束：

- key 不能为空；
- start revision 不能为负数；etcd wire API 以 0 表示“从现在开始”，负数不是最新 revision 的特殊值。Kubernetes 存储层的非正 ResourceVersion 会在调用 etcd 时通过 `initialRev + 1` 转换，内部 -1 最终对应 wire 层的 0。依据见 [ADR-001](./docs/adr/ADR-001-command-conversion-boundary.md)。
- filters 必须为空；
- watch ID 必须为 0，由服务端分配；
- fragment 必须为 false；
- WatchCancel 的 watch ID 必须大于或等于 0；etcd watch ID 从 0 开始分配，-1 是客户端未建立 watch 的哨兵值。

`ref.md` 明确列出 Watch/Create、RequestProgress 和关闭 watcher 的需求。进一步核对 etcd v3.6.5 `client/v3/watch.go`：共享 stream 中单个 substream 关闭时会主动发送 `WatchCancelRequest`，因此 Cancel 也属于 Kubernetes 实际使用子集。

`withLeader` 来自 gRPC metadata，不属于 Command 字段。

## 4. Lease 子集

只支持 LeaseGrant：

```rust
LeaseCommand::Grant(LeaseGrantCommand { ttl, id })
```

转换约束：

- TTL 必须大于 0；
- ID 为 0 时由服务端分配，否则保留调用方请求的 ID。

LeaseGrant 不修改 MVCC keyspace，不推进 MVCC revision。

## 5. Maintenance 子集

只支持 Status。`StatusRequest` 无业务字段且转换不会失败，使用 `From<StatusRequest>` 直接转换为：

```rust
MaintenanceCommand::Status
```

Defragment、Hash、HashKV、Snapshot、MoveLeader、Alarm 和 Downgrade 不属于当前 Kubernetes 子集，不为其定义内部 Command。

## 6. 转换层边界

内部 Command 不依赖 proto/tonic。可失败的 `TryFrom<ProtoRequest>` 与不会失败的 `From<ProtoRequest>` 均实现在 `service/` 适配层：

```text
proto request
→ service 层校验支持范围
→ 失败：直接返回 tonic::Status
→ 成功：内部 Command/Query
→ Raft 或 MVCC reader
```

Unary RPC 的转换错误直接使用 `tonic::Status::invalid_argument`，不经过内部 Command 错误类型。Watch 仍须在未来的流 handler 中区分请求级拒绝与流级失败：单个 WatchCreate 被拒绝时按 etcd 语义生成 canceled `WatchResponse`，不应无条件终止共享 stream。完整决策见 [ADR-001](./docs/adr/ADR-001-command-conversion-boundary.md)。

## 7. 验证要求

- 每个受支持形状至少有一个转换成功测试；
- 每类不支持字段或 operation 至少有一个拒绝测试；
- `TxnCommand.compare` 在类型上不可缺失；
- Command 模块不 import proto/tonic；
- `cargo test -p server` 通过；
- LSP 对 `server/src/**/*.rs` 无诊断。
