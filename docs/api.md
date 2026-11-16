# KubeMeta API 子集与参数要求

KubeMeta 对外提供 Kubernetes 实际使用的 etcd v3.6.5 API 子集：KV 读取与单点乐观并发写。数据面以原生服务 `kubemeta.Kv`（Range、CompareAndMutate）暴露；etcd 形状的调用经 Go 桥接层转换（见 [client.md](client.md)）。协议定义见 [proto.md](proto.md)。

## 支持的 API

| etcd 调用形状 | 原生 RPC | 用途 |
|---|---|---|
| `KV.Get`（点读 / 前缀 / 区间列表） | `kubemeta.Kv.Range` | 读取对象与列表，支持 `limit`、`keys_only`、`count_only`、指定 revision |
| `KV.Txn`（受限事务，四种模板） | `kubemeta.Kv.CompareAndMutate` | 单 key 乐观并发 Put / Delete（创建、保证更新、条件删除、版本比较） |

顶层 `KV.Put` / `KV.DeleteRange` 不在子集内——写一律经 CompareAndMutate 的 mutation 表达。`Compact`、`Watch`、`Lease`、`Maintenance` 的服务端 RPC 均未提供（仅在 Go 兼容侧保留源码级消息与接口声明，调用即 panic）；集群成员管理与 `Auth` 不在本系统子集内，服务端与客户端均不提供协议或接口。

## 公共请求要求

每个请求携带 `RequestHeader` 与 `RegionContext`，校验按下列顺序进行：

| 字段 | 要求 | 不满足时 |
|---|---|---|
| `header.cluster_id` | 与服务端 cluster_id 严格相等 | `InvalidRequest.cluster_id_mismatch`（永久拒绝） |
| `context.region_id` | 非零且已注册 | `RegionNotFound` |
| `context.epoch` | 必填，与服务端 Region 描述数值严格相等（当前恒为 version=1、conf_ver=1） | 缺失为 `InvalidRequest`；数值不等在服务端内部判为 `EpochMismatch`，原生 wire 信封统一返回 `RouteMismatch` |

无默认 Region 或 epoch 兜底，缺失即拒绝。

## Range 参数要求

服务端在 wire 层校验下列要求；空 key、负 revision/limit 等业务形状由 Go 桥接层在发出请求前独占拒绝（职责划分见 [api-subset](../.agents/docs/architecture/api-subset.md)）。

| 参数 | 服务端要求 | 不满足时 |
|---|---|---|
| `range.kind` | `PointKey(key)` 或 `Interval{start_key, end_key}` 二选一，必填 | `InvalidRequest`（field: range） |
| 区间 `end_key` | 必填：无上界的区间请求被拒绝（不支持无界扫描）；且 `start_key < end_key`、可正规化为合法单资源视图 | 结构缺失或 `end_key <= start_key` 为 `InvalidRequest`（field: range.interval）；无法正规化为单资源视图为 `UnrepresentableRange` |
| `limit` | `i64` 到 `usize` 可表示 | `InvalidRequest`（field: limit） |
| `revision` | `0` 表示读最新（目标为服务端本次新鲜 peek 的当前值 C）；正数 R ≤ C 为历史快照目标，分页全程固定该 R；R > C 返回 `FutureRevision`；负值不在服务端拒绝面，原样透传并返回空结果。成功响应头 revision 为 C，KV 的 create/mod revision 为各自实际数据版本，三者不混同 | `FutureRevision` |
| `keys_only` / `count_only` | 任意组合可用；原生 `RangeResult` 仅返回当前页 `kvs` 与匹配总数 `count`（不含 `more`，Go 桥接层由 `len(kvs) > 0 && count > len(kvs)` 还原 `RangeResponse.More`） | — |

## CompareAndMutate 参数要求

单 key CAS：条件成立执行 mutation 并返回 `Applied` 分支——写成功不回传写入前后的 `KeyValue`（`AppliedPut` 为空消息，`AppliedDelete` 仅含 `bool deleted` 布尔标志表示目标 key 原本是否存在并被删除）；条件不成立执行 failure 分支并返回 `Failed` 分支（`FailedNothing` 为空消息，`FailedReadCurrent` 按需携带当前 `KeyValue` 或为空）。服务端校验 wire 完整性；四模板组合矩阵由 Go 桥接层独占校验。

| 参数 | 服务端要求 | 不满足时 |
|---|---|---|
| `condition.kind` | `mod_revision` 或 `version` 单选，必填 | `InvalidRequest`（field: condition） |
| `mutation.kind` | `put_value` 或 `delete` 单选，必填 | `InvalidRequest`（field: mutation） |
| `failure` | `NOTHING` 或 `READ_CURRENT` | `InvalidRequest`（field: failure） |

协议支持四种模板组合（矩阵校验归 Go 桥接层）：

| 模板 | condition | mutation | failure | 语义 |
|---|---|---|---|---|
| Create | `mod_revision == 0` | put | `NOTHING` | 仅当 key 不存在时写入 |
| Guaranteed Update | `mod_revision == n`（n ≥ 0） | put | `READ_CURRENT` | 基于已知 revision 的更新，失败回读当前值 |
| Delete | `mod_revision == n`（n > 0） | delete | `READ_CURRENT` | 仅当 key 存在且 revision 匹配时删除 |
| Version Compare | `version == v` | put | `READ_CURRENT` | 按对象版本号更新 |

## Key range 要求

服务按 Region 划分 key 空间。region_id 由 Scheduler 在整套冷启动时动态分配（不固定为 1），当前固定区间覆盖半开区间 `[/registry/, /registry0)`，即全部 `/registry/` 前缀的 Kubernetes 对象 key。请求的 key 必须落在目标 Region 的区间内，判定在 admission 之前执行，越界拒绝不产生任何读取进入或写入副作用：

| 请求形状 | 判定 |
|---|---|
| 点查（PointKey，含 CAS 的 key） | `region.start <= key < region.end` |
| 区间（Interval） | `[start_key, end_key)` 完整包含于 `[region.start, region.end)` |

越界（含 `/registry/` 之外的任何 key）或目标副本 Region 身份不匹配在服务端内部细分为 `KeyOutOfRegion` / `RegionMismatch`，在原生 wire 信封层统一归入 `RouteMismatch`。

### Kubernetes 的 key 形状与访问模式

Kubernetes 对象的 key 全部位于 `/registry/` 前缀之下，主要分三类形态；单资源正规化按 `/registry/` 之后的第一段是否包含点号（`.`）识别资源根——第一段不含点号时直接取 `/registry/<资源>/`（如内置 `deployments` 实际位于 `/registry/deployments/<命名空间>/<名字>`，无 `apps/` 段；不含点号的两段前缀 `/registry/apps/deployments/` 会被单资源正规化直接拒绝），第一段含点号时取 `/registry/<组>/<资源>/` 两段：

| 形态 | key 结构 | 示例 | 访问模式 |
|---|---|---|---|
| 内置无组前缀资源 | `/registry/<资源>/[<命名空间>/]<名字>` | `/registry/pods/default/nginx`、`/registry/deployments/default/nginx` | List：前缀扫描 `/registry/pods/` 或命名空间子前缀；Get：精确点读；写删：同 key CAS |
| 带 API 组资源（第一段必含点号） | `/registry/<含点号组名>/<资源>/[<命名空间>/]<名字>` | `/registry/apiregistration.k8s.io/apiservices/<名字>`、`/registry/example.com/widgets/<命名空间>/<名字>` | 同上，资源根前缀为 `/registry/<含点号组名>/<资源>/` |
| 控制面状态与范围分配键 | `/registry/<系统状态键>` | `/registry/health`、`/registry/masterleases/<ip>`、`/registry/ranges/servicenodeports` | 精确点读、系统前缀扫描或单键 CAS |

## 从 etcd 形状到原生请求的正规化模式

Go 桥接层把 etcd 调用形状转换为原生请求，转换是纯函数、字段直接借用不拷贝：

| etcd 调用 | 原生形状 |
|---|---|
| Get 精确 key（`range_end` 为空） | `PointKey(key)` |
| List 前缀扫描（etcd 客户端将前缀展开为 `[key, 上界)` 区间） | `Interval{start_key, end_key}` |
| 显式 `WithRange(key, end)` | `Interval{start_key, end_key}` |
| `range_end` 为单零字节（etcd 无界 sentinel） | 拒绝：原生有限区间无法表达 |
| Txn 四模板（见上节矩阵） | `CasRequest`（condition/mutation/failure 一一对应） |

`revision`、`limit`、`keys_only`、`count_only` 原样透传。下列非默认选项会被桥接层以 etcd 兼容错误显式拒绝，不静默降级：Range 的 `sort_order != NONE`、`sort_target != KEY`、`serializable = true`、mod/create revision 过滤非零；Txn 的嵌套事务、范围删除、多个 success/failure 操作、`prev_kv`、`ignore_value`、`ignore_lease`；compare 必须恰为一个 `EQUAL`，target 限 `MOD` / `VERSION`。详见 [client.md](client.md) 适配层说明。

