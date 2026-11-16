# KubeMeta Go 客户端：etcd 兼容桥接设计

KubeMeta 的 Go module（`github.com/13eholder/KubeMeta/client`）让 Kubernetes 组件按熟悉的 etcd clientv3 编程模型写代码；库内部把调用转换为 KubeMeta 原生 `kubemeta` 协议：`New` 经 Scheduler 发现并绑定集群，普通调用按 key 路由到 Region 后由 Multiple-Raft 语义的 `kubemeta.Kv` 服务执行。调用方全程接触 etcd 形状的类型与错误，不感知 Region 路由细节。

![客户端三层桥接](assets/client-bridge.svg)

## 目录结构

```text
client/go/
├── api/                    # 生成 DTO（不手改）
│   ├── kubemeta/           # 原生协议：meta、error、kv、scheduler + gRPC stub
│   └── v3/
│       ├── mvccpb/         # etcd 派生 KeyValue/Event 消息
│       ├── etcdserverpb/   # etcd 派生请求/响应消息
│       └── v3rpc/rpctypes/ # 手写维护的 etcd 错误面（sentinel）
├── client/v3/              # etcd 形状门面：Config/Client/KV/Txn/Op/Cmp
│   └── kubernetes/         # K8s 场景包装：Get/List/Count/乐观写删
├── internal/compat/        # 适配核心：正规化、结果回编、错误分类与映射
├── generate.sh             # 唯一生成入口（见 docs/proto.md）
└── LICENSE.etcd            # etcd 派生物的 Apache License 2.0 正文
```

## 三层桥接模型

### 门面层 `client/v3`

提供 etcd clientv3 的调用形状声明，并承载连接、集群绑定、路由缓存、有限重试与生命周期：

- `Config` 与 `Client`（仅嵌入 `KV/Lease/Watcher/Maintenance` 四组 K8s 运行时服务接口字段）；
- `KV` 接口只保留 K8s 实际使用的 `Get`/`Txn`/`Compact`；`Txn` 接口提供 `If/Then/Else/Commit` 链式表达；`Get` 与 `Txn.Commit` 是真实实现，`Compact` 与 `Watcher`/`Lease`/`Maintenance` 入口保持显式 panic；
- 请求表达构造器：`OpGet/OpPut/OpDelete` 与 `WithRange/WithPrefix/WithRev/WithLimit/WithCountOnly/WithKeysOnly/WithProgressNotify/WithPrevKV/WithLease` 等选项（`WithPrevKV` 可作为 Watch 选项记录在读 `Op` 上而不进入 `RangeRequest`，用于 `OpPut`/`OpDelete` 时进入请求 DTO 并由 `compat` 正规化显式拒绝）；比较条件 `Version(key)`、`ModRevision(key)` 经 `Compare(cmp, "=", v)` 组装。

`New` 以 `Config.Endpoints` 为 Scheduler 引导地址（`http://host:port` 或 `host:port`，仅 http），在有界发现（默认 5 秒，取 `Context`/`DialTimeout` 更早期限，零值 `Context` 等价 `Background`）内经 `GetMembers` 校验响应并绑定非零 `cluster_id`；失败关闭部分连接，不返回半构造的 `Client`，`Endpoints()` 始终返回引导地址副本（不做端点同步）。

Config 支持矩阵：消费 `Endpoints`、`DialTimeout`、`Context`、`MaxUnaryRetries`、`BackoffWaitBetween`、`Logger`、`LogConfig`；其余字段（`AutoSyncInterval`、`DialKeepAliveTime`、`DialKeepAliveTimeout`、`MaxCallSendMsgSize`、`MaxCallRecvMsgSize`、`TLS`、`Username`、`Password`、`RejectOldCluster`、`DialOptions`、`PermitWithoutStream`、`BackoffJitterFraction`）非零/非空时 `New` 返回具名 unsupported 配置错误，不静默忽略；调用方不能经 `DialOptions` 的 interceptor 隐式重放写。

`Get`/`Txn.Commit` 的执行顺序：compat 阶段一 → 发现完整覆盖目标范围的Region及leader → 经GetStore取得并缓存当前Store业务地址 → compat阶段二绑定真实身份 → 发起数据RPC。地址缓存按实际target和连接实例失效，刷新保留序号水位，迟到查询或旧连接失败不能覆盖、删除或关闭新实例。Store重启换端点后，同一个Client可重新发现；发现侧StoreNotFound在原context、次数与退避预算内等待。不使用默认Region/epoch，越出路由范围在发送前拒绝。

每次调用把原 context 与客户端关闭 context 合并。尝试上限为 1+`MaxUnaryRetries`（零值 3 次总尝试），默认退避 50ms，等待可取消：读的 transport 失败与暂时拒绝在预算内重试；写只重试确定未生效的拒绝（`NotAdmitted`、`NotLeader`、`RegionNotFound`、`RouteMismatch`），已发出的 transport 失败与 `OutcomeUnknown` 保守返回、严禁重放——禁用 gRPC 默认重试，不装重试 interceptor。

`NotLeader` 提示仍指向本次使用的 Store 时刷新该地址，避免陈旧但可达端点造成自重试循环。已经发送的写发生 transport 失败或收到 `OutcomeUnknown` 时，当前调用立即返回且严禁重放，但客户端会消费 `OutcomeUnknown` 中的 leader hint（如 `FORWARD_TO_LEADER`）更新路由缓存，无新 leader hint 时失效旧路由/地址缓存，从而加速后续独立请求收敛。调用方应按结果确定性处理启动、选主和重新登记期间的正常错误。

响应 `cluster_id` 与绑定值不匹配时返回 canonical sentinel `rpctypes.ErrClusterIDMismatch`（经 compat 的身份不匹配路径与 `MapError`；服务端未给出结构化原因时是协议失败，不伪造 sentinel），客户端记 sticky 失败：后续调用直接返回同一 sentinel 且不再发起 RPC，不自动重新绑定，调用方须新建 `Client`。`Close` 幂等，先取消后台与在途等待，再释放 Scheduler 与 Store 的全部连接；`Ctx` 在 `Close` 后结束。各连接关闭异常由 Client 通过配置的 zap 记录为 `connection.close_failed`，继续关闭其余连接，`Close() error` 返回 nil；默认 Nop logger 保持，调用方拥有注入 logger 的 flush/关闭。

### 适配层 `internal/compat`

module 内唯一的纯适配点，只消费生成 DTO、`rpctypes` 与标准 gRPC，不 import `client/v3`，也不执行网络调用、路由发现、缓存或重试循环。请求侧拆为两阶段：不依赖身份的参数正规化（`Normalize*Request`）与路由发现后的身份绑定（`Bind*Request`）。

| 函数 | 方向 | 职责 |
|---|---|---|
| `NormalizeRangeRequest` | 请求·阶段一 | etcd `RangeRequest` → 参数与路由 key/完整有限范围，不接触 header/RegionContext；原生协议表达不了的选项（sort、serializable、revision filters、单零字节无界 range_end）非默认值时显式拒绝，不静默丢弃 |
| `BindRangeRequest` | 请求·阶段二 | 参数 + 真实 header/RegionContext → 原生 `RangeRequest`；身份或 epoch 缺失即拒绝 |
| `NormalizeTxnRequest` | 请求·阶段一 | etcd 受限 `TxnRequest` → 单个同 key 的 CAS 参数（单点 CAS 收敛）；四模板之外的组合显式拒绝 |
| `BindTxnRequest` | 请求·阶段二 | 参数 + 真实 header/RegionContext → 原生单个 `CasRequest`；身份或 epoch 缺失即拒绝 |
| `DecodeRangeResponse` | 响应 | 原生响应 → etcd `RangeResponse`；头字段 cluster/member/revision/term 同次组装（member 取 `store_id`），校验 `count >= len(kvs)`，原生 `RangeResult` 不含 `more`，由 `len(kvs) > 0 && count > int64(len(kvs))` 还原 `RangeResponse.More` |
| `DecodeCasResponse` | 响应 | 原生 CAS 结果 → etcd `TxnResponse`：`AppliedPut`（空消息，无回传 KV）→ `Succeeded=true`；`AppliedDelete`（仅含 `bool deleted`）→ `Succeeded=true` 且按 `deleted` 置 `Deleted` 为 `1` 或 `0`；`FailedNothing` → 空响应列表；`FailedReadCurrent` → 单条 `ResponseRange`（按 `current` 是否存在填 1 或 0 条 KV） |
| `ClassifyError` | 错误 | 原生类型化错误 → 确定性的 Effect/Retry 判定（见下表） |
| `MapError` | 错误 | 原生错误 → 公开兼容错误：有 canonical sentinel 时返回 sentinel（保持 `err == rpctypes.Err*` 可比较），其余用有依据的标准 gRPC status 并保留原生诊断 |

### 生成 DTO 层 `api/**`

两套独立契约：`api/kubemeta` 是 KubeMeta 原生协议；`api/v3` 是 etcd v3.6.5 派生的消息闭包，仅作 DTO 使用，不含服务定义。生成方式见 [proto.md](proto.md)。

## 错误桥接语义

`ClassifyError` 按错误 oneof 变体与结构化字段判定，不解析 message 文本。Effect 表示操作的可观察状态，Retry 是处置建议：

| 原生错误 | Effect | Retry |
|---|---|---|
| `InvalidRequest`（参数/集群不匹配） | 读 ReadOnly / 写 NotApplied | None（集群不匹配返回 `rpctypes.ErrClusterIDMismatch` 并记 sticky 失败，永不重新绑定） |
| `RegionNotFound` / `RouteMismatch`（服务端 `RegionMismatch` / `EpochMismatch` / `KeyOutOfRegion` 统一编码） | 读 ReadOnly / 写 NotApplied | RefreshMetadata（刷新元数据后预算内重试） |
| `NotLeader` | 读 ReadOnly / 写 NotApplied | RefreshMetadata（按 leader hint 或重新发现后预算内重试） |
| `NotAdmitted` | 读 ReadOnly / 写 NotApplied | Temporary |
| `ReadUnavailable` | 读 ReadOnly；写路径收到属于不相容响应 → 保守 Unknown | 读 Temporary / 写 None |
| `FutureRevision` | 读 ReadOnly / 写 NotApplied | None |
| `UnrepresentableRange` | 读 ReadOnly / 写保守 Unknown | None |
| `OutcomeUnknown`（读路径收到） | ReadOnly | Temporary |
| `OutcomeUnknown`（写路径） | **Unknown，严禁重放** | None（消费 leader hint 更新或失效旧路由，加速后续独立请求收敛） |
| `AlreadyBootstrapped` / `AddressOccupied` | 保守值 | None（控制面结果，不对 KV 状态做断言） |
| `StoreNotFound` / `IdExhausted` | 保守值（写恒 Unknown） | None（与 KV 操作不相容的控制面信封，`ClassifyError` 同时返回非 nil 不相容错误） |
| 变体缺失或未知 | 保守值（写恒 Unknown） | 读 Temporary / 写 None |

`MapError` 的公开映射：

| 原生错误 | 公开错误 |
|---|---|
| `InvalidRequest.argument` | gRPC `InvalidArgument` + 原生诊断（空 key 在阶段一 `Normalize*Request` 直接返回 `rpctypes.ErrEmptyKey`） |
| `InvalidRequest.cluster_id_mismatch` | `rpctypes.ErrClusterIDMismatch` |
| `RegionNotFound` | gRPC `Unavailable` |
| `RouteMismatch`（服务端 `RegionMismatch` / `EpochMismatch` / `KeyOutOfRegion`） | gRPC `FailedPrecondition` |
| `NotLeader` | `rpctypes.ErrNotLeader` |
| `NotAdmitted` / `ReadUnavailable` | gRPC `Unavailable` |
| `FutureRevision` | `rpctypes.ErrFutureRev` |
| `UnrepresentableRange` | gRPC `InvalidArgument` + 原生诊断 |
| `OutcomeUnknown`（`TIMEOUT`） | `rpctypes.ErrTimeout`（`codes.Unavailable`） |
| `OutcomeUnknown`（`REPLY_LOST` / `FORWARD_TO_LEADER`） | gRPC `Unavailable`（保留原生诊断，说明写结果未知、可能已生效） |
| 其余/不相容信封 | gRPC `Unknown` 兜底，不编造原因 |


## revision 语义（TSO 切换后）

- 号码与读屏障全部由服务端完成：Go 客户端不取号、不感知 TSO，`KV.Get`/`Txn.Commit` 的行为不变。
- 指定 `revision = R`（正数）读取历史快照：分页全程固定该 R，`Continue` 只移动起点；后续页的响应头 revision 可能更大（为当前值 C），不改变快照内容。
- `revision = 0` 读最新；请求的 R 超过服务端当前 C 时得到 `ErrFutureRev`（不可重试）。
- 响应头 `Header.Revision` 是服务端本次读的当前值 C；KV 内 `CreateRevision`/`ModRevision` 是各自数据的实际写入版本，因发号稀疏可以不相邻，不与 C 混同。

## 依赖边界

```text
client/v3（含 kubernetes） ──┐
                              ├──▶ api/**（生成 DTO + rpctypes）
internal/compat ──────────────┘
```

- `internal/compat` 禁止 import `client/v3`，避免 facade ↔ compat 循环；`kubernetes` 包装只消费 `client/v3` 与 `api/v3/mvccpb`。
- module 依赖保持最小：无 etcd clientv3 runtime、balancer、retry 或认证依赖；运行期仅 protobuf/gRPC/gogo 必要集合。

## 调用面状态

| 入口 | 状态 |
|---|---|
| 类型、接口、选项与结果声明 | 真实实现 |
| `OpGet/OpPut/OpDelete`、`Compare` 等表达构造 | 真实实现 |
| `clientv3.New`（Config 矩阵、Scheduler 有界发现、集群绑定） | 真实实现——失败返回错误，不返回半构造客户端 |
| `KV.Get` / `Txn.Commit`（路由缓存、有限重试、写不重放） | 真实实现——经 Scheduler 与 Store 的真实 gRPC 调用 |
| `Client.Close` / `Client.Ctx` / `Client.Endpoints` | 真实实现——Close 幂等、Ctx 关闭后结束、Endpoints 返回引导地址副本 |
| `compat.Normalize*Request/Bind*Request/Decode*/ClassifyError/MapError` | 真实实现（纯函数） |
| `kubernetes.Interface` 五个方法 | 真实实现（消费门面 KV 调用面） |
| `KV.Compact`、`Watcher`/`Lease`/`Maintenance` 入口 | 调用即 panic——本轮不实现，不返回成功空值、关闭的 channel 或伪 header |

## 使用示例

公开消费视角——用门面构造 etcd 形状的表达：

```go
import (
    "github.com/13eholder/KubeMeta/client/client/v3"
    "github.com/13eholder/KubeMeta/client/client/v3/kubernetes"
)

// etcd 形状的比较条件：ModRevision(key) == 0
cmp := clientv3.Compare(
    clientv3.ModRevision("/registry/pods/default/nginx"), "=", 0)

put := clientv3.OpPut("/registry/pods/default/nginx", payload)

```

K8s 场景使用包装接口（`Get` 的 Revision 恒取响应头当前值；CAS 失败可 `GetOnFailure` 同次回读）：

```go
var kc kubernetes.Interface
res, err := kc.OptimisticPut(ctx, key, value, expectedModRevision,
    kubernetes.PutOptions{GetOnFailure: true})
```

桥接内部视角（module 内，如集成测试）——`internal/compat` 只在 module 内可见，直接构造 DTO 走完整个桥接：

```go
import (
    native "github.com/13eholder/KubeMeta/client/api/kubemeta"
    pb "github.com/13eholder/KubeMeta/client/api/v3/etcdserverpb"
    "github.com/13eholder/KubeMeta/client/internal/compat"
)

key := []byte("/registry/pods/default/nginx")
// etcd 形状 TxnRequest（Create 模板：ModRevision == 0 则 Put）
txn := &pb.TxnRequest{
    Compare: []*pb.Compare{(*pb.Compare)(&cmp)}, // cmp 来自门面的 Compare 构造
    Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{
        RequestPut: &pb.PutRequest{Key: key, Value: []byte("v")},
    }}},
}

// 阶段一：不依赖身份的参数正规化（路由 key 与完整范围由参数读出）
rangeParams, err := compat.NormalizeRangeRequest(rangeDTO)
txnParams, err := compat.NormalizeTxnRequest(txn)

// 阶段二：绑定身份（cluster 与目标 Region/epoch 来自 Scheduler 路由结果）
header := &native.RequestHeader{ClusterId: 1}
regionCtx := &native.RegionContext{RegionId: 1, Epoch: &native.RegionEpoch{
    Version: 1, ConfVer: 1}}
rangeReq, err := compat.BindRangeRequest(rangeParams, header, regionCtx)
casReq, err := compat.BindTxnRequest(txnParams, header, regionCtx)

// 原生响应回编 etcd 形状；错误走分类与映射
// txnResp, decision, err := compat.DecodeCasResponse(casResp, header.ClusterId)
// decision, _ = compat.ClassifyError(compat.OperationWrite, nativeErr)
// public := compat.MapError(nativeErr)
```
