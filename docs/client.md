# KubeMeta Go 客户端：etcd 兼容桥接设计

KubeMeta 的 Go module（`github.com/13eholder/KubeMeta/client`）让 Kubernetes 组件按熟悉的 etcd clientv3 编程模型写代码；库内部把调用转换为 KubeMeta 原生 `kubemeta` 协议，经 Multiple-Raft 语义的 `kubemeta.Kv` 服务执行。调用方全程接触 etcd 形状的类型与错误，不感知 Region 路由细节。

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

提供 etcd clientv3 的调用形状声明：

- `Config` 与 `Client`（嵌入 `Cluster/KV/Lease/Watcher/Maintenance` 接口字段）；
- `KV` 接口只保留 K8s 实际使用的 `Get`/`Txn`/`Compact`；`Txn` 接口提供 `If/Then/Else/Commit` 链式表达；
- 请求表达构造器：`OpGet/OpPut/OpDelete` 与 `WithRange/WithPrefix/WithRev/WithLimit` 等选项；比较条件 `Version(key)`、`ModRevision(key)` 经 `Compare(cmp, "=", v)` 组装。

### 适配层 `internal/compat`

module 内唯一的纯适配点，只消费生成 DTO、`rpctypes` 与标准 gRPC，不 import `client/v3`，也不执行网络调用、路由发现、缓存或重试循环。

| 函数 | 方向 | 职责 |
|---|---|---|
| `NormalizeRange` | 请求 | etcd `RangeRequest` → 原生 `RangeRequest`；身份（header/region/epoch）由调用者绑定，缺失即拒绝；原生协议表达不了的选项（sort、serializable、revision filters、单零字节无界 range_end）非默认值时显式拒绝，不静默丢弃 |
| `NormalizeTxn` | 请求 | etcd 受限 `TxnRequest` → 原生单个 `CasRequest`（单 key CAS 收敛） |
| `DecodeRangeResponse` | 响应 | 原生响应 → etcd `RangeResponse`；头字段 cluster/member/revision/term 同次组装，member 取 store_id |
| `DecodeCasResponse` | 响应 | 原生 CAS 结果 → etcd `TxnResponse`（Applied*/Failed* 按领域分支编码） |
| `ClassifyError` | 错误 | 原生类型化错误 → 确定性的 Effect/Retry 判定（见下表） |
| `MapError` | 错误 | 原生错误 → 公开兼容错误：有 canonical sentinel 时返回 sentinel（保持 `err == rpctypes.Err*` 可比较），其余用有依据的标准 gRPC status 并保留原生诊断 |

### 生成 DTO 层 `api/**`

两套独立契约：`api/kubemeta` 是 KubeMeta 原生协议；`api/v3` 是 etcd v3.6.5 派生的消息闭包，仅作 DTO 使用，不含服务定义。生成方式见 [proto.md](proto.md)。

## 错误桥接语义

`ClassifyError` 按错误 oneof 变体与结构化字段判定，不解析 message 文本。Effect 表示操作的可观察状态，Retry 是处置建议：

| 原生错误 | Effect | Retry |
|---|---|---|
| `InvalidRequest`（参数/集群不匹配） | 读 ReadOnly / 写 NotApplied | None（集群不匹配永不重新绑定） |
| `RegionNotFound` / `RegionMismatch` / `EpochMismatch` / `KeyOutOfRegion` | 读 ReadOnly / 写 NotApplied | RefreshMetadata（刷新元数据后预算内重试） |
| `NotAdmitted` | 读 ReadOnly / 写 NotApplied | Temporary |
| `ReadUnavailable` | 读 ReadOnly；写路径收到属于不相容响应 → 保守 Unknown | 读 Temporary |
| `FutureRevision` | 读 ReadOnly / 写 NotApplied | None |
| `OutcomeUnknown`（读路径收到） | ReadOnly | Temporary |
| `OutcomeUnknown`（写路径） | **Unknown，不得重放** | None |
| `AlreadyBootstrapped` / `AddressOccupied` | 保守值 | None（控制面结果，不对 KV 状态做断言） |
| 变体缺失或未知 | 保守值（写恒 Unknown） | — |

`MapError` 的公开映射：

| 原生错误 | 公开错误 |
|---|---|
| `InvalidRequest.argument`（field == "key"） | `rpctypes.ErrEmptyKey` |
| `InvalidRequest.argument`（其余） | gRPC `InvalidArgument` + 原生诊断 |
| `InvalidRequest.cluster_id_mismatch` | `rpctypes.ErrClusterIDMismatch` |
| `RegionNotFound` | gRPC `Unavailable` |
| `RegionMismatch` / `EpochMismatch` / `KeyOutOfRegion` | gRPC `FailedPrecondition` |
| `NotAdmitted` / `ReadUnavailable` | gRPC `Unavailable` |
| `FutureRevision` | `rpctypes.ErrFutureRev` |
| `OutcomeUnknown`（Timeout） | gRPC `DeadlineExceeded`（保留原生诊断） |
| `OutcomeUnknown`（ReplyLost） | gRPC `Unknown`，说明可能已生效 |
| 其余/不相容信封 | gRPC `Unknown` 兜底，不编造原因 |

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
| `compat.Normalize*/Decode*/ClassifyError/MapError` | 真实实现（纯函数） |
| `kubernetes.Interface` 五个方法 | 真实实现（消费门面 KV 调用面） |
| `clientv3.New` / `Client.Close` / 网络执行类入口 | 调用即 panic——本 module 无拨号、端点同步与连接生命周期 runtime，不返回部分构造的客户端 |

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

// 绑定身份（cluster 与目标 Region/epoch 由调用者提供），正规化为原生 CAS
header := &native.RequestHeader{ClusterId: 1}
regionCtx := &native.RegionContext{RegionId: 1, Epoch: &native.RegionEpoch{
    Version: 1, ConfVer: 1}}
casReq, err := compat.NormalizeTxn(txn, header, regionCtx)

// 原生响应回编 etcd 形状；错误走分类与映射
// txnResp, decision, err := compat.DecodeCasResponse(casResp, header.ClusterId)
// decision, _ = compat.ClassifyError(compat.OperationWrite, nativeErr)
// public := compat.MapError(nativeErr)
```
