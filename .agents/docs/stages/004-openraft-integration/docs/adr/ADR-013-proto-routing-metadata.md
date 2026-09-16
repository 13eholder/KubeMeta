# ADR-013：Proto 路由元数据与逐跳节点寻址

## 状态

已接受。本轮协议元数据与当前调用点改造已实现并验收；真实身份、RegionMeta、远端转发及 Go 客户端尚未实现。用户选择的当前范围见 [实施规格](../../spec/adr-interface-integration.md)，证据见 [主代理验收](../../verify/adr-interface-integration.md)。不代表整个 OpenRaft 接入完成。

## 日期

2026-09-14

## 上下文

KubeMeta 面向 multi-raft 演进，需要在请求与响应中区分集群、节点及逻辑 Raft group。现有 `ResponseHeader` 已包含 `cluster_id`、`member_id`、`revision` 和 `raft_term`，缺少 Region 身份；请求也需要携带目标身份。

实际使用时，由 Go 编写的 KubeMeta 客户端向 Kubernetes 提供与 etcd 一致的行为，不要求 Kubernetes 原有 etcd 客户端直接兼容 KubeMeta 的扩展 RPC 协议。

## 决定

### 1. 扩展请求与响应元数据

修改目标为 `proto/protos/etcd/api/etcdserverpb/rpc.proto`：

- 在 `ResponseHeader` 中新增 `region_id`，表示处理请求的逻辑 Raft group。
- 保持 `member_id` 表示具体节点，不将其改成 Raft group 或 Region 副本编号。
- 新增 `RequestHeader`，携带 `cluster_id`、`member_id`、`region_id`，并为请求增加相应 header 字段。
- 用户 2026-09-14 人工修订 proto 后：ResponseHeader 身份三元组占据编号 1～3（region_id=3），revision=4、raft_term=5；此前「保留已有响应字段编号」的约束被该修订取代，与请求编号重排同属 wire 不兼容切换。本 ADR 仍不重新定义 `revision` 的业务含义，也不把它替换成 Raft index。
- 按用户后续要求，RequestHeader 在每个 RPC 输入中作为第一个字段，编号为 1；原请求业务字段编号顺延。该决定取代此前 header=100 的实施方案，属于请求 wire 不兼容切换，必须使用同版生成代码。
- proto 目录不放置测试。协议变更通过正式代码生成与 server 端实际消费行为验证，不维护独立 proto 测试套件。
- 按用户 2026-09-14 验收要求，ResponseHeader 的身份字段 cluster_id、member_id、region_id 连续声明且顺序与 RequestHeader 一致；用户随后人工定稿：region_id 编号定为 3，revision/raft_term 顺延为 4/5，两个 header 的身份字段均为非可选标量，0 表示未指定，显式 0 与缺省不可区分。
- Txn 只在根请求携带路由元数据：整棵请求树在单一 Region 内执行，嵌套 Range/Put/Delete/Txn 的 header 必须缺省（全零）；Service 边界校验整棵树，转换层不为嵌套命令生成路由元数据。

身份含义如下：

| 字段 | 含义 |
|---|---|
| `cluster_id` | 集群身份 |
| `member_id` | 集群内的具体节点身份 |
| `region_id` | 集群内的逻辑 Raft group 身份，同一 group 的不同节点副本使用相同 ID |

Region 不绑定某个节点。`(cluster_id, region_id)` 标识逻辑 group；加上 `member_id` 后可定位其在某个节点上的副本。副本迁移或 leader 变化不改变该 group 的身份。

### 2. 按 RegionMeta 缓存逐跳转发

`RequestHeader.member_id` 约束本次 RPC 的预期接收节点，即当前这一跳的入口节点，不固定整条请求链的最终执行节点。

入口节点执行以下流程：

1. 校验请求中的集群身份及本跳目标节点身份。
2. 根据已有的 `RegionMeta` 缓存，为目标 Region 选择接收节点。
3. 需要转发时，将请求头的 `member_id` 更新为目标节点 ID，再发送请求。
4. 保持 `cluster_id`、`region_id` 和业务请求内容不变。
5. 接收转发的节点重新校验本跳目标身份，并根据自身当前状态判断能否处理目标 Region 的请求。

这里的“更新元数据”指更新转发请求中的目标节点字段，不代表更新 `RegionMeta` 缓存，也不证明缓存仍然有效。不另设一套具有相同用途的内部目标节点字段。

示例：

```text
Go KubeMeta 客户端
  → Member 1：RequestHeader { cluster_id=C, member_id=1, region_id=10 }
  → Member 3：RequestHeader { cluster_id=C, member_id=3, region_id=10 }
```

Member 1 根据缓存将 Region 10 的请求转发给 Member 3；Member 3 不能因为请求头写了自身 ID，就跳过对 Region 当前状态及执行条件的校验。

### 3. 过期路由返回错误

如果缓存将请求转发到已经不适合处理该 Region 请求的节点，接收节点返回明确的内部错误语义，而不是静默成功或改到其他 Region 执行。

需要区分目标节点身份不匹配、节点不再承载 Region、以及节点不满足请求执行条件等情况。具体错误码、错误消息结构、路由刷新机制及重试责任不在本 ADR 中确定。

提交前明确拒绝与提交后结果未知必须区分；转发超时或断连不能被解释成“请求一定没有执行”。

2026-09-16 落地该区分：请求成功进入 OpenRaft admission 之前的拒绝使用
`PeerError::Unavailable`（gRPC `Unavailable`）；admission 之后等待 apply 回执超时或回执通道关闭，
使用 `PeerError::OutcomeUnknown`（gRPC `DeadlineExceeded`）。后者明确表示操作可能已提交，
调用方不得将其解释为“保证未执行”。

### 4. 响应保持逐跳节点身份

`ResponseHeader.member_id` 保持表示向本跳调用方发送响应的节点：

- Member 3 向 Member 1 返回响应时，`member_id=3`。
- Member 1 向客户端返回响应时，`member_id=1`。
- 入口节点调整响应节点身份时，保留实际执行产生的 `region_id`、`revision`、`raft_term` 及业务结果，不根据本地路由缓存重新生成这些执行上下文。

因此，请求与响应的 `member_id` 均描述当前 RPC 这一跳的节点身份，`region_id` 描述贯穿转发过程的逻辑 Raft group。

### 5. Go 客户端承担 etcd 行为适配

由 Go KubeMeta 客户端使用扩展后的协议，并向 Kubernetes 提供与 etcd 一致的行为。不以原生 etcd 客户端能否直接发送扩展字段作为协议设计约束，也不为该目的承诺缺少 RequestHeader 时的兼容路由行为。

这不降低业务语义要求：协议可以扩展，但不能借此改变对 Kubernetes 承诺的 etcd 行为。

## 考虑的替代方案

- **原生 etcd 客户端直接兼容**：不采用；明确由 Go KubeMeta 客户端承担行为适配。
- **转发时固定原始 `member_id`**：不采用；接收节点会与目标身份冲突。采用逐跳更新目标节点的方式。
- **用 `member_id` 表示 Region 或 leader**：不采用；节点身份与逻辑 group 身份分别由 `member_id` 和 `region_id` 表达。

## 后果

- 后续实现需要同步修改 proto、服务端 header 校验与转发处理，以及 Go KubeMeta 客户端。
- RegionMeta 缓存只是路由依据，目标节点仍负责校验自身是否能够处理请求；缓存过期不能导致请求落入错误 Region。
- 初次记录本 ADR 时仅保存讨论；2026-09-14 按用户选定范围完成 proto 扩展、现有 Rust 调用点迁移及无真实身份时的明确拒绝行为。
- 当前字段编号与缺省处理以实施规格为准（身份字段为非可选标量，0 即未指定）；epoch、实际身份、转发循环防护、重试策略和跨 Region 响应仍不属于本轮实现。
- 2026-09-14 按用户验收反馈完成 ResponseHeader 身份字段顺序修正，证据见 [响应头顺序验收](../../verify/response-header-order.md)。
- 2026-09-14 完成用户 proto 定稿的代码适配（任一身份字段非零即拒绝、响应 region_id=0），证据见 [三次修订验收](../../verify/third-revision-acceptance.md)。
- 2026-09-15：`txn_command_meta` 拍平为单层校验（root header + 第一层操作 header）。嵌套 Txn 由 `TxnCommand` 形状校验无条件拒绝，「整棵请求树全零」不变量由两层校验共同保持；可观察差异仅为「带非零路由元数据的嵌套 Txn」从 Unimplemented（路由错误）变为 InvalidArgument（形状错误），集成测试已按新契约更新。
- 2026-09-16：写路径改用 `client_write_ff` 划分 admission 边界；提交前拒绝与提交后结果未知已有不同内部类型和 gRPC 状态码，闭合本 ADR 第 3 节。
