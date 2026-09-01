# ADR-001：Command 转换与 gRPC 错误边界

## 状态

已接受

## 日期

2026-08-31

## 上下文

Stage 002 将 Kubernetes v1.35.5 实际使用的 etcd v3.6.5 请求转换为协议无关的内部 Command。现有实现存在三处边界不准确：

1. 空消息 `StatusRequest` 通过可能失败的 `TryFrom` 转换，并返回永远不会产生的 `CommandError`；
2. Watch 转换拒绝负 `start_revision`，但缺少该约束与 etcd、Kubernetes 上层 ResourceVersion 语义差异的依据；
3. proto 校验全部位于 gRPC `service/` 适配层，却先构造 `command` 模块中的 `CommandError`，再由未来的 RPC handler 映射成 `tonic::Status`。

内部 Command 不得依赖 proto 或 tonic；协议输入校验和错误编码属于 gRPC 适配层。Watch 是共享双向流，单个 WatchCreate 被拒绝时还需保留后续映射为 canceled `WatchResponse` 的能力，不能因此污染 Command 类型。

## 决定

### Maintenance Status

`StatusRequest` 没有业务字段，不存在失败分支。使用：

```rust
impl From<StatusRequest> for MaintenanceCommand
```

不再为该转换声明伪造的错误类型。

### Watch start revision

继续拒绝 `WatchCreateRequest.start_revision < 0`。

etcd wire API 定义 `start_revision == 0` 或未指定为“从现在开始”。etcd v3.6.5 的 MVCC watch 实现只将 `startRev == 0` 或未来 revision 放入 synced watcher；负 revision 不表示最新，而会进入历史同步/压缩判断。etcd 后续修复进一步明确拒绝负 revision，以避免非法 resync。

Kubernetes 存储层把非正 ResourceVersion 解释为 Most Recent，但在调用 etcd client 时使用 `initialRev + 1`；内部 `-1` 因此会转换成 wire 层的 `start_revision = 0`。两层语义不可混用。

代码中的负 revision 校验必须附带上述官方来源，防止未来误删。

### 错误边界

删除 `command::CommandError`。在 `service/` 中实现的可失败 proto → Command 转换直接使用 `tonic::Status`；当前所有输入拒绝均返回 `Status::invalid_argument`。内部 Command 类型仍不依赖 tonic。

Watch 转换也保留在 gRPC 适配层并返回 `Status`。未来实现 Watch RPC 时，handler 必须区分请求级拒绝与流级失败：请求级 WatchCreate 拒绝应按 etcd 语义编码为 canceled `WatchResponse`，而不是无条件终止共享 stream。

真正来自 MVCC、Raft、Lease 等执行层的失败仍应使用协议无关的领域错误，再由 `service/` 映射为 gRPC 状态或 Watch 响应。

## 考虑的替代方案

### 保留统一 `CommandError`

优点是所有转换使用同一错误类型，测试容易比较。

拒绝原因：当前类型只有 `InvalidArgument(&'static str)`，不携带 gRPC 映射之外的领域信息，却让 `command` 模块拥有仅由 gRPC 输入校验产生的错误。它增加一次机械映射，并模糊协议适配层与内部执行层的职责。

### 所有转换继续使用 `TryFrom`

优点是调用形式一致。

拒绝原因：`StatusRequest` 的转换不会失败，`TryFrom` 错误分支是假状态；`From` 更准确地表达不变量。

### 将负 start revision 解释为最新

优点是看似与 Kubernetes 非正 ResourceVersion 的 Most Recent 语义一致。

拒绝原因：这是不同层级的字段。etcd wire API 以 `0` 表示 now；负 revision 不是受支持的最新读取语义，后续上游修复也明确拒绝它。

## 后果

- `server/src/command.rs` 不再定义或导出转换错误；Command 边界更纯粹。
- KV、Lease、Watch 的转换测试改为断言 `tonic::Code::InvalidArgument`。
- Maintenance Status 测试使用 `From`/`Into`，不再调用 `unwrap`。
- 如果 `server` crate 没有其他 `thiserror` 用途，移除该直接依赖。
- Watch RPC 落地时必须实现请求级取消响应与流级 `Status` 的区分。

## 官方依据

- etcd v3.6.5 `StatusRequest` 为空消息：<https://github.com/etcd-io/etcd/blob/v3.6.5/api/etcdserverpb/rpc.proto#L1179-L1181>
- etcd Watch proto：`start_revision` 未指定表示 now：<https://github.com/etcd-io/etcd/blob/v3.6.5/api/etcdserverpb/rpc.proto#L773-L787>
- etcd v3.6.5 MVCC watch 的 synced 判定：<https://github.com/etcd-io/etcd/blob/v3.6.5/server/storage/mvcc/watchable_store.go#L134-L156>
- etcd 拒绝负 watch revision 的修复：<https://github.com/etcd-io/etcd/commit/afeab20ac5f8e8ff2125d6c8524059572b04b6b2>
- Kubernetes v1.35.5 Most Recent ResourceVersion 计算：<https://github.com/kubernetes/kubernetes/blob/v1.35.5/staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go#L153-L177>
- Kubernetes v1.35.5 通过 `initialRev + 1` 调用 etcd：<https://github.com/kubernetes/kubernetes/blob/v1.35.5/staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go#L345-L388>
- Rust `TryFrom` 用于可能失败的转换：<https://doc.rust-lang.org/std/convert/trait.TryFrom.html>
- Tonic `Status`：<https://docs.rs/tonic/latest/tonic/struct.Status.html>
