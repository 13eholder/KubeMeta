# etcd Go 客户端：精简调用面与错误转换边界

## 适用范围与证据

- 适用版本：etcd v3.6.5；本文只记录客户端源码事实，不批准 KubeMeta 的接口、协议或迁移方案。
- 核实日期：2026-10-11。
- 核实方法：直接读取上游 v3.6.5 标签下的源码，并对照本地 etcd 工作区对应文件。未执行运行时实验，不据此承诺 KubeMeta 已实现相同语义。

## Kubernetes 窄入口不等于独立传输客户端

**源码事实**：`client/v3/kubernetes/interface.go` 的 `Interface` 只有 Get、List、Count、OptimisticPut、OptimisticDelete 五个方法。List 的 Continue 是最后一个 key 追加 `\x00`；返回的 Count 表示前缀下的总数，不因 limit 截断。`PutOptions.LeaseID` 仍引用 `clientv3.LeaseID`。

**源码事实**：`client/v3/kubernetes/client.go` 的 `Client` 嵌入 `*clientv3.Client`，`New` 调用 `clientv3.New`；读取使用其 KV 接口，乐观写使用通用 Txn builder。乐观写 compare 失败时的回读通过同一次 Txn 的 Else 分支执行，不是随后另发 Get。实现中成功写不填充 `PutResponse.KV`，不能仅凭接口字段注释承诺成功响应总携带新值。

**工程影响**：这五个方法可以作为精简调用面的来源，但直接复制实现仍会带入完整 etcd 客户端。原生 KubeMeta 传输需要替换该依赖；替换表达形式不能把原子 compare/写入/失败回读拆成多个独立 RPC。

来源：

- https://github.com/etcd-io/etcd/blob/v3.6.5/client/v3/kubernetes/interface.go ：`Interface`、`ListOptions`、`ListResponse`、`PutOptions`。
- https://github.com/etcd-io/etcd/blob/v3.6.5/client/v3/kubernetes/client.go ：`Client`、`New`、`List`、`OptimisticPut`、`OptimisticDelete`。

## 上游错误文本映射不能充当原生错误判定

**源码事实**：`api/v3rpc/rpctypes/error.go` 定义 gRPC 错误及客户端错误常量；`EtcdError` 保存 gRPC code 和描述。`Error` 通过 `ErrorDesc` 得到描述，再查询 `errStringToError`；该转换不是读取 KubeMeta 的结构化错误类型。未匹配的错误原样返回。

**工程影响**：KubeMeta 若使用独立错误协议，应由客户端根据原生错误变体显式选择对应的兼容错误，而非让 Rust 仿造 etcd 文本，或依靠文本反推重试安全性。哪些原生错误允许重试、哪些映射为兼容类别，必须由 KubeMeta 契约另行裁定；上游错误常量本身不证明写请求未生效。

来源：

- https://github.com/etcd-io/etcd/blob/v3.6.5/api/v3rpc/rpctypes/error.go ：`EtcdError`、`Error`、`ErrorDesc`、`errStringToError`。

## Kubernetes journal 使用当前单点 Version CAS 子集

**适用版本**：Kubernetes v1.35.5，配套目标 etcd API v3.6.5。2026-10-11 直接读取上游标签下的 `storage/etcd3/compact.go::Compact`，并对照本地 etcd 的 OpGet/OpPut/Compare/Version 构造和 KubeMeta 当前转换器；没有执行 compactor 运行实验。

**源码事实**：journal key 为 `compact_rev_key`。Compact 函数构造单层 Txn：一个 `Version(key)==expectVersion` Compare；success 一个同 key 的 `OpPut(key, strconv.FormatInt(rev, 10))`；failure 一个同 key 的无 options OpGet。没有嵌套、多 key、多 operation、lease、prev_kv、范围、排序或历史读取 options。compare 失败取同次事务 Range 的 Version/Value；当前 revision 取外层 Header.Revision。CAS 成功且 rev 非零后才另调用 client.Compact；rev=0 时不会调用 Compact RPC。

**源码事实**：etcd `OpGet`、`OpPut` 用给定 key/value 和零值其他字段构造，无 options 不会修改它们；Compare 的等号对应 EQUAL，Version 对应 VERSION/int64。KubeMeta `service/kv/convert.rs` 已接受 `IfVersion + Put + ReadCurrent`，以及上述默认参数。

**工程影响**：必要 Txn 链式语法可以精简成现有单点 CAS，不需要通用事务执行器或原生通用操作树。这个结论仅覆盖事务形状：KubeMeta 当前生产 Region `[/registry/, /registry0)` 不覆盖 `compact_rev_key`，本轮用户要求保留此范围且不实现 Compact，不能据此宣称 journal/compactor 当前可运行。

来源：

- https://github.com/kubernetes/kubernetes/blob/v1.35.5/staging/src/k8s.io/apiserver/pkg/storage/etcd3/compact.go ：`compactRevKey`、`Compact`。
- https://github.com/etcd-io/etcd/blob/v3.6.5/client/v3/op.go ：`OpGet`、`OpPut`、`applyOpts`；本次核实本地对应源码。
- https://github.com/etcd-io/etcd/blob/v3.6.5/client/v3/compare.go ：`Compare`、`Version`；本次核实本地对应源码。

## Go 生成器与历史读取包装的固定版本事实

2026-10-11 直接重读官方 v3.6.5 的 `client/v3/kubernetes/client.go`、`interface.go` 与 `api/go.mod`，并对照本地对应文件和 `scripts/genproto.sh`。这是源码/依赖核实，不是编译或运行实验。

**源码事实**：`kubernetes.Client` 除匿名嵌入 `*clientv3.Client` 外，还公开 `Kubernetes Interface` 字段，New 将该字段设为自己。Get/List 的包装 Revision 直接取 RangeResponse.Header.Revision，不因 opts.Revision 指定历史版本而替换为请求值。OptimisticPut/Delete 成功时包装 KV 不从写后数据填充；只有失败且 GetOnFailure 时从 Txn 的失败 Range 结果读取。

**源码事实**：v3.6.5 api/go.mod 固定 gogo/protobuf v1.3.2；本地对应 genproto.sh 通过 protoc-gen-gofast 生成 Go 消息，保留 gogo options。直接改用现代 generator 不能未经编译证明就承诺 public Go 字段/enum/oneof 完全一致；原生和兼容生成可以有不同工具来源，但同一兼容类型不能出现两份相冲突 descriptor。

**工程影响**：必要 drop-in 闭包须包含 Kubernetes 字段/方法提升，历史请求版本与实际返回 Header revision 分开。兼容生成的字段形状必须保留上游来源并以真实调用者编译核实，不能只比较 protobuf wire 或字段数量。

来源：

- https://github.com/etcd-io/etcd/blob/v3.6.5/client/v3/kubernetes/client.go ：Client、New、Get、List、OptimisticPut、OptimisticDelete。
- https://github.com/etcd-io/etcd/blob/v3.6.5/api/go.mod ：gogo/protobuf 依赖。
- https://github.com/etcd-io/etcd/blob/v3.6.5/scripts/genproto.sh ：gofast 生成段；本次读取本地对应脚本，未逐字比对整个上游标签树。

## grpc-go 共享连接的关闭边界

**适用条件**：自研 Go Client 当前固定 grpc-go v1.65.0。2026-10-31 读取该标签源码，并核对本地 `client/go/go.mod`；下面区分库事实、实际观察与工程推论。

**源码事实**：`ClientConn.Close` 将整个连接置为 Shutdown，关闭 resolver、picker、balancer，并 teardown 所有 addrConn。HTTP/2 transport 的 Close 取出全部 activeStreams，关闭底层连接，并以 Unavailable 结束这些流；Close 的作用域是共享连接，不是发起 Close 的单次调用。

**实际观察**：针对真实三 Store 集群，主动取消一次已预热连接上的公开 Get，原客户端错误地关闭了共享 ClientConn；回归直接观察到 Shutdown。修正后，同一真实集群上的回归确认 Get/Txn 主动取消均保留原连接，随后独立 CAS/Range 成功，业务值的首次写入 version 为1；具体行为由[请求生命周期](../architecture/request-flow.md#go-client-发现与请求路径)维护。

**工程推论**：不能把单个调用方的取消当作连接不可用证据，否则同连接上无关写的回执也可能中断。地址替换退休连接时同样要按实际实例核对引用，关闭操作放在缓存锁外。

证据：

- https://github.com/grpc/grpc-go/blob/v1.65.0/clientconn.go#L1115-L1168 ：`ClientConn.Close`。
- https://github.com/grpc/grpc-go/blob/v1.65.0/internal/transport/http2_client.go#L985-L1031 ：HTTP/2 transport `Close`。
