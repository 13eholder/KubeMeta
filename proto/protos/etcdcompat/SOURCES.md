# etcdcompat：兼容源来源与裁剪记录

本目录存放 Go 兼容路径（`github.com/13eholder/KubeMeta/client/api/v3/{mvccpb,etcdserverpb}`）的**唯一输入 schema**。
生成入口是 `client/go/generate.sh`，module/工具/生成物总记录见 [client/go/SOURCES.md](../../../client/go/SOURCES.md)。

**当前状态**：TASK-004 已落库 `mvcc.proto`、`kv.proto`（2026-10-11，逐字取自素材 §1/§2）；TASK-005 已落库
`watch.proto`、`lease.proto`、`maintenance.proto`、`cluster.proto`（2026-10-11，逐字取自素材 §3–§6），
六文件闭包完整。内容以 Stage 009
[兼容消息执行素材](../../../../.agents/docs/stages/009-native-interface-co-design/design/compatibility-materials.md)
为唯一来源；本记录只固定来源、裁剪与命名规则，不重选字段。

## 1. 来源

| 项 | 值 |
|---|---|
| 上游 | `etcd-io/etcd` v3.6.5，提交 `344388141089765b67e30947a48622de6863cdaa` |
| 原始路径 | `api/mvccpb/kv.proto`、`api/etcdserverpb/rpc.proto` 的必要子集（原 RPC 文件的六文件展开） |
| 许可证 | Apache License 2.0，正文副本：[client/go/LICENSE.etcd](../../../client/go/LICENSE.etcd)；不改变上游许可 |
| 依赖素材 | `proto/protos/gogoproto/gogo.proto`（gogo/protobuf，BSD-3-Clause），仅用于生成选项 |
| 落库素材 | 字段/编号/enum/oneof/大小写与闭包由兼容素材固定，落库任务不再重选 |

## 2. 已确定的裁剪与 namespace

- 去掉与生成无关的注解及其闭包：`google.api.http`、`protoc-gen-openapiv2`、`versionpb`、`authpb`；
  不引入 auth/version/http/openapi 整套依赖。
- protobuf package 改名：`mvccpb` → `kubemeta.compat.mvccpb`；`etcdserverpb` → `kubemeta.compat.etcdserverpb`；
  逻辑源路径 `etcdcompat/`。目的：不与上游 canonical descriptor 同名，也不与 native `kubemeta.v1` 混同。
- 保留影响 Go ABI 的 gogo options（marshaler/sizer/unmarshaler、`goproto_getters_all=false`、
  mvcc 的 `goproto_enum_prefix_all=false`）与上游字段拼写（`ID`/`TTL`/`peerURLs`/`dbSize`…）。
- 不新增本地路由字段（无 `region_id`/`epoch`/`peer_id`）；不实现/注册任何 etcd 服务，也不生成 grpc-gateway/openapi 或无消费者的 RPC stub。
- `RequestOp`/`ResponseOp` 保留递归 `Txn` 形状是 DTO 形状需要，不代表通用事务执行器。

## 3. 生成规则

- 工具：`protoc-gen-gofast v1.3.2`（保 etcd Go ABI 路径，不替换为现代 generator）；protoc 与版本见 client/go 记录。
- 出口：各源 `go_package` 决定，即 `client/go/api/v3/mvccpb/*.pb.go`、`client/go/api/v3/etcdserverpb/*.pb.go`；生成物不手改。
- 枚举：`client/go/generate.sh` 只取本目录直下已存在的 `.proto`，不 import 未落库文件；004 只落 `mvcc/kv` 也能独立生成，
  005 加入其余四文件后已自动纳入（脚本未改一字）。
- 兼容源与 native 源是两套独立契约：`kubemeta.v1`（`proto/protos/kubemetapb/`）不是 etcd wire 协议，
  这里的派生消息也不是它的替代品。

## 4. 已落库文件（TASK-004）

- `mvcc.proto`：package `kubemeta.compat.mvccpb`；options 含 marshaler/sizer/unmarshaler、
  `goproto_getters_all=false`、`goproto_enum_prefix_all=false`（`mvccpb.PUT/DELETE` 无 enum 前缀）。
- `kv.proto`：package `kubemeta.compat.etcdserverpb`；只 import `gogoproto/gogo.proto` 与 `etcdcompat/mvcc.proto`
  （全部引用的 `kubemeta.compat.mvccpb.KeyValue` 由该自有源满足）；options 含 marshaler/unmarshaler。
- 两文件为素材 §1/§2 的逐字落库：无增删消息/字段/编号/option/import，未加入 `region_id`/`epoch`/`peer_id`。

## 5. 已落库文件（TASK-005）

四文件均为素材 §3–§6 的逐字落库（无增删消息/字段/编号/enum/oneof/option/import），package 同为
`kubemeta.compat.etcdserverpb`，options 只保 `marshaler_all`/`unmarshaler_all`；均 import `gogoproto/gogo.proto`
与自有 `etcdcompat/kv.proto`（`watch.proto` 另需 `etcdcompat/mvcc.proto` 以满足 `WatchResponse.events`）。
没有 Service/RPC 定义，也没有 versionpb/authpb/google.api/openapi 闭包。

- `watch.proto`：`WatchRequest`（oneof `create_request`/`cancel_request`/`progress_request`）、
  `WatchCreateRequest`（含 enum `FilterType{NOPUT,NODELETE}`、key/range_end/start_revision/progress_notify/
  filters/prev_kv/watch_id/fragment）、`WatchCancelRequest`、`WatchProgressRequest`、`WatchResponse`
  （header/watch_id/created/canceled/compact_revision/cancel_reason/fragment 与 events=11，
  即事件字段不是连续编号 8）。
- `lease.proto`：`LeaseGrantRequest{TTL=1,ID=2}`、`LeaseGrantResponse{header,ID=2,TTL=3,error=4}`；
  大写 `ID`/`TTL` 是 ABI，不加 KeepAlive/Revoke/TimeToLive 等闭包。
- `maintenance.proto`：`StatusRequest`、`StatusResponse`（version/dbSize/leader/raftIndex/raftTerm/
  raftAppliedIndex/errors/dbSizeInUse/isLearner/storageVersion/dbSizeQuota/downgradeInfo）、
  `DowngradeInfo{enabled,targetVersion}`；`DowngradeInfo` 是 Status 的结构依赖，不代表实现 Downgrade。
- `cluster.proto`：`Member{ID,name,peerURLs,clientURLs,isLearner}`、
  `MemberAdd(AsLearner)`/`MemberRemove`/`MemberList`/`MemberPromote` 的 request/response
  （response 只含 header 与 member/members）；不加 MemberUpdate/Auth/Cluster 运行面。

生成出口（`./generate.sh`，gofast v1.3.2，脚本无改动）：`api/v3/etcdserverpb/{watch,lease,maintenance,cluster}.pb.go`；
四文件只产出 message 代码（无 `*_grpc.pb.go`、无 ServiceDesc/RegisterService）。`ResponseHeader` 仍由
`kv.proto` 单点定义并被四文件引用。
