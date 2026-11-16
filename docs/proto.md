# Proto 定义与代码生成

`protos/` 是全部协议 schema 的唯一源。同一份 schema 生成两种语言的绑定：Rust 侧由 `crates/kubemeta-proto` 的构建脚本在 `cargo build` 时自动生成；Go 侧由 `client/go/generate.sh` 显式生成。schema 变更只发生在 `protos/`，生成物一律不手改。

![proto 双语言生成](assets/proto-generation.svg)

## 三类源

| 目录 | 文件 | protobuf package | 用途 |
|---|---|---|---|
| `kubemeta/` | `meta` `error` `kv` `scheduler` `raft` | `kubemeta` | 原生协议：Region/身份元数据、类型化错误信封（含 `RouteMismatch`/`NotLeader`/`UnrepresentableRange` 等）、KV 服务（Range/CompareAndMutate）、Scheduler 服务（13 个 RPC：11 个 unary + `RegionHeartbeat`/`Tso` 双向流）、内部 Raft 复制服务（Vote/AppendEntries/InstallSnapshot） |
| `etcd/` | `mvcc` `kv` `watch` `lease` `maintenance` | `kubemeta.etcd.mvccpb` / `kubemeta.etcd.etcdserverpb` | etcd v3.6.5 派生的五份消息闭包，只服务 Go 兼容出口；仅消息定义，无任何 Service/RPC |
| `gogoproto/` | `gogo.proto` | — | gogo 生成选项，被 `etcd/` 各源 import |

原生与兼容是两套独立契约：`kubemeta` 不是 etcd wire 协议，etcd 派生消息也不承载 KubeMeta 的路由字段（无 region_id/epoch/peer_id）。来源与许可见下文「来源与许可」。

## etcd 派生消息保留清单

| 文件 | 保留内容 |
|---|---|
| `mvcc.proto` | `KeyValue`、`Event`（PUT/DELETE 枚举无前缀） |
| `kv.proto` | `RangeRequest/Response`、`TxnRequest/Response`、`Compare`、`RequestOp`/`ResponseOp`（递归 Txn 的 oneof 形状）、`ResponseHeader`（单点定义，被其余各源引用） |
| `watch.proto` | `WatchRequest`（create/cancel/progress oneof）、`WatchCreateRequest`（FilterType、progress_notify、prev_kv 等）、`WatchCancelRequest`、`WatchProgressRequest`、`WatchResponse`（events 字段编号 11） |
| `lease.proto` | `LeaseGrantRequest{TTL=1, ID=2}`、`LeaseGrantResponse`（大写 `ID`/`TTL` 是 ABI） |
| `maintenance.proto` | `StatusRequest`、`StatusResponse`（version/dbSize/leader/raftIndex/raftTerm 等）、`DowngradeInfo`（Status 的结构依赖） |

保持的 Go ABI 要点：`ID`/`TTL`/`dbSize` 等上游字段拼写、`mvccpb.PUT/DELETE` 无枚举前缀、`goproto_getters_all=false`、gogo marshaler/sizer/unmarshaler 选项。生成器用 `protoc-gen-gofast`（gogo 系）而非现代插件，正是为了保住这些 ABI 路径。

## Rust 生成线

`crates/kubemeta-proto` 的 `build.rs` 在 `cargo build` 时编译 `kubemeta/` 五源（`meta`、`error`、`kv`、`scheduler`、`raft`）：

- 工具链：`tonic-prost-build` + crate 自带的 vendored protoc（`libprotoc 31.1`），不依赖系统安装；
- `.kubemeta` 命名空间的 bytes 字段生成 `bytes::Bytes`，请求/结果不做深拷贝；
- 出口为单一模块 `kubemeta_proto::kubemeta`（消息类型 + `Kv`/`Scheduler`/`Raft` client/server stub），`server` 与 `scheduler` crate 的服务层、gRPC 装配与集成测试经此消费；
- `etcd/` 与 `gogoproto/` 不参与 Rust 编译。

```bash
cargo build -p kubemeta-proto   # 触发生成
cargo build --workspace         # server 等下游同步使用
```

### 编译模式

日常开发构建默认使用 `opt-level=0`，减少 Rust 代码生成时间；需要保留原开发构建的优化级别时使用 `dev-perf`：

```bash
cargo check --workspace
cargo build --workspace
cargo build --workspace --profile dev-perf
```

默认 `cargo test` 保持 `opt-level=3`；只需快速编译单测时，可指定 `cargo test --profile dev`，复用开发 profile 的 `opt-level=0`。性能敏感的测试仍使用默认 `cargo test`。


## Go 生成线

`client/go/generate.sh` 是 Go 侧唯一生成入口：

| 工具 | 版本 | 用途 |
|---|---|---|
| protoc | vendored `libprotoc 31.1`（`$PROTOC` 覆盖必须同版本） | 编译器 |
| `protoc-gen-go` | v1.36.8（go.mod `tool` 指令固定） | 原生消息 |
| `protoc-gen-go-grpc` | v1.5.1（同上） | 原生 gRPC stub（要求 gRPC-Go ≥ 1.64） |
| `protoc-gen-gofast` | v1.3.2（同上） | 兼容消息，保 etcd Go ABI |

行为要点：

- 原生客户端四源（`meta`、`error`、`kv`、`scheduler`；内部 `raft.proto` 不对 Go 生成）用现代插件生成到 `api/kubemeta/`（message + stub，不注册服务）；
- 兼容五源按 `etcd/` 目录枚举、逐文件 gofast 生成（gofast 单次只接受同一 Go package），输出路径由各源 `go_package` 决定；
- 全部生成先在 `mktemp -d` 暂存区完成，整体成功后才替换旧生成物；任一步失败（工具缺失、版本不符、源语法错误、`go_package` 越界）不改动现有文件；
- 脚本可重复执行，重复运行不改生成内容；
- `api/v3/v3rpc/rpctypes` 是手写维护的错误面，不经脚本生成，也不在其清理范围内。

```bash
cd client/go && ./generate.sh   # 生成全部 11 份 .pb.go（原生 6 份 + 兼容 5 份）
go build ./api/...              # 编译验证
```

## 源到产物映射

| 源 | Rust 出口 | Go 出口 |
|---|---|---|
| `kubemeta/meta.proto` | `kubemeta_proto::kubemeta` | `api/kubemeta/meta.pb.go` |
| `kubemeta/error.proto` | `kubemeta_proto::kubemeta` | `api/kubemeta/error.pb.go` |
| `kubemeta/kv.proto` | `kubemeta_proto::kubemeta`（含 `Kv` stub） | `api/kubemeta/kv.pb.go` + `kv_grpc.pb.go` |
| `kubemeta/scheduler.proto` | `kubemeta_proto::kubemeta`（含 `Scheduler` stub） | `api/kubemeta/scheduler.pb.go` + `scheduler_grpc.pb.go` |
| `kubemeta/raft.proto` | `kubemeta_proto::kubemeta`（含 `Raft` stub） | —（仅服务端内部 peer 复制使用） |
| `etcd/mvcc.proto` | — | `api/v3/mvccpb/mvcc.pb.go` |
| `etcd/kv.proto` | — | `api/v3/etcdserverpb/kv.pb.go` |
| `etcd/{watch,lease,maintenance}.proto` | — | `api/v3/etcdserverpb/<name>.pb.go` |
| `gogoproto/gogo.proto` | — | （生成选项，不单独出产物） |

## 来源与许可

| 素材 | 来源 | 许可证 |
|---|---|---|
| `etcd/` 五份派生源及其 Go 生成物 | etcd-io/etcd v3.6.5（提交 `344388141089765b67e30947a48622de6863cdaa`）的 `api/mvccpb/kv.proto`、`api/etcdserverpb/rpc.proto` 必要子集 | Apache License 2.0，正文：`client/go/LICENSE.etcd`（未修改的标准文本） |
| `api/v3/v3rpc/rpctypes` 手写错误面 | 同版本 `api/v3rpc/rpctypes/error.go` 必要子集 | 同上 |
| `gogoproto/gogo.proto` | gogo/protobuf（提交 `f67b8970b736e53dbd7d0a27146c8f1ac52f74e5`） | BSD-3-Clause，版权头保留在文件内 |
| protoc / protoc-gen-go / protoc-gen-go-grpc / protobuf 运行时 | protobuf 项目与 golang 生态 | BSD-3-Clause |
| protoc-gen-gofast | gogo/protobuf | BSD-3-Clause |

上游版权声明以上游文件为准，本仓库不改动上游许可。

## 维护规则

- 改 schema 只改 `protos/` 下的 `.proto`，随后重新生成 Rust（`cargo build`）与 Go（`./generate.sh`）两侧产物；
- `api/**/*.pb.go` 与 `OUT_DIR` 生成物不手改；
- 工具版本固定点（go.mod `tool` 指令、vendored protoc）变更时，同步更新本文的版本表。
