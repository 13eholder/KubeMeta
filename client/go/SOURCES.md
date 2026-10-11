# client/go：来源、固定工具与生成记录

本目录是 KubeMeta 的 Go module（`github.com/13eholder/KubeMeta/client`）。本文件是该 module 内
proto 来源、生成工具、生成物映射与许可证的唯一记录；工具版本、源路径、裁剪或 namespace 变化必须同步本文件。
源侧（`etcdcompat/`）的兼容源记录见 [proto/protos/etcdcompat/SOURCES.md](../../proto/protos/etcdcompat/SOURCES.md)。

## 1. 固定配置

| 项 | 值 | 位置 |
|---|---|---|
| module | `github.com/13eholder/KubeMeta/client` | `go.mod` |
| Go 基线 | `go 1.25` | `go.mod` |
| protoc | workspace 已 vendored 的 `protoc-bin-vendored-linux-x86_64-3.2.0`（`libprotoc 31.1`） | 本机 cargo registry；`generate.sh` 只接受该冻结版本：`$PROTOC` 覆盖时 `--version` 必须等于 `libprotoc 31.1`，未设置时只用 vendored 路径，缺失即失败、不回退 `PATH` |
| native message generator | `protoc-gen-go v1.36.8` | `go.mod` `tool` 指令 |
| native stub generator | `protoc-gen-go-grpc v1.5.1` | `go.mod` `tool` 指令 |
| 兼容 message generator | `protoc-gen-gofast v1.3.2` | `go.mod` `tool` 指令 |
| 当前运行期依赖 | `google.golang.org/protobuf v1.36.8`、`google.golang.org/grpc v1.65.0`、`github.com/gogo/protobuf v1.3.2`（compat 生成物）、`github.com/golang/protobuf v1.5.4`（gogo/gogoproto 依赖） | `go.mod`/`go.sum` |

- 三个插件不进全局 `PATH`/`GOBIN`：`generate.sh` 用 `go tool -n <name>` 取得 `go.mod` 固定版本构建出的产物，
  仅本次调用可见。工具缺失或 protoc 版本不等于冻结值（`libprotoc 31.1`）时脚本立即失败，不回退到系统
  `PATH`/未固定 generator，也不跳过 native 源；`$PROTOC` 覆盖只替换编译器本身，well-known types 的 include
  优先取覆盖物同级目录，缺失时回退冻结 crate 的 `include`（版本覆盖不改变数据文件基线）。
- 生成 stub 带 `grpc.SupportPackageIsVersion9` 断言，要求 gRPC-Go ≥ 1.64.0（当前 `v1.65.0`）。
- 本 module 只依赖生成物所需的最小运行期：没有 etcd clientv3 runtime、balancer/retry/认证或连接 loop。

## 2. 源与生成物映射

| 源（`proto/protos/`） | 生成物（本目录） | recipe |
|---|---|---|
| `kubemetapb/{meta,error,kv,scheduler}.proto` | `api/kubemetapb/{meta,error,kv,scheduler}.pb.go`、`api/kubemetapb/{kv,scheduler}_grpc.pb.go` | 现代插件；`--go_opt=module=github.com/13eholder/KubeMeta/client`、`--go-grpc_opt=module=...` |
| `etcdcompat/*.proto`（TASK-004 已落 `mvcc`/`kv`；TASK-005 追加其余四文件） | 各源 `go_package` 映射出的路径：`api/v3/mvccpb/*.pb.go`、`api/v3/etcdserverpb/*.pb.go` | `protoc-gen-gofast`，`paths=import` |

- native 四源 protobuf package 是 `kubemeta.v1`，Go 包是 `api/kubemetapb`；它是本项目自有协议，**不是 etcd wire
  协议**，也不与上游任何 descriptor 同名。descriptor 逻辑路径为 `kubemetapb/<name>.proto`（仓库内真实源路径）。
- 兼容源是 etcd v3.6.5 的必要消息依赖闭包，protobuf package 为 `kubemeta.compat.*`、逻辑源路径 `etcdcompat/`，
  与上游 canonical descriptor 不同名（见 `proto/protos/etcdcompat/SOURCES.md`）。
- 兼容枚举只取 `proto/protos/etcdcompat/` 直下**实际存在**的 `.proto`，不 import 未落库文件；新增源（004/005）无需改
  `generate.sh`。gofast 单次只接受同一 Go package，故脚本逐文件生成，输出路径由该源 `go_package` 决定；
  若某源 `go_package` 落到本 module 之外，脚本立即失败而不是静默丢弃生成物。
- 生成物不手改：任何 `api/**/*.pb.go` 都由 `generate.sh` 产出；native 只生成 message 与 stub，不注册服务。

## 3. 许可证与来源

| 素材 | 来源 | 版本/固定点 | 许可证 |
|---|---|---|---|
| 兼容 message 闭包（`proto/protos/etcdcompat/*.proto`，派生于） | etcd-io/etcd `api/mvccpb/kv.proto`、`api/etcdserverpb/rpc.proto` 的必要子集 | v3.6.5（提交 `344388141089765b67e30947a48622de6863cdaa`） | Apache License 2.0（正文：`LICENSE.etcd`） |
| 必要错误面（`api/v3/v3rpc/rpctypes/error.go`，派生于） | etcd-io/etcd `api/v3rpc/rpctypes/error.go` 的必要子集（九组固定类别/描述、EtcdError、Error/ErrorDesc、hasleader 常量） | v3.6.5（同上提交） | Apache License 2.0（正文：`LICENSE.etcd`） |
| gogo 生成选项素材（`proto/protos/gogoproto/gogo.proto`） | gogo/protobuf | master（提交 `f67b8970b736e53dbd7d0a27146c8f1ac52f74e5`） | BSD-3-Clause（版权头见该文件，未改） |
| 生成工具 `protoc-gen-gofast` | github.com/gogo/protobuf | v1.3.2 | BSD-3-Clause |
| 生成工具 `protoc-gen-go` | google.golang.org/protobuf | v1.36.8 | BSD-3-Clause |
| 生成工具 `protoc-gen-go-grpc` | google.golang.org/grpc/cmd/protoc-gen-go-grpc | v1.5.1 | Apache-2.0 |
| protoc | protoc-bin-vendored 3.2.0 内的 protobuf 编译器 | libprotoc 31.1 | BSD-3-Clause（protobuf 项目） |

`LICENSE.etcd` 是**未修改**的 Apache License 2.0 标准正文（含 APPENDIX 模板），字节级取自本机已有的同版本副本
`google.golang.org/grpc@v1.65.0/LICENSE`，sha256 `cfc7749b96f63bd31c3c42b5c471bf756814053e847c10f3eb003417bc523d30`
（apache.org 的 canonical `LICENSE-2.0.txt` 同尺寸同文本）。上游各自的版权声明以上游文件为准，本仓库不改动上游许可。

## 4. 生成入口与可重复性

```
cd client/go && ./generate.sh          # 生成
cd client/go && go build ./api/kubemetapb
```

- 脚本先在同一 `mktemp -d` 暂存区完成全部生成，全部成功后先删除 `api/**/*.pb.go` 旧生成物再整树复制；
  任一步失败（工具缺失/版本不符、源语法错误、`go_package` 越界）都不会删改现有生成物。
- 兼容源按 `etcdcompat/` 直下实际存在的 `.proto` 逐个 gofast 生成：TASK-004 起为 `mvcc.proto` → `api/v3/mvccpb/`，
  `kv.proto` → `api/v3/etcdserverpb/`；TASK-005 追加四文件后自动纳入，无需改脚本。

## 5. 本文件记录的验证状态（2026-10-11，TASK-003）

- 已验证：`./generate.sh` 真实成功（protoc `libprotoc 31.1`、`protoc-gen-go v1.36.8`、`protoc-gen-go-grpc v1.5.1`、
  六份生成物）且 `go build ./api/kubemetapb` 通过；连续三次执行生成物集合与内容逐字节一致。
- 已验证（R2 minor 修复后重验）：`PROTOC=/usr/local/bin/protoc`（3.11.2）与较新版本探针均以“protoc 版本不符冻结基线：期望
  `libprotoc 31.1`”退出 1；`PROTOC=<vendored 31.1 的 /tmp 副本>` 退出 0；无覆盖时只用 vendored 路径，`HOME` 内缺失即显式失败且
  不回退系统 `PATH`；三次运行生成物集合与逐文件 sha256 与修复前完全一致。
- 未纳入本次生成物：`etcdcompat/*.proto` 尚未落库（004/005）。其生成机制另行在一次性临时探针中验证：
  同一工具对 `mvcc/kv/watch` 材质逐文件 gofast 生成成功，产物在 scratch module（同 module 路径）内可编译，
  `mvccpb.PUT/DELETE`、`Compare_MOD/VERSION`、`RequestOp_RequestRange` 等 ABI 名称与素材一致；
  该探针不在仓库内留任何文件。
- 已知的后续依赖（004 落库时由 `go mod tidy` 处理，本任务不预置未使用依赖）：gofast 生成物会引用
  `github.com/gogo/protobuf/gogoproto`（blank import）与 `github.com/golang/protobuf/proto`。

## 6. 本文件记录的验证状态（2026-10-11，TASK-004）

- 已验证：`etcdcompat/{mvcc,kv}.proto` 落库后 `./generate.sh` 真实成功（同一 protoc `libprotoc 31.1`、gofast v1.3.2），
  新增生成物 `api/v3/mvccpb/mvcc.pb.go`、`api/v3/etcdserverpb/kv.pb.go`；连续两次执行全部 8 份 `.pb.go` 逐字节一致。
- 已验证：`go mod tidy` 只补入 gofast 生成物需要的已固定依赖 `github.com/gogo/protobuf v1.3.2`（转直接）与
  `github.com/golang/protobuf v1.5.4`；`go build ./api/...`、`go vet ./api/...` 通过。
- 已验证：`go test ./api/...` 通过；`api/v3/v3rpc/rpctypes` 行为用例覆盖 `Error(nil)=nil`、canonical future-rev status
  归一为可比较 `ErrFutureRev`（Code/desc 保留）、未知 status/普通 error 原样、`ErrorDesc` 的 Status/普通两分支。
- 已验证 ABI（生成物 grep）：`mvccpb.PUT/DELETE` 无前缀、`Event.Kv/PrevKv *KeyValue`；`ResponseHeader.ClusterId/MemberId/
  Revision/RaftTerm`；`RequestOp_*`/`ResponseOp_*`/`Compare_Version|CreateRevision|ModRevision|Value|Lease` oneof；
  `Compare_MOD/VERSION` 枚举名；生成物不 import versionpb/authpb/google.api/openapiv2/grpc。
- 错误面记录：`api/v3/v3rpc/rpctypes/error.go` 只手写固定九组 (类别, 描述)（含仅 ErrGRPC 的 canceled/deadline），
  由 `LICENSE.etcd` 覆盖；它不经 `generate.sh` 生成，也不会被该脚本的 `.pb.go` 清理波及。

## 7. 当前状态（2026-10-11，TASK-003～009 落库后）

本节是 §5/§6 之后的最新时点记录；§1–§6 历史记录保留原文，不改写。

- 兼容源与生成物：`proto/protos/etcdcompat/` 六源已全部落库（TASK-004：`mvcc.proto`、`kv.proto`；TASK-005：`watch.proto`、
  `lease.proto`、`maintenance.proto`、`cluster.proto`）。当前 `.pb.go` 共 12 份——compat 6 份：
  `api/v3/mvccpb/mvcc.pb.go`、`api/v3/etcdserverpb/{kv,cluster,lease,maintenance,watch}.pb.go`；native 6 份：
  `api/kubemetapb/{meta,error,kv,scheduler}.pb.go`、`api/kubemetapb/{kv,scheduler}_grpc.pb.go`。
- 依赖（TASK-006）：新增 `go.uber.org/zap v1.27.1`（直接）与 `go.uber.org/multierr v1.10.0`（间接），服务于
  `client/v3/config.go` 的 `Logger *zap.Logger`/`LogConfig *zap.Config`；其余直接/间接依赖不变（见 §1、§5）。
- 任务时点（均 2026-10-11，以各 task contract Status 为准）：TASK-003/004/005/008 已 COMPLETED；TASK-006 于本日按
  API §7.3 对齐修订（Close 仅保留在 Client 与 Watcher，KV/Lease/Maintenance/Cluster 不再要求 Close）；TASK-007/009
  于本日的 R3 修复见各自 contract；TASK-010/011 为 server 侧任务；TASK-012 跨产物验收待办。
