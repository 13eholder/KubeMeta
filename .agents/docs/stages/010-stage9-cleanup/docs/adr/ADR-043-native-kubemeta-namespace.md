# ADR-043：原生协议统一命名为 kubemeta

## 状态

已接受。2026-10-12 用户要求 `kubemetapb` 改名为 `kubemeta`，protobuf package 改为 `kubemeta`。

## 上下文

原生 schema 目录、Rust 出口与 Go 生成包使用 `kubemetapb`，protobuf package 使用 `kubemeta.v1`。本次统一命名，不调整消息结构或业务能力。

## 决定与验收边界

- schema 移至 `proto/protos/kubemeta/`，package 为 `kubemeta`，所有 imports 同步迁移。
- Go package 为 `kubemeta`，`go_package` 为 `github.com/13eholder/KubeMeta/client/api/kubemeta;kubemeta`；迁移全部适配代码及测试 imports。
- Rust 出口改为 `proto::kubemeta`，生成输入与 `include!` 同步修改；bytes 配置改为 `.kubemeta`，继续生成 `bytes::Bytes`。
- 固定工具重新生成 Go/Rust 类型与 stub，迁移全部服务注册、客户端与测试；不保留旧模块、Go 包或 gRPC 服务别名。
- 除目录、package、go_package 外，四份 schema 内容不变；etcd 派生 schema 与生成物不变。
- 验收：固定工具生成、重复生成一致、Go 全模块测试与 Rust workspace 测试通过；现有服务集成测试验证新客户端与服务端真实 RPC 路径。

## 替代方案

只更名目录或保留旧命名出口会留下两套命名，不能完成本次统一更名，因此不采用。

## 后果

原生 gRPC 路径从 `/kubemeta.v1.Kv/...` 改为 `/kubemeta.Kv/...`，Scheduler stub 同样变化；反射全名、descriptor 路径、Go import 路径与 Rust module 变化。外部旧版本调用方需同步迁移，不保证新旧服务混用。业务字段、错误含义、Raft/MVCC 路径不变。替代 Stage 009 与 ADR-042 中仅涉及原生命名的表述，保留原历史验证。

## 实现与验证

2026-10-12 完成：四份 schema 除指定命名映射外逐字相同，etcd 六份生成物 SHA-256 不变；两次生成的 12 份 Go 产物一致；`go test ./...` 通过；`cargo test --workspace` 通过（server 单元 46、服务集成 9），集成用例实际调用更名后的 gRPC 服务；fmt 检查通过（stable 对既有 nightly-only 配置有警告）。活文档与来源已同步，历史验证保留。证据见 [Stage 010](../../STAGE.md)。
