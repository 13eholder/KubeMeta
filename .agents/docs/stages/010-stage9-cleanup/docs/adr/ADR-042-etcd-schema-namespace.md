# ADR-042：etcd 派生 schema 目录与命名空间更名

## 状态

已接受。2026-10-12 用户明确要求目录改为 `etcd`，protobuf package 前缀改为 `kubemeta.etcd`，原后缀不变。

## 上下文

Stage 009 的 Go 兼容消息源使用 `etcdcompat/` 与 `kubemeta.compat.*`。本次仅调整源路径和 protobuf 命名空间，不调整消息内容或业务能力。

## 决定与验收边界

- `proto/protos/etcdcompat/` 更名为 `proto/protos/etcd/`；所有源 imports 与生成脚本同步切换，不保留旧路径别名。
- protobuf package 改为 `kubemeta.etcd.mvccpb` 和 `kubemeta.etcd.etcdserverpb`；类型限定引用同步修改。
- 保留现有 `go_package`、消息、字段编号/类型/拼写、enum/oneof 与 gogo options；原生 `kubemeta.v1` 不变。
- 使用 `client/go/generate.sh` 重新生成 Go 产物，不手改生成物。以重复生成一致性及 `go test ./...` 验证生成链和现有客户端行为。
- 同步现行来源文档；Stage 009 的历史素材、契约与验证记录保留原文，本记录仅替代其中的目录/package 命名决定。

## 替代方案

不保留旧路径或注册名别名：本次是完整更名，不引入双命名维护。

## 后果

Go import 路径与公开类型/字段不变；protobuf 反射全名、文件描述符路径及基于全名的类型标识变化，不承诺旧 descriptor 名称继续可用。未新增 etcd Service/RPC 或改变原生通信协议。

## 实现与验证

2026-10-12 实现完成：两次固定工具生成成功，12 份生成物 SHA-256 相同；native 6 份生成物未变化；六份 FileDescriptorProto 除指定的目录/package/限定名变更外完全相同（含 gogo options）；`client/go` 的 `go test ./...` 通过。证据与当前阶段状态见 [Stage 010](../../STAGE.md)。
