# 技术方案

## 目标

建立 workspace 共享的 `proto` crate，为 `scheduler` 和 `server` 提供 etcd v3.6.5 官方 protobuf 生成代码。

## 方案

1. 从 etcd 官方 v3.6.5 源码固定并 vendor 所需 proto 文件，同时纳入其注解依赖：`gogoproto`、`googleapis`、`grpc-gateway` 的 `openapiv2`。以 v3.6.5 版本对应的官方目录和提交内容作为来源，避免使用未锁定的在线依赖。
2. 在 `proto/` crate 中增加 `build.rs`，使用 `tonic-build` 在构建期编译 vendor 的 protobuf；通过 `protoc-bin-vendored` 提供并配置项目自带的 `protoc`，不依赖宿主机安装版本，保证构建可复现。
3. 将生成代码写入 Cargo 提供的 `OUT_DIR`，在 crate 入口通过 `include!` 导出模块，至少提供 `etcdserverpb`、`mvccpb` 等 etcd 服务与 MVCC 模块；生成物不提交到 git。
4. 在 workspace 根配置中加入 `proto` member。后续 `scheduler` 和 `server` 以 path 依赖引用 `proto`，共享同一套构建期生成的类型与服务定义。
5. 以 `cargo build` 验证 `proto` crate 编译和 workspace 整体构建，并检查生成模块能够被依赖方解析。
