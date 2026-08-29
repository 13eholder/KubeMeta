# 原子任务列表

- [x] 固定 etcd v3.6.5 官方 proto 来源，并 vendor 所需 proto 文件。
- [x] Vendor proto 的注解依赖：`gogoproto`、`googleapis`、`grpc-gateway` 的 `openapiv2`。
- [x] 创建 `proto` crate 的 Cargo 配置与入口模块，并加入 workspace members。
- [x] 编写 `build.rs`，配置 `protoc-bin-vendored` 提供的 `protoc`。
- [x] 使用 `tonic-build` 在构建期编译 vendor 的 etcd proto（实际采用 tonic 0.14 拆分的 `tonic-prost-build`）。
- [x] 将生成代码置于 `OUT_DIR`，导出 `etcdserverpb`、`mvccpb`、`authpb`、`versionpb` 等共享模块。
- [x] 确认生成代码不进入 git 跟踪范围。
- [x] 为 `server` 配置对 `proto` 的 path 依赖；~~为 `scheduler` 配置 proto 依赖~~（转后续 backlog：scheduler 暂无需求）。
- [x] 执行 `cargo build`，验证 `proto` crate 编译通过。
- [x] 执行 workspace 整体 `cargo build`，确认共享模块可被依赖方使用。
