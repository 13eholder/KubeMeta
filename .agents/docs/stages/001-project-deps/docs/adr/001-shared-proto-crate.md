# ADR-001：采用共享 proto crate 并在构建期生成代码

## 状态

已接受

## 日期

2026-08-23

## 上下文

`scheduler` 和 `server` 都需要使用 etcd v3.6.5 的类型。跨 crate 传递请求、响应及相关消息时，调用方与被调用方必须使用同一组 Rust 类型；如果各 crate 分别生成代码，即使 protobuf 定义相同，也可能产生不同的 Rust 类型，无法直接跨 crate 传参。项目还需要固定 etcd 官方 proto 来源，并让构建在没有系统级 `protoc` 的环境中保持可复现。

## 决策

建立独立的 `proto` 共享 crate，vendor etcd v3.6.5 官方 proto 及其注解依赖，并在构建期生成 Rust 代码：

- 以 `protos/VERSION` 锁定 vendor 来源版本。
- 使用 `protoc-bin-vendored` 提供构建所需的 `protoc`。
- 使用 `tonic-prost-build` 通过 `build.rs` 生成代码，输出到 `OUT_DIR`，不将生成文件提交到 git。
- 在 `proto` 的 `lib.rs` 统一导出 `etcdserverpb`、`authpb`、`mvccpb`、`versionpb` 四个模块，作为共享类型的整体契约。
- `server` 通过 `proto.workspace = true` 引用该 crate；`scheduler` 当前尚无需求，暂不接入。

## 被拒绝的替代方案

### 方案一：每个 crate 自行生成

拒绝。每个 crate 都生成一份代码会导致重复编译和维护，并增加 proto 版本漂移的风险；更重要的是，各自生成的 Rust 类型无法保证在跨 crate 传参时保持类型一致。

### 方案二：将生成代码提交进仓库

拒绝。生成文件会带来大量与源定义无关的 diff 噪音，使 review 困难，也容易让提交的生成结果与当前构建工具或 proto 来源脱节。构建期生成能够以固定来源重新得到结果，同时保持仓库只记录源 proto 和生成配置。

## 后果

- 新增 proto 文件或服务时，必须在 `build.rs` 中登记，才能纳入构建期生成流程。
- `lib.rs` 导出的四个模块是整体契约，不能单独删除其中的 `authpb` 或 `versionpb` 等模块；即使某个 proto 当前不生成消息，也要保留对应模块的契约（`versionpb` 由 `build.rs` 写入空模块兜底）。
- `proto` crate 的构建依赖包括 `protoc-bin-vendored`、`tonic-build`、`tonic-prost-build` 和 `anyhow`；workspace 共用依赖集中声明 `prost`、`tonic`、`tokio`、`async-stream`、`thiserror`、`anyhow`、`imbl` 及 path 依赖 `proto`。
- 生成代码位于构建输出目录，使用者需要通过 `proto` crate 的模块导出访问 etcd 类型，而不是依赖仓库中的生成文件路径。
