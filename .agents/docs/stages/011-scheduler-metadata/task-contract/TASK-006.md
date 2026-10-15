# Task Contract：M1 迁移 protobuf 唯一源与 Rust 生成 crate

## Status

COMPLETED

2026-10-15 `BootstrapContractReviewer` 复审最终 AGREE；唯一 blocker（遗漏内嵌 proto 生成 SVG ownership）已补入 C5/V5，TASK-005/AC-05 前置已满足。
2026-10-15 主模型按 V1～V5 验收通过；实现基线 jj change `lonlorrttptw`、commit `99b208a60a6a`。

## Task

- ID：TASK-006
- Source：`.agents/docs/stages/011-scheduler-metadata/tasks/todo.md` 的“TASK-006：M1 迁移 protobuf 唯一源与 Rust 生成 crate”
- Result：不改变 wire schema，把 protobuf 唯一源迁到根 `protos/`，把 Rust 生成 crate 迁到 `crates/kubemeta-proto`，并一次性切换 Rust／Go 消费者。

## Authority Sources

- Repository policy：`AGENTS.md` 的生成物、Rust/Go 工具链与活文档规则；`.agents/docs/conventions/delegation.md` 的文件 ownership 与越权停止规则。
- ADR：`.agents/docs/stages/011-scheduler-metadata/docs/adr/ADR-051-shared-crates-and-server-bootstrap.md` 的 D1、D8（2026-10-15 已接受）。
- Spec：`.agents/docs/stages/011-scheduler-metadata/spec/shared-crates-and-server-bootstrap.md` 的 §4、§5、M1、AC-01、AC-02、AC-07（2026-10-15 已接受）。
- Depends on：TASK-005/AC-05；现有四份 native schema 和六份 etcd 派生 schema；现有 Go 冻结生成工具链。
- Input Revisions：用户于 2026-10-15 批准 ADR-051／Spec；生产源码基线为 jj change `lonlorrttptw`、commit `473961777fab`（其后只有本轮文档变更）；LSP 基线确认 `proto::kubemeta` 共 26 个引用，分布于 C3 所列文件。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-006/AC-01 | C1、C2 / P1 | V1、V5 |
| TASK-006/AC-02 | C1、C2、C3 / P2 | V1、V2、V5 |
| TASK-006/AC-03 | C4 / P3 | V3、V5 |
| TASK-006/AC-04 | C3、C5 / P4 | V2、V4、V5 |

## Change Targets

### C1：Workspace package 图

- File：`Cargo.toml`（修改）；`Cargo.lock`（由 Cargo 更新）。
- Type / Structure：`[workspace].members`、`[workspace.dependencies]`。
- Function / Method：不适用。
- Current Behavior：workspace 成员为 `scheduler`、`server`、`proto`，共享依赖名为 `proto = { path = "proto" }`。
- Target Behavior：成员改为 `crates/kubemeta-proto`、`scheduler`、`server`；共享依赖改为 `kubemeta-proto = { path = "crates/kubemeta-proto" }`；本任务不提前登记尚未创建的 `kubemeta-rocksdb`。
- Interface：见 Interfaces 的 C1。

### C2：Schema 目录与 Rust 生成 crate

- File：`proto/protos/**`（移动并删除旧位置）→ `protos/**`（新增）；`proto/Cargo.toml`、`proto/build.rs`、`proto/src/lib.rs`（移动后删除旧路径）→ `crates/kubemeta-proto/{Cargo.toml,build.rs,src/lib.rs}`（新增）。
- Type / Structure：package `kubemeta-proto`；crate `kubemeta_proto`；模块 `kubemeta_proto::kubemeta`。
- Function / Method：`crates/kubemeta-proto/build.rs::main`（迁移并修改输入根）。
- Current Behavior：schema、Cargo manifest、Rust build script 和 Rust 导出同在根 `proto/`；build 输入根是 crate 内 `protos`。
- Target Behavior：`protos/` 只保存原样 schema 与现有来源／许可材料；Rust crate 只编译 `kubemeta/{meta,error,kv,scheduler}.proto`，输入根固定为 `CARGO_MANIFEST_DIR/../../protos`，includes、vendored protoc、`.bytes(".kubemeta")` 与 `OUT_DIR` 合同不变；旧 `proto/` 整体不存在。
- Interface：见 Interfaces 的 C2。

### C3：Rust manifest 与 26 个消费者引用

- File：`server/Cargo.toml`、`scheduler/Cargo.toml`（修改）；`server/src/{server.rs,service.rs,service/kv.rs,service/kv/convert.rs}`、`server/tests/server.rs`、`server/tests/unit/service/kv.rs`、`server/tests/unit/service/kv/convert.rs`（修改）。
- Type / Structure：上述文件内全部 `proto::kubemeta` 路径。
- Function / Method：不改变业务函数签名；只迁移 crate 路径。
- Current Behavior：Server 直接依赖 `proto.workspace = true`，LSP 定位到 26 个旧 crate 路径引用；Scheduler manifest 尚无依赖。
- Target Behavior：Server 与 Scheduler manifest 声明 `kubemeta-proto.workspace = true`；26 个引用全部改为 `kubemeta_proto::kubemeta`；不存在 dependency alias、兼容 re-export 或旧路径。
- Interface：见 Interfaces 的 C3。

### C4：Go 唯一生成入口

- File：`client/go/generate.sh`（修改）；`client/go/api/**/*.pb.go`（只能由脚本重生成，不得手改）。
- Type / Structure：`source_root` 与脚本头部源路径说明。
- Function / Method：生成脚本整体行为保持。
- Current Behavior：生成脚本原以 `proto/protos` 为源；基线 `scheduler_grpc.pb.go` 另含两处 schema 已不存在的生成注释。
- Target Behavior：唯一源根为 `source_root="$repo_root/protos"`；冻结工具版本、native/compat 枚举、暂存后替换和输出 ABI 不变；首次生成只允许按当前 schema 清除该既有注释漂移，随后连续生成必须字节稳定。
- Interface：见 Interfaces 的 C4。

### C5：当前活文档路径

- File：`docs/proto.md`、`docs/assets/proto-generation.svg`、`.agents/docs/architecture/module-boundaries.md`、`.agents/docs/domain/scheduler-runtime-dependencies.md`（修改）。
- Type / Structure：schema 唯一源、Rust 生成线、Go 生成线、内嵌生成流程图的文本节点与依赖核实路径章节。
- Function / Method：不适用。
- Current Behavior：当前活文档与 SVG 使用 `proto/protos`、`proto/build.rs`、`proto` crate 与 `proto::kubemeta`；SVG 的来源/许可节点仍指向已不存在的 `SOURCES.md`。
- Target Behavior：正文与 SVG 只描述 `protos/`、`crates/kubemeta-proto` 与 `kubemeta_proto::kubemeta`，SVG 的来源/许可节点指向现行 `docs/proto.md`；历史 Stage 和已封版 ADR 的历史路径叙述不批量改写。
- Interface：见 Interfaces 的 C5。

## Preconditions

- C2 的全部 `.proto` 在本任务开始时是有效唯一源；本任务只移动字节，不修改 package、field number、RPC 或业务语义。
- `client/go/generate.sh` 使用的 protoc 与插件冻结版本可取得；缺失时按 Stop Conditions 报告，不增加版本 fallback。
- C3 的 26 个引用全集已由 LSP 核对；实施者在移动后必须重新运行 LSP 引用检查。

## Postconditions

- P1：C1/C2 完成后，仓库只有根 `protos/` 一份 schema 和 `crates/kubemeta-proto` 一个 Rust 生成入口，旧 `proto/` 不存在。
- P2：C3 的全部 Rust 消费者只经 `kubemeta_proto::kubemeta` 编译，wire 类型与服务签名没有语义变化。
- P3：C4 连续两次生成结果字节一致，Go API 构建／测试通过，提交中不存在手工生成物修改。
- P4：Server 实际 gRPC 路径与 workspace 回归通过，C5 的当前活文档和真实布局一致。

## Owns

- protobuf 源和 Rust 生成 crate 的路径迁移、package/crate 重命名、现有 Rust import 机械切换、Go 源根切换及对应活文档。

## Does Not Own

- protobuf schema 内容变化、Scheduler 业务实现、共享 RocksDB crate、Server bootstrap/client endpoint、Peer transport、Store 身份接入。
- 历史 Stage／ADR 的历史证据改写；Go 网络客户端能力或兼容重试策略。

## Invariants

- ADR-051 D1：不保留旧 `proto` alias、re-export 或双生成入口。
- Spec §5：Rust 只编译四份 native schema，etcd/gogoproto 只服务 Go；生成 Rust 代码只进入 `OUT_DIR`。
- `docs/proto.md` 的冻结生成合同：Go 生成先暂存后整体替换，生成物不手改，工具缺失即失败。
- `.agents/docs/architecture/module-boundaries.md`：service 仍是 proto/tonic 适配层，command/mvcc 不得新增协议依赖。

## Interfaces

- Consumes：现有 `proto::kubemeta` wire API、四份 native schema、六份 etcd 派生 schema、gogoproto 选项和 Go 冻结生成入口。
- Produces：相同 wire API 的 `kubemeta_proto::kubemeta` Rust 路径，以及根 `protos/` 唯一源。
- C1 Changes：workspace package 名和路径一次性替换；不保留 `proto` dependency alias。
- C1 Callers：`server/Cargo.toml`、`scheduler/Cargo.toml` 必须同步；本任务不创建 `kubemeta-rocksdb` 条目。
- C2 Changes：package 名 `kubemeta-proto`，lib crate 名 `kubemeta_proto`，公开模块仍为 `kubemeta`；proto package/field/RPC 无变化。
- C2 Callers：C3 全部 Rust 文件与 C4 Go 生成入口。
- C3 Changes：仅 crate 路径 `proto::kubemeta` → `kubemeta_proto::kubemeta`；消息、trait 与函数签名无变化。
- C3 Callers：LSP 基线中的 26 个引用；迁移后旧路径引用数必须为零。
- C4 Changes：仅 `source_root` 与说明路径；生成参数、插件和输出 ABI 无变化。
- C4 Callers：`client/go/api/**` 生成物及其 Go 消费者，无调用方源码迁移。
- C5 Changes：文档路径和命令更新，无代码接口。
- C5 Callers：项目开发者与后续 Task Contract。

## Allowed

- 修改 C1～C5；使用语义化文件重命名工具移动 Rust 文件并更新引用；运行 Cargo、Go 生成与测试命令。
- `Cargo.lock` 只接受 package 名／路径迁移自然产生的变化。
- 在 C1～C5 约束内调整注释和私有 build-script 局部写法；不得改变生成配置语义。

## Ask First

- 任何 `.proto` 字节需要改变，或生成后 Go API 出现非路径原因的语义差异。
- 26 个 LSP 基线之外发现真实 `proto` 消费者且继续工作需要修改未列路径。
- 冻结生成工具不可取得，或现行脚本无法从新根生成而需要改变版本／输出规则。

## Forbidden

- 保留 `proto` dependency alias、兼容 re-export、复制 schema、第二个 build.rs 或旧目录 shim。
- 手工编辑 `client/go/api/**/*.pb.go` 或提交 Rust 生成物。
- 顺带修改 schema、实现 Scheduler、创建 RocksDB crate、重构 Server bootstrap，或批量改写历史 Stage／ADR。
- 为迁移引入 Builder、代码生成抽象层或新的公共类型。

## Verification

- V1：C1/C2/P1 → `cargo build -p kubemeta-proto` 与 `cargo metadata --no-deps` → 新 package 可构建，workspace 不含 `proto` package/旧路径。
- V2：C3/P2 → `cargo test --workspace`，并运行 LSP references 核对 `proto::kubemeta` 为零、`kubemeta_proto::kubemeta` 覆盖原 26 个位置 → 全部通过。
- V3：C4/P3 → 在 `client/go` 连续运行两次 `./generate.sh`，记录两次 `api/**/*.pb.go` 校验和集合并要求相同；随后 `go test ./...` → 通过且无手工差异。
- V4：P4 的真实路径 smoke → `cargo test -p server --test server test_server_cas_matrix -- --exact` → 启动真实 gRPC Server 并完成 CAS 矩阵。
- V5：架构与范围检查 → 根目录只有 `protos/` 和 `crates/kubemeta-proto` 对应入口；旧 `proto/`、旧 dependency/import、双生成入口均不存在；C5 正文、`docs/assets/proto-generation.svg` 文本节点与真实布局一致且链接有效，变更不含 M2/M3 或 schema 语义。

## Required Evidence

- 修改／移动／删除：`Cargo.toml`、`Cargo.lock`、server/scheduler manifest、C3 七个 Rust 消费文件、`client/go/generate.sh`、C5 四份活文档／SVG；`proto/**` 原样移动到 `protos/**` 与 `crates/kubemeta-proto/**`，旧 `proto/` 删除；无新增私有 helper。
- V1：`cargo build -p kubemeta-proto` 通过；`cargo metadata --no-deps` 仅列 `kubemeta-proto`、`scheduler`、`server`。
- V2：`cargo test --workspace` 共 55 个测试通过；rust-analyzer workspace diagnostics 通过；新路径 LSP 返回 25 个语义位置并覆盖 C3 七个消费文件与 crate 声明，旧 `proto::kubemeta`／dependency path 检查为零。
- V3：`./generate.sh` 连续两次生成 12 个 Go 文件，第二次校验和集合与第一次相同；`go test ./...` 通过。
- V4：`cargo test -p server --test server test_server_cas_matrix -- --exact` 通过，真实 gRPC/Raft CAS 路径 1/1 成功。
- V5：11 份 schema 以 jj rename 保持内容；旧 `proto/` 不存在；根 `protos/`、唯一 `crates/kubemeta-proto/build.rs`、活文档与 SVG 节点检查通过，三份文档相对链接无断链。
- Contract deviation：原 C4 假设“无 schema 变更则已提交生成物字节不变”与真实基线冲突；冻结脚本首次生成仅删除 `scheduler_grpc.pb.go` 中两处 schema 已不存在的注释，未改变 wire/API，连续两次生成稳定。该事实已写入 C4，不改变上游 Spec。
- 与真实代码冲突的其他上游假设：`none`。

## Stop Conditions

- 任一 schema 不能原样移动，或迁移需要改变 protobuf package、field number、RPC、Go ABI。
- C3 的 LSP 消费者全集与基线不一致且未获授权扩展修改范围。
- 新 crate 无法在不保留旧 alias/re-export/双入口的情况下构建。
- 继续工作需要修改 M2/M3、Scheduler 业务、Peer transport 或历史证据。
- 仓库规则、已接受 ADR、Spec、Task 或本 Contract 发生实质冲突。
