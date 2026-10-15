# Task Contract：迁移 Scheduler 协议与全部消费者

## Status

COMPLETED

2026-10-15 `SchedulerContractReviewer` 多轮复审最终 AGREE；前置依赖已满足。
2026-10-15 B1 主模型串行验收通过（V1～V5 证据见下）。

## Task

- ID：TASK-011
- Source：`.agents/docs/stages/011-scheduler-metadata/tasks/todo.md` 的“TASK-011：迁移 Scheduler 协议与全部消费者”
- Result：按最终 Scheduler Spec 一次迁移 native schema、Rust/Go 生成物和全部现有消费者，不保留旧协议入口。

## Authority Sources

- Repository policy：`AGENTS.md` 的生成物、单版本与“不新增注释”硬规则；`.agents/docs/conventions/delegation.md`。
- ADR：`.agents/docs/stages/011-scheduler-metadata/docs/adr/ADR-050-scheduler-runtime-identity-and-persistence.md` D7。
- Spec：`.agents/docs/stages/011-scheduler-metadata/spec/scheduler-metadata.md` §3、§13、§16、AC-10。
- Depends on：TASK-009 已完成；`protos/` 与 `crates/kubemeta-proto` 是唯一 schema／Rust 生成入口。
- Input Revisions：用户于 2026-10-15 接受 ADR-050／Scheduler Spec；生产代码基线为 jj commit `34074a7f2733`。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-011/AC-01 | C1 / P1 | V1 |
| TASK-011/AC-02 | C2、C3 / P2 | V2、V3 |
| TASK-011/AC-03 | C4、C5 / P3 | V4 |
| TASK-011/AC-04 | C1～C5 / P4 | V1～V5 |

## Change Targets

### C1：Native protobuf schema

- File：`protos/kubemeta/meta.proto`、`error.proto`、`scheduler.proto`（修改）。
- Type / Structure：`Store`、`Interval`、`Region`、`KeyOutOfRegion`、`BootstrapRequest`、`PutStoreResponse`、`StoreNotFound`、`IdExhausted`、`Error.kind`。
- Function / Method：Scheduler 13 个 RPC 定义保持。
- Current Behavior：Store 只有 `address`；有限 Region 使用 optional 端点的 `RegionRange`；Bootstrap 携完整 Store；错误 kind 止于 12。
- Target Behavior：精确应用 Spec §3 的字段号、reserved 名称和 oneof 编号；按用户一次性批准删除 `RegionRange` 上“字段缺失表示无界限”的失效注释且不补写，其他既有注释原样保留；生成器拥有的注释变化不算手工新增。
- Interface：见 Interfaces 的 C1。

### C2：Rust 生成入口

- File：`crates/kubemeta-proto/build.rs`、`src/lib.rs`（只读配置）；`OUT_DIR` 生成物（构建生成，不提交）。
- Type / Structure：`kubemeta_proto::kubemeta`。
- Function / Method：build script 的四份 native 输入保持。
- Current Behavior：从旧 schema 生成类型和 Scheduler trait。
- Target Behavior：从 C1 全量生成新类型；不修改 build 配置，不提交 Rust 生成物。
- Interface：见 Interfaces 的 C2。

### C3：Server Rust 消费者

- File：`server/src/service.rs`、`server/tests/unit/service.rs`、`server/tests/unit/service/kv.rs`、`server/tests/server.rs`（修改）；`server/src/service/kv/convert.rs`（只读核对，只有真实编译变化时 Ask First）。
- Type / Structure：`native::Interval`、`KeyOutOfRegion.current_range`。
- Function / Method：`server::service::region_description` 及对应断言。
- Current Behavior：构造 optional 端点 `RegionRange`。
- Target Behavior：构造有限 `Interval { start_key, end_key }`；数据面 `KeyInterval`／`KeyRange` 行为不变。
- Interface：见 Interfaces 的 C3。

### C4：Go 生成物

- File：`client/go/generate.sh`（只读）；`client/go/api/kubemeta/*.pb.go`、`*_grpc.pb.go`（仅脚本生成）。
- Type / Structure：C1 对应 Go 消息、字段和 error kind。
- Function / Method：冻结生成脚本行为不变。
- Current Behavior：生成旧 native schema。
- Target Behavior：脚本全量重生成且连续两次字节稳定；生成物不得手改。
- Interface：见 Interfaces 的 C4。

### C5：Go compat 边界

- File：`client/go/internal/compat/**`（只读；若编译要求机械枚举迁移则 Ask First）。
- Type / Structure：错误分类和重试语义。
- Function / Method：现有转换函数。
- Current Behavior：未知 native kind 保守分类。
- Target Behavior：StoreNotFound／IdExhausted 不触发猜测性重试或新增 etcd sentinel；未知分支语义保持。
- Interface：见 Interfaces 的 C5。

## Preconditions

- C1 是唯一 schema 变更；不修改 RPC 数量、方法名和编号。
- 当前没有 Scheduler 生产 handler 需要兼容旧 DTO。
- 所有生成动作只经现有 Rust build script 和 Go `generate.sh`。

## Postconditions

- P1：三份 schema 与 Spec §3 完全一致，旧字段按 protobuf 规则 reserved。
- P2：Rust Server 消费者只使用 `Interval`，数据面协议行为不变。
- P3：Go 生成稳定，compat 仍对未知错误保守处理。
- P4：生产 schema、Rust/Go 生成物和现行源码消费者不存在旧 `RegionRange` 类型、`Store.address` 字段访问、Bootstrap Store 字段、alias、re-export 或 adapter；历史 Stage/ADR/Contract 和仍合法的 `SchedulerMember.address`／`AddressOccupied.address` 不在清除范围。

## Owns

- Native schema 单版本迁移、生成物刷新和现有 Rust／Go 消费者机械迁移。

## Does Not Own

- Scheduler 业务实现、错误业务映射逻辑、Go 网络客户端、Server 数据面行为重构、共享 crate 或启动流程。

## Invariants

- ADR-050 D7：业务错误仍走 ResponseHeader，13 个 RPC 和 Tso schema 保留。
- Spec §3：字段号和 reserved 是 wire 合同，不得重排或复用。
- `AGENTS.md` 与用户例外：不手工新增注释；仅删除已批准的失效 RegionRange 注释；其他迁移注释逐字保留；生成器注释归生成物所有。

## Interfaces

- Consumes：当前 `kubemeta_proto::kubemeta` 和 Go native API。
- Produces：Spec §3 的单一 Rust/Go wire API。
- C1 Changes：字段和消息按 Spec §3 clean cutover；无兼容 alias。
- C1 Callers：C2～C5，以及后续 TASK-017。
- C2 Changes：生成模块路径不变，生成类型变化。
- C2 Callers：Server 与 Scheduler crates。
- C3 Changes：仅 Region 描述 wire 类型变化；函数业务语义不变。
- C3 Callers：PeerError 编码和现有 Server 测试。
- C4 Changes：生成 API 与 C1 同步。
- C4 Callers：Go facade/compat；不新增网络行为。
- C5 Changes：无变化，除非生成枚举导致编译期机械调整；任何语义调整先 Ask First。

## Allowed

- 修改 C1、C3、脚本生成的 C4；运行生成器和后续 Contract 验证命令。
- 在已列 Server 测试中更新消费者可见协议断言。

## Ask First

- 任一现有 RPC、field number 或 error kind 编号必须偏离 Spec。
- compat 需要新增重试、sentinel 或状态码语义。
- LSP 发现 C3 列表外的真实旧类型消费者。

## Forbidden

- 旧字段 alias/re-export、双 schema、手改生成物、旧 DTO adapter。
- 实现 Scheduler handler、Go 网络连接或顺带重构 Server。
- 手工新增代码/proto 注释，或改写／删除批准例外之外的迁移注释。

## Verification

- V1：C1/P1 → protobuf/Rust/Go 生成成功并核对字段号、reserved、13 个 RPC。
- V2：C2/C3/P2 → LSP references 与 Server 定向测试；只在 `protos/kubemeta`、`crates/kubemeta-proto` 生成 API、`server/src`、`server/tests` 和 `client/go/api/kubemeta` 检查旧 `RegionRange` 类型/Store 字段消费为零，排除历史文档和合法同名 address 字段。
- V3：Server 数据面真实回归 → 现有 Server 集成路径通过，KeyInterval 行为不变。
- V4：C4/C5/P3 → Go 连续生成校验和一致且 `go test ./...` 通过，compat 无语义扩张。
- V5：范围检查 → 生产 schema/源码/生成物无手工生成、alias、shim、Scheduler 业务或未批准注释变化；历史 Stage/ADR 不改写。

## Required Evidence

- 修改／生成文件与符号：`protos/kubemeta/{meta,error,scheduler}.proto`（`Interval` 替代 `RegionRange`、`Store` 字段 2 更名 `client_url` 并新增 `peer_url=3`、`BootstrapRequest` 删 `store=2` 加 `reserved 2/"store"` 与 `store_id=4`、`PutStoreResponse.store=2`、`Error.kind` 增 `store_not_found=13`／`id_exhausted=14`、新增 `StoreNotFound`／`IdExhausted` 消息）；`server/src/service.rs::region_description` 返回 `Option<native::Interval>`；`server/tests/unit/service.rs`、`server/tests/unit/service/kv.rs`、`server/tests/server.rs` 断言迁移；`client/go/api/kubemeta/{meta,error,scheduler}.pb.go` 由 `generate.sh` 重生成。
- V1 通过：`cargo build --workspace` EXIT=0（Rust 全量生成成功）；proto diff 逐字段核对与 Spec §3 一致，13 个 RPC 与编号未动，`AllocId` 字段号保持。
- V2 通过：`RegionRange`／`Store.address`／Bootstrap Store 字段在 protos、server、scheduler、crates 及 client/go 非生成源码中 grep 零命中；重生成后生成物同步清零。
- V3 通过：`cargo test --workspace` 90 passed／0 failed（server lib 48、`server/tests/server.rs` 9 含数据面回归，`KeyInterval` 行为不变）。
- V4 通过：`client/go` 连续两次 `generate.sh` 后 12 个生成文件 sha256 全等；`go test ./...` 全部 ok；`internal/compat/**` 无 diff，未知 kind 保守分类保持。
- V5 通过：`jj diff --stat` 恰为 C1／C3／C4 文件集；无手改生成物、alias、shim、Scheduler 业务；新增注释为零；`cargo fmt --all -- --check` 通过。
- Contract deviation：none。执行者两处边界内判断：`Store.address` 按 Spec §3.1 属字段 2 更名复用，未加 `reserved "address"`；`AllocId` 字段号以 Spec §3.2 为准，未采用 ADR-049 早期草案。
- 与真实代码冲突的上游假设：none（`server/src/config.rs::client_url` 为 Server 自身配置字段，与 proto `Store.client_url` 无关，未触碰）。

## Stop Conditions

- schema 需要偏离已接受字段号／reserved／RPC 合同。
- 发现不能机械迁移的外部消费者或 compat 语义选择。
- 继续工作需要进入 Scheduler 业务、Go 网络或未授权 Server 路径。
