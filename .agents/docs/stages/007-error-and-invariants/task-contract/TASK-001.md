# Task Contract：描述与登记冲突 fail-fast

## Status

COMPLETED（2026-09-23）。用户已整体接受 ADR-036 r4/Spec r4/Task r4。Main 核验后分派，Task001Executor 执行，Main 集成验证通过：cargo check -p server 干净、node::/router::/peer:: 单测 6 过、service::kv 多 Region 测试 1 过、--test server 集成 6 过（含生产 bind 固定描述路径）；执行者手工格式有 3 处 assert 断行不符 rustfmt，Main 在集成时执行 cargo fmt 修正并复验 fmt --check 干净、全部测试重跑通过。改动恰为 C1–C3 授权的 5 文件，无合同外调用方。

## Task

ID：TASK-001；来源：[Task](../tasks/todo.md) TASK-001。目标：内部描述/登记冲突不得作为可恢复错误继续。

## Authority Sources

[ADR-036 r4](../docs/adr/ADR-036-error-boundaries-and-invariants.md)、[Spec r4](../spec/error-handling.md)、[系统不变量](../../../architecture/invariants.md)。部分接口方向已获用户逐项裁定，其余设计尚待整体批准；LSP 对 `StoreMeta::add_region` 返回 22 处引用，当前代码以实施前版本重新核对。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-001/AC-01 | C1 / P1 | V1 |
| TASK-001/AC-02 | C2 / P2 | V1 |
| TASK-001/AC-03 | C1、C2、C3 / P3 | V2 |

## Change Targets

- C1：`server/src/node.rs::StoreMeta::add_region` 与 `region_bounds` 的 fail-fast；`NodeStorage::add_peer`/`bootstrap` 仅适配登记结果，不重排发布路径。
- C2：`server/src/router.rs::Router::register` fail-fast，删除无法再产生的 `RegisterError`。
- C3：`server/src/server.rs::Server::bind` 仅固定描述 `add_region(...).context("describe production region 1")?` 的返回值调用尾端；`server/src/peer.rs` 测试 helper `ctx_with_region` 中一处 `.add_region(...).unwrap()`；`server/src/service/kv.rs` 测试模块 `store` 与 `test_multiple_regions_response_identity` 中三处 `.add_region(...).unwrap()`；以及 C1/C2 两文件内的现有测试与调用方。只作新 `()` 返回的机械迁移，不碰上述跨文件位置的其他生产逻辑、测试语义和公共错误类型。若 LSP 再发现其它调用方，先停下报告并更新合同。

## Preconditions / Postconditions

- 前置：ADR/Spec/Task 整体获批；保持已裁定的 `create_peer` 参数和描述先行/共享后只创建已描述 Peer 的顺序；重新用可用 LSP references 核对 `add_region`、`register`、`add_peer` 的全部调用方。
- P1：非法、重复、重叠描述在插入前 fail-fast，旧描述不被覆盖。
- P2：重复 Peer 登记 fail-fast，不替换旧句柄；未注册请求仍返回 `Unavailable`。
- P3：所有旧可恢复错误调用方及测试迁移，包括 server.rs 固定描述和 peer.rs/service/kv.rs 测试 helper 的机械返回值迁移；生产固定 Region 路径及相关测试目标可编译。

## Owns / Does Not Own

拥有 C1/C2 与 C3 中列出的精确调用尾端/测试 helper 机械迁移；不拥有 `server/src/server.rs::Server::bind` 的其余启动错误改造（TASK-002）、`server/src/service/kv.rs` 的 KvStore 生产逻辑、`create_peer` 未描述 ID 的 fail-fast 修改（TASK-002）、Raft 错误、服务映射或新发布方案。其余跨模块内部仅只读：`server/src/{service,command,config}.rs`、`server/src/raft/` 与 `server/tests/`，不授权写入。

## Invariants / Interfaces

最高优先级 Store 唯一描述/Peer、合法 ID/区间、共享后不可变；唯一正常请求错误出口在 Router/Peer。拟议签名 `add_region/register/add_peer -> ()` 必须由获批 Spec 确认并迁移所有调用；不可保留无效 `Result` 兼容入口。

## Allowed / Ask First / Forbidden

仅 C1–C3 可写；C3 跨文件权限严格限于上述调用尾端，不得因位于 server.rs/peer.rs/service/kv.rs 而扩展改动。其它文件、引入依赖、重排 `bootstrap`、修改 `Server::bind` 其余错误处理、新增恢复/故障注入或修改发布可见性均先报告。代码写者串行；执行者跳过格式、lint、构建与测试，由 Main 集成验证。禁止提交或封版。

## Verification / Required Evidence

V1：Main 验证通过：`test_region_descriptors_invalid`（catch_unwind 后断言描述表未改动）、`test_duplicate_region_preserves_peer`（panic 后原 Peer 真实写读、未注册 Region 9 仍 `Unavailable`）、`test_peer_registration_visibility`、`--test server` 生产 bind 路径。V2：Main 以 git diff 全量核对改动仅限授权尾端，`RegisterError` 在 src/ 内零引用；首轮 fmt --check 误报干净系 Main 管道退出码捕获错误，TASK-003 集成时发现并由 Main 运行 cargo fmt 修正、复验干净。Deviation：region_bounds 增加 region_id 诊断参数、register panic 前显式 drop 写锁（避免锁中毒）、新增私有测试 helper assert_add_region_panics——均为 Spec「携带 Region ID 诊断」与可观测性的直接落实，未越出 C1–C3。

## Stop Conditions

发现签名迁移要求改动 `create_peer` 的参数、现有描述先行顺序或未授权文件，或与最高优先级不变量冲突，立即停止并上报；不得自行设计发布机制。
