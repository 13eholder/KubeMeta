# Task Contract：冷启动入口 devstart 与集成测试迁移

## Status

COMPLETED

## Task

- ID：TASK-007
- Source：`../tasks/todo.md` 的 TASK-007（冷启动入口 devstart 与集成测试迁移）。
- Result：整套冷启动入口可用，server 外部集成测试迁移到真实 Scheduler 与动态 ID。

## Authority Sources

- Repository policy：`AGENTS.md`（代码不新增注释）。
- ADR：`../docs/adr/ADR-052-cold-start-scheduler-integration.md` D1（入口目录与子进程管理、readiness 绑定）。
- Spec：`../spec/integration.md` 修订3「运行边界」「测试迁移」、AC-13。
- Depends on：TASK-004（Server 启动行为、AlreadyBootstrapped panic!、scheduler dev-dependency）、TASK-005（服务端校验职责已迁移）。
- Input Revisions：Spec 修订3；scout 符号清单 2026-10-16（scheduler/src/main.rs、scheduler/src/config.rs:15-60、server/tests/server.rs:201-883、scheduler 具 lib target）。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-007/AC-01 | C1 / P1 | V1 |
| TASK-007/AC-02 | C1 / P2 | V2 |
| TASK-007/AC-04 | C3 / P3 | V3 |

## Change Targets

### C1：devstart 冷启动入口（拟新增）

- File：`client/go/cmd/devstart/main.go`（新增；可按需拆同包文件）
- Type / Structure：main 包，结构不适用
- Function / Method：`main`
- Current Behavior：不适用（新增）。
- Target Behavior：
  - 创建只属于本次部署的临时目录（`os.MkdirTemp`），生成新的非零、非 `math.MaxUint64` cluster_id。
  - 在临时目录下为每个子进程建独立工作目录，并在工作目录内按既有固定相对路径写入配置：cwd `<tmp>/server-work`、配置 `<tmp>/server-work/server/config/config.toml`（client/peer URL、scheduler endpoint、data/snap 绝对路径）；cwd `<tmp>/scheduler-work`、配置 `<tmp>/scheduler-work/scheduler/config/config.toml`（cluster_id、listen_address、advertise_url、data_dir 绝对路径）；端口默认 2380/2379/2381，占用即报错退出并清理（不做占用式分配）。
  - 先 spawn `scheduler`（cwd=`<tmp>/scheduler-work`，二进制经既有固定相对路径读配置，不新增 CLI），readiness：子进程存活且 `GetMembers`（经 `client/go/api/kubemeta` 的 `SchedulerClient`）返回的 cluster_id 等于生成值，预算内轮询；随后同法 spawn `server`（cwd=`<tmp>/server-work`）。
  - 收到 SIGINT/SIGTERM 或任一子进程退出：终止双方、等待退出、删除本次临时目录；总是清理（正常与异常路径）。
  - 打印本次 endpoint、cluster_id 与目录（清理前）。
- Interface：CLI 无参数与 flag（端口、目录策略冻结）；行为开关不存在，调试需求经环境变量以外方式一律不提供。

### C3：server/tests/server.rs 迁移

（原 C2「scheduler 二进制 --config」已撤销，编号不复用：入口经子进程 cwd 与固定相对配置路径提供配置，scheduler crate 零改动。）

- File：`server/tests/server.rs`（修改）
- Function / Method：`server_config` helper 与 9 个测试（:260,299,311,398,525,650,761,818,883）
- Current Behavior：`Config::new(..., 1, 1)` 固定身份；`CLUSTER_ID = 1`、`REGION_ID = 1` 字面量；未经 Scheduler；`test_server_shape_rejections` 断言四模板外 CAS、空 key、负 revision 由 Server 返回 InvalidRequest。
- Target Behavior：每个测试经进程内真实 Scheduler（scheduler crate lib，经 TASK-004 已声明的 dev-dependency；临时目录、端口 0 或唯一端口）完成 Server `start`；cluster_id、store/region/peer ID、epoch 均从 GetMembers/GetRegion 路由结果取得；硬编码身份字面量清零；请求头/断言按动态 ID 更新；原有场景（bind 冲突、端口 0 实际地址、CAS 矩阵、历史读/分页/count/projection、信封拒绝、Region 范围拒绝、并发事务、并发读写）保留；`test_server_shape_rejections` 按 TASK-005 后的新职责重写：保留 wire 拒绝断言（缺字段、end<=start、limit 不可表示），移除业务形状断言（空 key、负 revision、四模板外 CAS），补跨资源 UnrepresentableRange 用例；新增：advertise 端口 0 替换后路由可用、独立外部端口保持、https 拒绝。
- Interface：测试辅助函数签名由执行者定；测试进程外行为不变。

## Preconditions

- TASK-004 完成（`start` 经真实 Scheduler、AlreadyBootstrapped panic!、server/Cargo.toml 已有 scheduler dev-dependency）；TASK-005 完成（服务端校验职责已迁移，形状拒绝测试需按新职责重写）；scheduler crate lib 可用；server/scheduler 二进制均使用固定相对配置路径，入口经子进程 cwd 提供配置。

## Postconditions

- P1：devstart 一键整套冷启动并总是清理；readiness 绑定本次子进程。
- P2：Scheduler 端口被旧实例占用且可响应时，devstart 终止子进程、不启动 Server、清理目录（Spec AC-13）。
- P3：server/tests/server.rs 全部场景在真实 Scheduler 与动态 ID 下通过；无身份字面量残留；形状拒绝场景符合新校验职责。

## Owns

- devstart、server/tests/server.rs。

## Does Not Own

- server crate 生产代码（TASK-002/003/004 产出，只读消费）；clientv3 运行时（TASK-006）；scheduler crate（零改动，含 main.rs/config.rs）；`server/tests/unit/**`；server/Cargo.toml（TASK-004 已声明 dev-dependency）。

## Invariants

- Spec：入口不删除调用者已有目录（只清理自身临时目录）；不实现跨进程续跑。
- `AGENTS.md`：代码不新增注释。

## Interfaces

- Consumes：server/scheduler 二进制的既有固定相对配置路径（cwd 机制）；`client/go/api/kubemeta` 的 SchedulerClient；server crate 公开 `Config`/`bootstrap::start`；scheduler crate lib 公开启动接口（执行时核对实际导出，缺进程内启动出口则停止上报）。
- Produces：devstart 二进制。
- C3 Changes：测试内部 helper，无生产接口。

## Allowed

- 修改/新增 C1、C3 列出文件；devstart 进程管理、配置渲染、测试 helper 的内部实现由执行者决定。

## Ask First

- 需要 server crate 暴露新公开接口供测试；需要 scheduler crate 提供进程内启动出口；端口策略要改变（如支持端口 0 基址或占用式分配）。

## Forbidden

- 清理任何非自身创建的目录；跨进程身份/数据续跑；mock Scheduler；在 server/tests 重新引入固定身份字面量；改动 `client/go/client/**`（TASK-006 领域）与 `scheduler/**`；新增 CLI 参数；新增注释。

## Verification

- V1：AC-01 → 实跑 devstart：Scheduler/Server 就绪后 `GetMembers` cluster_id 匹配；SIGINT 后进程退出、目录删除（集成波次/主模型执行）。
- V2：AC-02 → 先占用 2380 启动真实 scheduler 进程，再跑 devstart → 不启动 Server、子进程终止、目录清理。
- V3：AC-04 → `cargo test -p server --test server` 全过；grep `CLUSTER_ID = 1|REGION_ID = 1` 无命中；形状拒绝场景断言与 TASK-005 后职责一致。
- V4：范围 → `jj diff --summary` 仅限 C1、C3 文件。

## Required Evidence

- 修改文件与符号列表
- V1～V4 命令与结果（集成波次统一执行时列符号与命令）
- Contract deviation，或 `none`
- 与真实代码冲突的上游假设，或 `none`
（2026-10-16 验收：C1/C3 落地，V1/V2/V3 均实跑通过——devstart 整套冷启动 SIGINT 清理目录与端口、2380 被真实 scheduler 占用时不启 Server 且清理、`cargo test -p server --test server` 12 测试全绿、身份字面量 grep 零命中。执行者申报偏离：①渲染配置补 [node] 段（Config.node 无表级 serde 默认，缺失解析失败，首跑实证）；②二进制定位自 cwd 向上查 target/debug 并可用环境变量覆盖（无 CLI）；③Server readiness 以子进程存活 + 本次 cluster_id 的 Range 探针实现（region 0 → RegionNotFound 信封，gRPC OK，对称绑定）；④test_server_shape_rejections 旧 doc comment 随 TASK-005 职责迁移作废改写（登记差异表）；⑤测试 readiness 期限 20s 留并行余量。主模型波3 检查点：`cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo test --workspace`（86+17+132+12+2 全过）、client/go `gofmt -l`/`go test ./...`/`go test -race ./client/v3/... ./internal/compat/...` 全绿。）
（2026-10-16 审查修复轮：B1——删除 5 行净新增注释（reviewer 报告 4 行 + 注释多重集自查另发现 1 行 `// limit 不可表示…`）；I2——probe_route 对 region/leader 缺失中间态改为 `?` 继续轮询，仅完整路由后断言一致性；M10——devstart serverReady 补 `header.GetError() != nil`，要求确实收到 RegionNotFound 业务信封。验证：cargo test -p server --test server 12 全过、clippy --all-targets 干净、fmt 干净、go build/vet 通过、devstart 加严探针后整套启停实跑通过。）

## Stop Conditions

- scheduler crate lib 无进程内启动出口且不允许修改（报告缺失符号）。
- server 公开接口不足以在测试取得动态 ID/路由（报告缺失）。
- devstart 需要新增第三方依赖（报告候选与理由）。
- scout 符号清单与真实代码不符。
