# Task Contract：Go 资源形状正规化端口与测试迁移

## Status

COMPLETED（2026-10-23 主模型验收：C1～C4 与 diff 逐项一致；`go test ./internal/compat/ ./client/v3/ -count=1` 全绿；`go build ./... && go test ./...` 通过；执行者改动恰好四文件、四冻结符号未导出、`go.mod/go.sum` 无变更、无新增注释。V3 工作区总文件数受主模型并行 TASK-002 编辑影响，按路径核对四文件成立）

## Task

- ID：TASK-001
- Source：`tasks/todo.md` 的 TASK-001（AC-01、AC-02）
- Result：`client/go/internal/compat` 在发出数据 RPC 前本地执行单资源五形态正规化判定，既有跨 Region 断言迁移，合规调用面行为不变。

## Authority Sources

- Repository policy：`AGENTS.md`（硬规则：代码不得新增注释、JJ 管理、只处理当前 Stage）；`.agents/docs/architecture/invariants.md`（受信部署前提）；`.agents/docs/architecture/api-subset.md`（客户端独占业务形状矩阵）。
- ADR：`docs/adr/ADR-066-client-exclusive-validation.md`（已接受 R2，D1/D2/D3 为本任务边界）。
- Spec：`spec/client-exclusive-validation.md`（已批准 R3，S1 算法语义与用例表为冻结权威，A01/A02 为验收）。
- Depends on：无其他 Task；输入即上述已批准产物与现有源码。
- Input Revisions：ADR-066 R2（2026-10-23 reviewer AGREE）；Spec R3（2026-10-23 reviewer AGREE，冻结接口依据为其中 I1 节）；父 Task：`tasks/todo.md` R1 的 TASK-001（AC-01、AC-02）；审查记录 `verify/review-adr-spec.md`。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-001/AC-01 | C2、C3 / P1 | V1 |
| TASK-001/AC-02 | C1、C4 / P2 | V2、V3 |

## Change Targets

### C1：`NormalizeRangeRequest` 插入资源形状判定

- File：`client/go/internal/compat/normalize.go`（修改）
- Type / Structure：`compat` 包
- Function / Method：`NormalizeRangeRequest`
- Current Behavior：依次检查 nil、空 key（`ErrEmptyKey`）、负 limit、负 revision、sort、serializable、revision filter；随后构造 `RangeParams`（`normalize.go:72-78`）；再在 switch 中检查无界 sentinel（`"\x00"`）与 `range_end <= key` 并在 default 分支填入 end（`normalize.go:79-87`）；不检查资源形状。
- Target Behavior：既有检查全部保持原顺序、原错误形态与参数内容；仅当 `range_end` 非空（区间路径）时，在全部既有检查（含 sentinel 与区间有序）通过之后、构造 `RangeParams` 之前调用 `checkResourceRange(req.Key, req.RangeEnd)` 并返回其错误（Spec R3 S1 冻结的插入顺序）；点读路径不新增任何检查。为满足该顺序，必须在 C1 内调整 `RangeParams` 构造表达的位置（如移到 switch 之后），不改变各检查的优先级与拒绝语义。
- Interface：见 Interfaces 的 C1 条目。

### C2：资源形状判定私有实现

- File：`client/go/internal/compat/normalize_range.go`（拟新增，固定为该文件）
- Type / Structure：包私有函数，不导出（拟新增）
- Function / Method：Spec R3 I1 冻结的四个符号，名称与签名不变：`checkResourceRange(key, end []byte) error`、`isPrefixRangeEnd(prefix, end []byte) bool`、`isResourcePrefix(prefix []byte) bool`、`splitResourceKey(key []byte) (resource, suffix []byte)`；额外私有 helper 的命名、拆分与全部函数体实现由执行者决定
- Current Behavior：不适用（新增）
- Target Behavior：语义与 Spec R3 S1「算法语义」节逐条等价（五形态判定、prefix-end 构造、资源前缀布局规则、splitResourceKey 零基索引公式），该节为冻结权威，执行者不重新推导；对 Spec S1 用例表 A1～A8 接受、R1～R8 拒绝；拒绝返回既有 helper `invalidArgument("range cannot be normalized to a single resource range")`。前置条件 `len(end) > 0 && end > key` 由 C1 调用点的既有 sentinel 与区间有序检查保证，函数内不重复检查。
- Interface：见 Interfaces 的 C2 条目。

### C3：用例表行为测试

- File：`client/go/internal/compat/normalize_test.go`（修改）
- Type / Structure：测试函数（拟新增，命名执行者自定）
- Function / Method：新增表驱动测试
- Current Behavior：现有测试不覆盖资源形状。
- Target Behavior：对 Spec S1 用例表全部 16 行逐行断言接受/拒绝（经 `NormalizeRangeRequest` 端到端进入，拒绝时断言 gRPC code 为 InvalidArgument）；另断言点读（无 `RangeEnd`）任意 key——含非 `/registry/` key——不因资源形状被拒绝。
- Interface：测试符号为包内私有，无对外接口。

### C4：跨 Region 断言迁移

- File：`client/go/client/v3/kv_test.go`（修改）
- Type / Structure：`TestGetRejectsShapesBeforeDataRPC`
- Function / Method：同上
- Current Behavior：`Get("/registry/pods/", WithRange("/registry1"))` 断言 `codes.FailedPrecondition`；尾部断言 `scheduler.regionCalls() == 1`（该用例曾到达路由）。
- Target Behavior：该用例断言 `codes.InvalidArgument`；尾部断言改为 `regionCalls() == 0`（任何被拒形状均不触发路由）；`store.rangeCalls() == 0` 与空 key、无界 sentinel 两个既有子用例保持。
- Interface：仅测试断言变化，无生产接口变化。

## Preconditions

- Spec R3 S1 的算法语义与 16 行用例表已冻结，与 Rust `server/src/command/kv.rs` 实际行为经 reviewer 逐行静态推演一致；执行者直接消费，不重新设计。
- `invalidArgument` helper（`normalize.go:21-24`）已存在，返回 gRPC InvalidArgument。
- `NormalizeRangeRequest` 的生产调用方只有 `client/go/client/v3/kv.go:21`，错误直接向调用方返回、先于 `c.route`。

## Postconditions

- P1（对应 C2、C3）：Go 行为测试对 Spec S1 用例表 16 行全部通过，逐行可追溯；点读路径行为不变。
- P2（对应 C1、C4）：不合规区间在正规化阶段返回 InvalidArgument，不发生 Region 查询与数据 RPC；`go build ./... && go test ./...` 全绿。
- P3：改动文件集合恰好为 C1～C4 四个文件；无新增导出符号、无新依赖、无新增代码注释。

## Owns

- compat 包内资源形状判定的实现与其行为测试。
- `kv_test.go` 中 `TestGetRejectsShapesBeforeDataRPC` 的断言迁移。

## Does Not Own

- Rust 侧任何文件、`protos/`、`crates/`、`scheduler/`（零改动，Spec S2）。
- `kubernetes/interface.go` 合同注释与 `api-subset.md` 澄清（TASK-002，主模型）。
- `verify/` 证据文档、文档链接检查（TASK-002）。
- Txn 正规化矩阵、路由/重试/缓存策略、错误映射（`errors.go`/`results.go`）、op/compare 表达层。

## Invariants

- Spec R3 S1 用例表：16 行接受/拒绝判定为冻结权威，逐行等价，不得增删改。
- 检查顺序：空 key（`ErrEmptyKey`）等既有检查先于资源形状判定；资源形状判定先于路由与数据 RPC。
- 点读路径不新增资源形状检查（与服务端 Point 分支一致，ADR-066 D1）。
- `AGENTS.md`：代码不得新增注释；不新增依赖。
- Spec S2：`server/`、`protos/`、`crates/`、`scheduler/` 零改动。

## Interfaces

- Consumes：`NormalizeRangeRequest` 既有签名 `func NormalizeRangeRequest(req *etcdpb.RangeRequest) (*RangeParams, error)`；`invalidArgument(reason string) error`。
- Produces：`NormalizeRangeRequest` 对不合规区间新增本地 `InvalidArgument` 返回；无新导出符号。
- C1 Changes：无变化，保持现有签名和类型。
- C1 Callers：`client/go/client/v3/kv.go:21` 的 `KV.Get`，直接返回该 error，无需修改；`Txn` 路径不消费本判定。
- C2 Changes：拟新增包私有符号，不进入 compat 包导出面。
- C4 Callers：测试函数，无调用方。

## Allowed

- 修改 C1、C3、C4；新增 C2（固定文件 `normalize_range.go`）。
- C2 中四个冻结符号之外的额外私有 helper 命名/拆分、全部函数体实现与局部数据结构由执行者决定。
- 运行 `go build`、`go test`、`gofmt`、`grep`/`git` 只读检查。

## Ask First

- 需要编辑 C1～C4 之外的任何文件。
- 需要修改 `kv_test.go` 中除 `TestGetRejectsShapesBeforeDataRPC` 外的既有测试，或 `normalize_test.go` 既有用例。
- 认为 Spec 用例表某行与 Rust 源码实际行为冲突（此时停止并按 Stop Conditions 上报，不自行"修正"实现迁就任一侧）。

## Forbidden

- 修改 `server/`、`protos/`、`crates/`、`scheduler/` 任何文件；运行 proto 生成器。
- 新增导出符号、新依赖、`go.mod`/`go.sum` 变更。
- 新增代码注释（含 doc 注释）；修改既有注释。
- 在点读或 Txn 路径添加资源形状检查；改动 Txn 矩阵、op/compare 表达层、错误映射。
- 为空 key 之外的拒绝引入新错误类型或 etcd sentinel；改变 `invalidArgument` 既有语义。
- 删除、跳过或弱化任何既有测试（C4 指定的断言迁移除外）。

## Verification

- V1（AC-01）：工作目录 `client/go`，执行 `go test ./internal/compat/ -v`：C3 新增表驱动测试对用例表 A1～A8 接受、R1～R8 拒绝逐行通过，拒绝断言 codes.InvalidArgument；点读任意 key 不受影响；包内既有测试同步通过。
- V2（AC-02）：工作目录 `client/go`，执行 `go build ./... && go test ./...` 全绿；其中 `go test ./client/v3/ -run TestGetRejectsShapesBeforeDataRPC -v` 断言 InvalidArgument、`regionCalls()==0`、`rangeCalls()==0`。
- V3（架构合规）：工作目录仓库根，`jj diff --stat`（或等价只读命令）显示改动恰好为 C1～C4 四文件；`grep -rn "checkResourceRange\|isPrefixRangeEnd\|isResourcePrefix\|splitResourceKey" client/go` 仅命中 compat 包且符号未导出；`git diff -- client/go/go.mod client/go/go.sum` 为空。

## Required Evidence

- 修改文件与符号列表，包括实现期间新增的私有 helper
- 执行的命令与结果
- Contract deviation，或 `none`
- 与真实代码冲突的上游假设，或 `none`

## Stop Conditions

- 发现 Spec S1 用例表或算法语义与 Rust `server/src/command/kv.rs` 实际行为冲突的证据。
- 完成目标必须修改 Allowed 之外的文件或既有测试。
- ADR/Spec/仓库规则与真实代码之间的其他冲突。
- `NormalizeRangeRequest` 出现 `kv.go:21` 以外的生产调用方且其行为需要同步。

## Required Evidence（验收回填）

- 修改文件与符号：`normalize.go`（`NormalizeRangeRequest`，构造移位+插入判定）、`normalize_range.go`（新增 `checkResourceRange`/`isPrefixRangeEnd`/`isResourcePrefix`/`splitResourceKey` + 私有辅助 `isResourceLayout`）、`normalize_test.go`（新增 `TestNormalizeResourceRangeShapes`、`TestNormalizePointReadAcceptsArbitraryKeys`）、`kv_test.go`（`TestGetRejectsShapesBeforeDataRPC` 断言迁移）。
- 命令与结果：V1 `go test ./internal/compat/ -v` 通过；V2 `go build ./... && go test ./...` 通过、`TestGetRejectsShapesBeforeDataRPC` 断言 InvalidArgument/零 RPC 通过；主模型独立复跑 `go test ./internal/compat/ ./client/v3/ -count=1` 通过。
- Contract deviation：V3 的"工作区总差异恰为四文件"因主模型并行编辑无法在工作区层面成立，按路径核对为执行者恰好四文件；其余 none。
- 与真实代码冲突的上游假设：none（Rust 算法语义与 Spec 一致；生产调用方仅 `kv.go`）。
