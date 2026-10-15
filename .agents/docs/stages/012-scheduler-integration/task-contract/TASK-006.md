# Task Contract：Go Client 运行时与 compat 两阶段

## Status

COMPLETED

## Task

- ID：TASK-006
- Source：`../tasks/todo.md` 的 TASK-006（Go Client 运行时与 compat 两阶段）。
- Result：clientv3 经真实 Scheduler 路由完成 Range/CAS，独占业务参数校验，生命周期与集群绑定完整。

## Authority Sources

- Repository policy：`AGENTS.md`（代码不新增注释；已批准的一次性注释例外，范围见 Spec「技术与代码约定」）。
- ADR：`../docs/adr/ADR-052-cold-start-scheduler-integration.md` D4/D5。
- Spec：`../spec/integration.md` 修订3「Client 合同与 ownership」「参数迁移与执行门禁」；`../tasks/plan.md` 共享冻结语义 S4。
- Depends on：TASK-001。
- Input Revisions：Spec 修订3；Plan S4（本任务产出方）；scout 符号清单 2026-10-16（client.go:21-47、txn.go:40、interfaces.go:80-131、config.go:16-88、normalize.go:34-271、errors.go:55-213、kubernetes/client.go:6-114、scheduler_grpc.pb.go:40-60）。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-006/AC-01 | C2 / P1 | V1 |
| TASK-006/AC-02 | C2 / P2 | V1 |
| TASK-006/AC-03 | C1 / P3 | V2 |
| TASK-006/AC-04 | C3, C4 / P4 | V3 |
| TASK-006/AC-05 | C2, C3 / P5 | V4 |
| TASK-006/AC-06 | C7 / P6 | V5 |

## Change Targets

### C1：compat 两阶段拆分

- File：`client/go/internal/compat/normalize.go`（修改）；`client/go/internal/compat/` 测试文件（修改）
- Function / Method：`NormalizeRangeRequest`、`BindRangeRequest`、`NormalizeTxnRequest`、`BindTxnRequest`（均拟新增）；`NormalizeRange`、`NormalizeTxn`（删除）
- Current Behavior：`NormalizeRange/NormalizeTxn(req, header, regionCtx)` 要求调用方先持有 header/RegionContext（含 epoch），缺失即拒绝。
- Target Behavior（S4）：
  - 阶段一 `NormalizeRangeRequest(req *etcdpb.RangeRequest) (*RangeParams, error)`：现有纯参数与形状检查（空 key、负 limit/revision、sort/serializable/revision filters、无界 sentinel、end<=key），产出参数与路由 key/完整范围；不接触 header/RegionContext。
  - 阶段二 `BindRangeRequest(params *RangeParams, header *native.RequestHeader, regionCtx *native.RegionContext) (*native.RangeRequest, error)`：信封存在性检查与组装。
  - Txn 同理：`NormalizeTxnRequest`（现有 compare/操作/失败分支/四模板矩阵检查）+ `BindTxnRequest`（产出 `*native.CasRequest`）。
  - 参数类型 `RangeParams`/`TxnParams`（拟新增）字段由执行者按阶段二需要定。
  - 错误分类沿用 `invalidArgument` 与 rpctypes 兼容错误，不新增错误体系。
- Interface：见 Interfaces C1。

### C2：Client 生命周期与集群绑定

- File：`client/go/client/v3/client.go`（修改）；`client/go/client/v3/config.go`（注释更新，例外范围）
- Function / Method：`New`、`Close`、`Ctx`、`Endpoints`
- Current Behavior：四个入口均 panic 不可用。
- Target Behavior：
  - `New`：Config 支持矩阵校验（消费 Endpoints、DialTimeout、Context、MaxUnaryRetries、BackoffWaitBetween、Logger、LogConfig；其余字段——AutoSyncInterval、DialKeepAliveTime、DialKeepAliveTimeout、MaxCallSendMsgSize、MaxCallRecvMsgSize、TLS、Username、Password、RejectOldCluster、DialOptions、PermitWithoutStream、BackoffJitterFraction——非零/非空时返回具名 unsupported 配置错误，不静默忽略）；连接 Scheduler（Endpoints 为引导地址）；5s 有界发现（取 cfg.Context/DialTimeout 更早期限，零值 Context 等价 Background）经 GetMembers 绑定非零 cluster_id 并初始化路由缓存；失败关闭部分连接，不返回半构造 Client。
  - 响应 cluster 与绑定值不匹配：返回 compat 既有 canonical sentinel `rpctypes.ErrClusterIDMismatch`（经 `internal/compat` 的 MapError/rejectIdentityMismatch 映射，不新增第二套错误类型）；Client 层记 sticky 失败状态，后续调用直接返回同一 sentinel，不自动重绑定。
  - `Close` 幂等：取消后台/在途等待，释放 Scheduler 与 Store 全部连接；`Ctx` 在关闭后结束；`Endpoints()` 返回引导地址副本。
- Interface：见 Interfaces C2。

### C3：KV.Get 与路由

- File：`client/go/client/v3/`（新增实现文件，如 `kv.go`、`runtime.go`，拟新增）
- Function / Method：`KV.Get` 真实实现（接口签名不变）
- Target Behavior：compat 阶段一 → 按路由 key 查缓存/Scheduler GetRegion（leader 缺失预算内等待，完整范围须同一 Region 覆盖）→ 阶段二绑定真实 header/RegionContext → 经 Store client_url 连接（按身份/URL 复用，刷新不使旧结果覆盖新状态）发起数据 RPC；读 transport/暂时拒绝重试，共 1+MaxUnaryRetries 次（零值 3 次）、50ms 退避、可取消；原 context 与客户端关闭 context 合并；响应 header/cluster/必需字段校验沿用 compat。
- Interface：`KV.Get(ctx, key, opts ...OpOption) (*GetResponse, error)` 签名不变。

### C4：Txn.Commit 与写不重放

- File：`client/go/client/v3/txn.go`（修改）
- Function / Method：`(*txn).Commit`
- Current Behavior：panic 不可用。
- Target Behavior：经 compat 两阶段与路由执行 CAS；写只重试确定未生效的拒绝；已发出后 transport 失败与 OutcomeUnknown 保守返回，不重放；禁用 gRPC 默认重试（如 `grpc.WithDisableRetry` 或等价），无 interceptor 重放（DialOptions 已被 C2 拒绝）；远端写不因本地取消而回滚；业务失败输出 compat 兼容错误。
- Interface：`Commit() (*TxnResponse, error)` 签名不变。

### C5：接口实现替换

- File：`client/go/client/v3/interfaces.go`（修改）
- Type / Structure：`unavailableKV`（删除）；`Client` 嵌入成员
- Current Behavior：`Client` 匿名嵌入的 KV 为 `unavailableKV`（panic）。
- Target Behavior：`Client` 的 KV 为真实实现；`unavailableWatcher/Lease/Maintenance/Cluster` 保持显式 panic 不变；不建立第二套执行器。
- Interface：无公开签名变化。

### C6：注释例外执行

- File：`client/go/client/v3/client.go`、`client/go/client/v3/config.go`、`client/go/client/v3/txn.go`、`client/go/client/v3/interfaces.go`、`client/go/client/v3/kubernetes/client.go`（注释修改，例外批准范围）；`client/go/internal/compat/errors.go`（例外增补，用户已批准，见 Spec「技术与代码约定」）
- Current Behavior：注释声称 New/Close/Get/Txn.Commit/连接 runtime 不存在、调用即 panic；Config「只是声明、无 runtime」；errors.go 声称本轮没有执行器消费。
- Target Behavior：仅上述被真实实现直接作废的注释删除或改写为真实行为；C1 中被删除的 `NormalizeRange`/`NormalizeTxn` 的函数注释随函数一并移除（属代码删除）；新增两阶段函数不添加注释；其余注释原样保留；不新增注释。
- Interface：不适用。

### C7：文档同步

- File：`docs/client.md`（修改）
- Current Behavior：声明网络入口 panic、无 runtime。
- Target Behavior：可用调用面（New/Get/Txn/Close/Ctx/Endpoints）、Endpoints 指向 Scheduler 的语义、Config 支持矩阵、cluster 绑定与不匹配行为、生命周期按真实实现更新；未实现能力仍标注显式 panic/unavailable。
- Interface：不适用。

## Preconditions

- TASK-001 完成；Scheduler 已实现合同（Stage 011 封版）可用：GetMembers/GetRegion/路由字段；原生 Store 数据 RPC 由 TASK-004 提供，本任务单测不依赖其完成（纯逻辑与参数测试先行），真实链路验收归 TASK-008。

## Postconditions

- P1：Config 矩阵生效，未消费字段不被静默忽略。
- P2：New 有界发现绑定 cluster_id，失败无半构造 Client。
- P3：S4 两阶段落地，本地参数检查先于数据 RPC，无旧 Normalize* 残留。
- P4：Get/Commit 路由、重试与写不重放语义符合 Spec。
- P5：cluster 不匹配 sticky 失败；Close 幂等释放连接。
- P6：docs/client.md 与真实行为一致。

## Owns

- client/go 全部维护代码与测试（`client/v3/`、`internal/compat/`、`client/v3/kubernetes/`）、docs/client.md。

## Does Not Own

- Rust 任何文件；proto 与生成物（`client/go/api/**` 只读）；devstart（TASK-007）；Scheduler/Server 行为；`client/go/generate.sh` 与生成流程。

## Invariants

- compat 错误分类（errors.go 的 EffectState/ErrorDecision/ClassifyError/MapError）语义不削弱，可复用不复制。
- Spec：写不重放、不匹配不重绑定、未实现接口显式 panic。
- `AGENTS.md`：除 C6 例外范围外不新增/删改注释。

## Interfaces

- Consumes：`client/go/api/kubemeta` 的 `SchedulerClient`/`NewSchedulerClient` 与 KV 数据服务生成客户端（只读）；native proto 类型。
- Produces：S4 两阶段函数；真实 `clientv3.New/Get/Txn/Close/Ctx/Endpoints`；cluster 不匹配统一返回 `rpctypes.ErrClusterIDMismatch`（无新增错误类型）。
- C1 Changes：删除 `NormalizeRange`/`NormalizeTxn`，新增四个两阶段函数与参数类型。
- C1 Callers：compat 测试（本任务同步）；无其他现存调用方。
- C2/C3/C4 Changes：既有签名不变的入口由 panic 变为真实实现；无签名变化。
- C2/C3/C4 Callers：`client/go/client/v3/kubernetes/client.go::New`（:27-28，签名不变，无需修改，仅 C6 注释核对）。

## Allowed

- 修改 C1～C7 列出文件及 client/go 内新增实现/测试文件；内部结构（路由缓存、连接池、重试执行器）由执行者决定。

## Ask First

- 需要修改 proto/生成物；需要为 Config 未消费字段提供真实支持而非拒绝；需要新增第三方依赖。

## Forbidden

- mock Scheduler/Store 业务替身进交付代码（测试可用既有测试基础设施，但不得新增伪造成功路径）；gRPC 默认重试或自定义重试 interceptor；默认 region/epoch；自动重绑定 cluster；第二套 KV 执行器；改 `client/go/api/**`。

## Verification

- V1：AC-01/AC-02 → `go test ./client/v3/...`：Config 矩阵逐字段拒绝（TLS/认证/DialOptions/AutoSyncInterval/keepalive/消息大小/RejectOldCluster/PermitWithoutStream/BackoffJitterFraction）、零值 Context、发现期限与失败关闭（可用真实 net 监听桩验证传输层行为，不伪造业务语义）。
- V2：AC-03 → `go test ./internal/compat/...`：两阶段各自覆盖原 Normalize* 全部断言；阶段一不接触身份。
- V3：AC-04 → 单测：路由缓存命中/刷新、leader 缺失等待与取消、读重试次数与退避、写发出后 transport 失败不重放（调用计数断言）。
- V4：AC-05 → 单测：cluster 不匹配后持续失败、Close 幂等（重复调用）、Ctx 结束。
- V5：AC-06 → docs/client.md 与 C2～C5 行为逐项一致；无"调用即 panic"残留于已实现入口。
- V6：范围 → `jj diff --summary` 仅限 client/go 维护代码与 docs/client.md；`client/go/api/**` 无 diff。

## Required Evidence

- 修改文件与符号列表
- 执行的 go test 命令与结果（集成波次统一运行时可只列测试符号）
- Contract deviation，或 `none`
- 与真实代码冲突的上游假设，或 `none`
（2026-10-16 验收：`go test ./...` 与 `go test -race ./client/v3/... ./internal/compat/...` 全绿（执行者运行，主模型在 client/go 复跑确认）、`gofmt -l` 无输出；写集仅 client/go 维护代码与 docs/client.md，`client/go/api/**` 零 diff。三处边界事实上报：①normalize.go 包注释「本轮没有执行器」已被作废，超出 C6 枚举范围未改，待用户裁决是否追加例外；②docs/assets/client-bridge.svg 仍引用旧 Normalize* 函数名，超出 C7 写集未改，待裁决；③kubernetes/interface.go 与 compact_op.go 注释与真实实现不冲突，保留。deviation `none`。）
（2026-10-16 裁决执行：用户授权两项例外增补后，normalize.go 包注释末句已由执行者改写为「由 client/v3 的执行器消费并持有重试预算」（gofmt 无输出、go test ./internal/compat/... 通过）；docs/assets/client-bridge.svg 适配层标签由主模型更新为两阶段函数命名。Spec 修订3 例外清单与 Stage 差异表已同步。）
（2026-10-16 审查修复轮：I1——`MaxUnaryRetries` 为 uint，`^uint(0)` 与 `uint(math.MaxInt)` 使 `1+int(v)` 非正、Get/Commit 零次尝试后返回 (nil, nil) 静默成功；validateConfig 现拒绝 `>uint(math.MaxInt-1)`（unsupportedConfigError，Field=MaxUnaryRetries），attempts() 语义未改；补三条子测试（两种越界拒绝 + MaxInt-1 边界接受）。验证：gofmt 无输出、go test ./client/v3/... 通过。）

## Stop Conditions

- Scheduler/KV 生成客户端缺少所需 RPC 或字段（报告具体符号）。
- compat 现有检查无法在无身份上下文下拆分（报告具体检查项）。
- 需要修改 proto、生成物或新增依赖。
- scout 符号清单与真实代码不符。
