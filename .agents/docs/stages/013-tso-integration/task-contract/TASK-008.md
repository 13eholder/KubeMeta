# Task Contract：Go 客户端消费语义核对

## 状态（Status）

COMPLETED

静态验收（2026-10-17）+ 统一验证回填：`go test ./...` 与 `-race` 通过；核对结论生产代码零修改。证据见 [client-compatibility.md](../verify/client-compatibility.md) 与 [implementation.md](../verify/implementation.md)。

## 父任务（Task）

- ID：TASK-008。
- Source：[任务列表 TASK-008](../tasks/todo.md#task-008)，修订 1。
- Result：TSO 稀疏 revision 经兼容层保持正确对外语义，客户端仍不取号、不盲目重放。

## 权威输入（Authority Sources）

阅读顺序：仓库规则 → [ADR-053](../docs/adr/ADR-053-tso-watermark-read-write.md) D06～D08 → [Spec](../spec/tso-integration.md) R05/R07/R09 → [接口输入](../spec/interfaces.md) S2/S3 的结果语义 → Go 解码、错误与调用方。

版本：ADR 已接受 2026-10-17；Spec 修订 4；接口修订 2；Task 修订 1；Plan 修订 2；设计摘要 `e51c6c1ad1db1f1f605aa26c0c332516bbb7e8a75a572b389b4c88053588ca1f`。无新增 Go 接口要求。

## 验收映射（Acceptance Mapping）

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-008/AC-01 | C1、C3 / P1 | V1 |
| TASK-008/AC-02 | C2、C3 / P2 | V2 |
| TASK-008/AC-03 | C3 / P3 | V3 |

## 变更对象（Change Targets）

### C1：结果解码核对

- File：`client/go/internal/compat/results.go`，核对 compatHeader、protoKeyValue、DecodeRangeResponse 与 CAS 结果解码；仅发现批准范围内实际缺陷时修改。
- 当前：兼容 Header 来自 execution.Revision，KV create/mod/version 原样映射；没有客户端取号。
- 目标：稀疏/空操作之后头 revision 不强制等于最后数据版本；历史读 R 与头 C 分离，CAS 外层/嵌套头与该请求结果一致。保持 header/cluster 与 error/payload 互斥检查。
- Interface：无变化，保持现有全部函数签名、公开类型和 native schema；不得新增 TSO 调用。

### C2：错误分类核对

- File：`client/go/internal/compat/errors.go`，核对 typed kind 到 effect/retry/sentinel 的既有映射；仅实际缺陷时修改。
- 当前：NotAdmitted 可暂时重试，FutureRevision 映射 ErrFutureRev，OutcomeUnknown 不重放；cluster mismatch 保持明确错误。
- 目标：Server 内部 RevisionReject 不穿透 Go，头语义变化不改变结果确定性；不从字符串推导分类、不吞身份错配。保持既有接口签名与类型。
- 消费者 `client/go/client/v3/kv.go`、`txn.go`、`runtime.go` 只读核对，不能借本任务改写运行时。

### C3：证据与现有行为测试

- Files：`client/go/internal/compat/results_test.go`、`errors_test.go`，按实际覆盖缺口增补消费者可见行为；拟新增本契约上层 `verify/client-compatibility.md` 记录核对结果。
- 只读：`client/go/client/v3/kubernetes/client.go`、`interface.go`，确认 Get/List 每次使用 opts.Revision、Continue 只移动起点、响应 Revision 为 C，调用者后续页仍须固定原 R。
- 目标：优先复用既有测试；若生产实现已正确，不增加等价重复用例、转发计数或 mock 回声。真实分页/CAS 场景由 TASK-009 的正式驱动消费本任务核对结果完成。
- Interface：生产签名无变化；报告不代替真实运行验证。

## 接口（Interfaces）

Go 公开接口、proto 生成层、客户端参数正规化与路由发现保持不变。C1/C2 的修改若需要任何导出签名变化，先请求上游裁定；默认只修复现有合同内的结果/错误处理。不存在本轮拟新增的 Go 生产符号。

## 前置与后置（Preconditions / Postconditions）

- 前置：Server 已产生批准的 revision 与信封；Go Client 已绑定 cluster，所有请求仍经过既有正规化。
- P1：头 revision 与 KV 实际版本分离，固定 R 的分页不漂移。
- P2：错误 effect/retry 分类保持，未知写不重放，负 revision 仍在发 RPC 前拒绝。
- P3：客户端未承担 TSO/屏障/自动锁版职责；正确的原代码保持，核对结论有证据。

## 职责（Owns / Does Not Own）

Owns：C1/C2 两生产文件的条件性最小修复、两测试文件和一份拟新增核对报告。
Does Not Own：client/v3 运行时、Kubernetes 包装源文件、normalize、生成物、Go 依赖、Rust 服务、旧文档注释改写。

## 不变量（Invariants）

compat 不反向 import client/v3；生成 API 不手改。客户端无权把 R≤C 的稀疏快照改判未来，也不能将 C 写入返回 KV 的 mod_revision。既有注释中的其他局部变量名不因本设计符号命名而全局重命名。

## 权限（Allowed / Ask First / Forbidden）

- Allowed：上述写集与全 Go 客户端只读核对；验证范围包含现有模块测试。
- Ask First：缺陷实际位于 client/v3 或包装层、需要改公开 API/参数矩阵/生成物时报告，不越界。
- Forbidden：Go TSO 客户端、隐式分页锁版、写 transport 失败自动重放、兼容 fallback、重命名无关符号、生产新增注释。

## 验证（Verification）

由集成负责人在 client/go 运行 `go test ./...` 与 `go test -race ./...`：

- V1：沿用/补充解码行为断言，分别核对头 C、历史 KV 版本和 CAS 头 r；不是仅比较对象复制。
- V2：typed error 的消费者可见 effect/retry/sentinel，确认 FutureRevision、NotAdmitted、OutcomeUnknown 和身份错误没有被合并；未知写不变成可重试。
- V3：只读跟踪 Get/List 的 opts.Revision/Continue 到请求；TASK-009 真实驱动以固定 R 读多页并记录响应头变化。检查无 TSO调用、无未授权源文件变化。

## 必交证据（Required Evidence）

C1/C2 是否无需修改的结论与源码依据、现有/新增行为覆盖、Go 命令结果、真实分页验证输入交接、deviation 或 none。不把“未改代码”误写为“未核对”。中途不跑构建/测试/格式化。

### Required Evidence 回填（2026-10-17）

- C1/C2 核对结论：results.go/errors.go 符合合同、生产零修改（源码依据见核对报告）；补 no-op CAS 头一致性断言（含一次 `del` 绑定遗漏返工，定向复跑通过）。
- V3：只读核对 Get/List opts.Revision/Continue；真实分页/CAS 由 TASK-009 e2e 消费（fixed-R-pagination、historical-read 场景通过）。
- Contract deviation：none。上游冲突：none。

## 停止条件（Stop Conditions）

发现必须改变外部客户端语义或超出写集才能修复的真实问题，报告准确路径/符号和最小权限需求，不通过降低响应校验绕过。
