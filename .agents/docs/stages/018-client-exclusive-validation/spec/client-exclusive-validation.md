# Spec：客户端独占校验闭环

**修订号**：R3
**状态**：已批准；设计门禁 reviewer Stage018DesignReview 对最终版明确 AGREE（实施前），审查记录见[设计门禁审查](../verify/review-adr-spec.md)。
**日期**：2026-10-23

R2 按设计门禁审查修订：用例表 R5 修正（两级无点形状实际被 Rust 按资源内子范围接受，移入 A8；新 R5 为无尾 `/` 两级无点拒绝）、拆分双端等价证据（Go 行为测试 + Rust 静态推演与覆盖清单）、记录跨 Region 区间错误码变化（FailedPrecondition→本地 InvalidArgument）及既有断言迁移。R3 按复审修订：splitResourceKey 公式改为显式零基索引并附 CRD 示例，算法语义不变。

## 目标与权威

完成协同设计的校验闭环：Go Client 在发出数据 RPC 前独占全部业务形状校验，服务端保持 wire 解码、类型化领域拒绝与状态门禁零改动。决定理由由 [ADR-066](../docs/adr/ADR-066-client-exclusive-validation.md) 拥有；本规范拥有目标行为、算法语义与验收要求。系统不变量仍由[正本](../../../architecture/invariants.md)裁定，协议合同正本为 [api-subset](../../../architecture/api-subset.md)。

保留 Go 1.25 module `client/go`、Rust 2024、现有 proto 与全部服务端行为。本轮唯一代码改动面是 `client/go`；唯一文档改动面是 `client/go` 接口合同与 `.agents/docs/architecture/api-subset.md`。

## S1：Go 资源形状正规化端口

### 插入点

`client/go/internal/compat/normalize.go` 的 `NormalizeRangeRequest`，在现有全部检查（nil、空 key、负 limit、负 revision、sort、serializable、revision filter、无界 sentinel、`range_end <= key`）之后、构造 `RangeParams` 之前执行；仅当 `range_end` 非空（区间路径）时调用。点读路径不检查资源形状，与服务端 Point 分支行为一致。Txn 路径不新增检查。

**拒绝优先级变化（既有行为差异，须记录并迁移断言）**：正规化先于路由与数据 RPC。此前不能被单 Region 覆盖的区间（如 `Get("/registry/pods/", WithRange("/registry1"))`）走路由覆盖检查返回 `FailedPrecondition` 并伴随一次 Scheduler Region 查询（`runtime.go:451-452`，既有断言 `client/go/client/v3/kv_test.go:93-102`）；本轮后此类区间在正规化阶段本地返回 `InvalidArgument`，零 Region 查询、零数据 RPC。该既有测试迁移为断言 `InvalidArgument` 与零 RPC，作为 A02 证据的一部分。原经服务端 `UnrepresentableRange` 拒绝的请求公开类别不变（仍为 InvalidArgument）。

### 算法语义（与 Rust `ValidatedRange::new` 逐项等价）

判定函数记为 `checkResourceRange(key, end []byte) error`，输入保证 `len(end) > 0` 且 `end > key`。按序判定：

1. **无尾 `/` 资源根**：`key` 不以 `/` 结尾、`end` 恰为 `key` 的最小字典序后继（prefix-end），且 `key + "/"` 是合法资源前缀 → 接受。（对应 Rust `normalize_resource_root`。）
2. 否则取 `key` 的资源前缀 `resource = splitResourceKey(key)`；`resource` 不是合法资源前缀 → 拒绝。
3. `end` 恰为 `resource` 的 prefix-end → 接受（资源内无上界；覆盖带尾 `/` LIST 与续页 `lastKey + "\x00"` 形态）。
4. `end` 以 `resource` 为前缀 → 接受（同资源有界区间，含 namespace 子范围）。
5. 其余 → 拒绝。

布局合法性检查只作用于**提取或合成出的资源前缀**，不作用于完整 key；资源内 suffix 不做布局检查。

辅助语义逐字端口 Rust 同名函数：

- **prefix-end**：`prefix` 最右侧非 `0xff` 字节加一并截断其后全部字节；全 `0xff` 前缀无合法 prefix-end。`isPrefixRangeEnd(prefix, end)` 当且仅当 `end` 等于该构造结果。
- **合法资源前缀** `isResourcePrefix`：以 `/registry/` 开头、以 `/` 结尾、长度大于 `/registry/`；中间路径为 `<resource>/`（resource 非空且不含 `.`），或 `<group>/<resource>/`（group 含 `.`、resource 非空）；其余布局（registry 根本身、缺尾 `/`、空 segment、内置资源后还有 segment、group 含点但缺 resource、group 不含点却两级）均非法。group 判定只看第一个 segment 是否含字节 `.`，不是 DNS/API group 名称合法性校验。
- **splitResourceKey**：`key` 不以 `/registry` 开头 → 返回空前缀。否则按 `/` 切分（等价 `splitn(5)`，保留开头空 segment）；不足 3 段 → 返回空前缀。以下索引均从 0 开始：令切分结果为 `segments`，取 `i = min(len(segments)-1, segments[2] 含字节 '.' ? 4 : 3)`，以 `segments[i]` 的起始字节偏移切出前缀与 suffix；短 key 由 `len(segments)-1` 截断。示例：`/registry/example.com/widgets/…` 切分为 `["", "registry", "example.com", "widgets", …]`，`segments[2]` 含 `.` 故 `i=4`，前缀为 `/registry/example.com/widgets/`。

### 用例表（唯一正本）

Go 行为测试逐行覆盖全表；Rust 侧的等价性证据为逐行静态推演记录加既有测试覆盖清单（见 A06），服务端零改动下不新增 Rust 测试。

接受（区间）：

| # | key | end | 形态 |
|---|---|---|---|
| A1 | `/registry/pods` | `/registry/podt` | 无尾 `/` 资源根 |
| A2 | `/registry/pods/` | `/registry/pods0` | 带尾 `/` 资源 LIST |
| A3 | `/registry/pods/default/last\x00` | `/registry/pods0` | 资源内续页 |
| A4 | `/registry/pods/default/` | `/registry/pods/default0` | namespace 子范围 |
| A5 | `/registry/example.com/widgets` | `/registry/example.com/widgett` | CRD 无尾 `/` 资源根 |
| A6 | `/registry/example.com/widgets/` | `/registry/example.com/widgets0` | CRD 带尾 `/` LIST |
| A7 | `/registry/pods/a` | `/registry/pods/b` | 同资源有界区间 |
| A8 | `/registry/apps/deployments/` | `/registry/apps/deployments0` | 两级无点形状：提取资源前缀 `/registry/apps/`，按资源内子范围接受（完整 key 的布局不检查） |

拒绝（区间）：

| # | key | end | 原因 |
|---|---|---|---|
| R1 | `/registry/pods/` | `/registry/services0` | 跨资源 |
| R2 | `/registry/` | `/registry0` | registry 根全量 |
| R3 | `/other/` | `/other0` | 非 `/registry/` 根 |
| R4 | `/registry/pods` | `/registry/pods0` | 非 key 的 prefix-end，提取前缀 `/registry/` 非法 |
| R5 | `/registry/apps/deployments` | `/registry/deploymentt` | end 非 key 的 prefix-end 故不合成资源根；提取前缀 `/registry/apps/` 与 end 既非 prefix-end 也无前缀关系（两级无点形状不作为资源根承认） |
| R6 | `/registry/example.com/` | `/registry/example.com0` | group 含点缺 resource |
| R7 | `/registry//` | `/registry/0` | 空 segment |
| R8 | `/registry/pods/` | `/registry/pods0/extra` | 递增字节后未截断 |

点读（无 `end`）：任意 key 均不触发资源形状检查，包括非 `/registry/` key。

### 拒绝错误形态

`invalidArgument("range cannot be normalized to a single resource range")`，复用既有 `invalidArgument` helper（gRPC InvalidArgument）；不新增错误类型、不新增 etcd sentinel。空 key 仍走既有 `ErrEmptyKey`，优先级不变（空 key 检查先于资源形状检查）。

## S2：服务端保持零改动

`server/`、`protos/`、`crates/`、`scheduler/` 无任何代码、测试、proto 变更。服务端保留：`ValidatedRange`/`UnrepresentableRange`（ADR-066 D2）、负 limit 的数值可表示性拒绝与 `end_key` 缺失的 wire 完整性拒绝（ADR-066 D5）、全部状态门禁。既有 server 测试（含 `test_range_wire_rejections`、`test_server_shape_rejections`）不删不改。

## S3：kubernetes wrapper LeaseID 合同修正

`client/go/client/v3/kubernetes/interface.go` 的 `PutOptions.LeaseID` 合同改为：当前仅支持 `NoLease`（0），非零值在正规化时以 InvalidArgument 拒绝。仅改合同表述，字段与行为不变。

## S4：api-subset.md 归类澄清

修改"当前请求头与错误边界"的校验职责条目，补充分工事实：

- 负 limit 在服务端表现为 `i64→usize` 数值可表示性拒绝（InvalidRequest），客户端矩阵的非负拒绝是 etcd 兼容语义（InvalidArgument）；两者错误形态与职责不同，各自保留。
- 原生 `KeyInterval` 是有限半开区间合同，`end_key` 缺失属 wire 完整性；proto `optional` 是 prost 编码细节。
- Scheduler 控制面校验（形状与状态）不属客户端独占矩阵：控制面存在多类调用方且 Scheduler 是元数据权威，校验留在服务端。

不改动 `invariants.md`（受信前提条款已覆盖）；不改动其他架构文档的既有裁定。

## I1：冻结接口目标（Go 侧，拟新增）

`client/go/internal/compat/` 内新增包私有符号，不从包导出：

```go
func checkResourceRange(key, end []byte) error
func isPrefixRangeEnd(prefix, end []byte) bool
func isResourcePrefix(prefix []byte) bool
func splitResourceKey(key []byte) (resource, suffix []byte)
```

允许按单一私有辅助文件（如 `normalize_range.go`）组织；`NormalizeRangeRequest` 的既有签名与检查顺序保持，仅在区间路径追加 `checkResourceRange` 调用。不改 `RangeParams` 结构、不改 Bind、不改路由与错误映射；`UnrepresentableRange` 响应解码与分类保持现状（合规调用面不再触发，防线语义保留）。

## A：本轮实现成功标准

| 编号 | 可观察成功标准 |
|---|---|
| A01 | Go `checkResourceRange` 对 Spec S1 用例表 A1～A8 接受、R1～R8 拒绝，测试逐行对应用例表 |
| A02 | 不合规区间请求在 `NormalizeRangeRequest` 返回 InvalidArgument，发生在路由与数据 RPC 之前；点读路径行为不变；`kv_test.go:93-102` 迁移为断言 InvalidArgument、零 Region 查询、零数据 RPC |
| A03 | `server/`、`protos/`、`crates/`、`scheduler/` diff 为空；`cargo test -p server` 既有套件无回归 |
| A04 | `PutOptions.LeaseID` 合同文本与 normalizer 实际行为一致 |
| A05 | api-subset.md 完成 S4 三处澄清且与 ADR-066 D4/D5 表述一致；文档链接/索引检查通过 |
| A06 | Go 新增行为测试逐行覆盖 Spec S1 用例表全部 16 行；`verify/` 内交付 Rust 源码逐行推演记录与既有 Rust 测试覆盖清单（清单如实标注哪些行仅有 Go 行为覆盖），明确区分单侧自动回归与静态等价证据 |

## V1：验证策略

- Go 构建与测试（工作目录 `client/go`）：`go build ./... && go test ./internal/compat/ ./client/v3/...`；含 `kv_test.go` 迁移后断言。
- Rust 回归（仓库根）：`cargo test --locked -p server`；预期零改动全绿，作为 A03 证据。既有 Rust 套件不建立 S1 全表的独立行为基准，该缺口由 A06 的推演记录与覆盖清单诚实标注。
- 零改动证据：`jj diff` 限定 `server/`、`protos/`、`crates/`、`scheduler/` 为空。
- 文档检查：等价链接与索引检查覆盖本轮新增/修改文档，结果记录于 Stage 验证节。
- 禁止 mock/注入/冒烟测试；不以文案断言代替行为断言；Go 侧新逻辑必须有确定性行为测试（用例表即测试）。

## 边界与待决项

- 始终：合规调用面行为不变；服务端与 proto 零改动；错误公开类别保持 InvalidArgument。
- 先询问：proto 变更、服务端校验删除、Watch/Lease/Compact 矩阵、Scheduler 校验迁移。
- 永远不：删服务端 `ValidatedRange`/`UnrepresentableRange`；为端口引入新依赖或跨语言共享实现；点读/Txn 路径新增资源形状拒绝（与服务端 Point 分支不一致）。
- 当前无未决架构问题。
