# ADR-066：客户端独占校验边界的完成与归属裁定

## 状态

已接受（2026-10-23，设计门禁 reviewer Stage018DesignReview 对 R2 明确 AGREE，实施前；审查记录见[设计门禁审查](../../verify/review-adr-spec.md)）。

## 日期

2026-10-23

## 输入版本

本文修订号 R2（R1 经设计门禁审查后修订：D1 补充拒绝优先级变化与既有断言迁移，D3 拆分双端等价证据，用例表修正移入 Spec）。依据为 2026-10-23 对 client/go、server 数据面、scheduler 控制面的三面静态盘点，关键证据在上下文节以 file:line 给出。本轮正式语义以本文与 [Spec](../../spec/client-exclusive-validation.md) 为准。

## 上下文

协同设计合同早已裁定：业务形状矩阵由自研 Go Client 独占，服务端只做 wire 解码（必需字段/oneof、未知 enum、`end <= start`、数值可表示性）、类型化领域拒绝 `UnrepresentableRange` 与状态相关执行门禁（[api-subset](../../../../architecture/api-subset.md)、[invariants](../../../../architecture/invariants.md) 受信部署前提）。三面盘点结论：

**客户端已实现**：Range 标量矩阵——空 key（`ErrEmptyKey`）、负 limit/revision、sort/serializable/revision filter、无界 sentinel 拒绝（`client/go/internal/compat/normalize.go:50-88`）；Txn 四模板全集——compare 数量/result/target/非负、success/failure 数量与类型、同 key、嵌套 Txn、范围删除、`prev_kv`/`ignore_value`/`ignore_lease`（`normalize.go:144-329`）。正规化在路由与数据 RPC 之前执行（`client/go/client/v3/kv.go:16-24`、`txn.go:44-55`）。

**服务端无业务矩阵残留**：无空 key 检查、负 revision/compare 透传（`server/src/command/codec/kv.rs:41-103`）、无 CAS 跨字段模板检查（`server/src/mvcc/state_machine.rs:28-48`）、native wire 无 sort 字段（`protos/kubemeta/kv.proto`）。

**差距一（唯一实质代码缺口）**：合同要求客户端独占"资源范围支持形状"拒绝（api-subset KV 约束要点），但 Go 侧只检查 `end <= start` 与单 Region 覆盖（`normalize.go:79-88`、`client/go/client/v3/runtime.go:451-452`），未端口 Rust `ValidatedRange::new` 的单资源五形态算法（`server/src/command/kv.rs:109-160` 及同文件 `normalize_resource_root`/`is_prefix_range_end`/`is_resource_prefix`/`split_key`）。跨资源但仍落在同一 Region 的有界区间当前会发到服务端，经 `UnrepresentableRange` 往返后映射为 InvalidArgument。

**差距二**：`client/go/client/v3/kubernetes/interface.go:55-60` 声明 `PutOptions.LeaseID` 原样透传，但 normalizer 拒绝一切非零 lease（`normalize.go:215-222`），接口承诺与实现矛盾。

**差距三**：两处服务端行为需要归类裁定以免误读为越界——负 limit 经 `usize::try_from` 失败返回 `InvalidRequest`（`codec/kv.rs:17-18`）；`KeyInterval.end_key` 缺失返回 `InvalidRequest`（`codec/kv.rs:23-28`，proto 标记 optional 见 `protos/kubemeta/meta.proto:51-58`）。

**控制面现状**：Scheduler 对 Bootstrap 拓扑形状、AllocId count、ScanRegions limit、Tso count/min_revision、GetRegion 空 key 等保留全部形状与状态校验（`scheduler/src/service.rs`、`topology.rs:56-117`、`metadata.rs`），调用方包括 Rust store client 与 Go discovery 两类。

## 决定

### D1：Go compat 端口单资源五形态正规化，发送前本地拒绝

在 `NormalizeRangeRequest` 现有全部标量/区间检查之后、构造参数之前，对带 `range_end` 的区间路径端口 Rust `ValidatedRange::new` 的等价判定：接受点读（无 end，不检查资源形状，与服务端 Point 分支一致）、无尾 `/` 资源根 LIST、带尾 `/` 资源 LIST、资源内续页、同资源有界区间（含 namespace 子范围、CRD group 形态）；拒绝非 `/registry/` 根、registry 根全量、跨资源、缺尾 `/` 且非最小字典序后继、非法 group 布局。拒绝错误为既有 `invalidArgument`（gRPC InvalidArgument），与服务端 `UnrepresentableRange` 经 MapError 后的公开类别一致。

Txn/单点路径不新增资源形状检查：服务端 Point 分支本就不拒绝（`command/kv.rs:109-118`），空 key 已由客户端 `ErrEmptyKey` 覆盖，K8s 实际 key 恒在 `/registry/` 下。

**拒绝优先级变化**：正规化先于路由。此前不能被单 Region 覆盖的区间经路由覆盖检查返回 `FailedPrecondition`（`runtime.go:451-452`，既有断言 `client/go/client/v3/kv_test.go:93-102`）；本轮后此类区间本地返回 `InvalidArgument`，零 Region 查询、零数据 RPC。该既有断言随之迁移。"公开错误类别不变"仅对原经服务端 `UnrepresentableRange` 拒绝的请求成立。

### D2：服务端 `ValidatedRange`/`UnrepresentableRange` 保留

不删除、不降级为 panic、不改错误编码。它是可信前提被破坏（客户端 bug、第三方裸调生成代码）时的类型化防线，同时承担服务端内部 full/resource/local 视图推导职责。客户端端口落地后该拒绝路径对合规调用面不可达，但保留成本为零、拆除收益为零。

### D3：双实现同源锁定与等价证据分层

资源形状算法从此存在 Rust/Go 两份实现。Spec S1 的用例表是唯一正本：Go 行为测试逐行覆盖全表；服务端零改动约束下不新增 Rust 测试，Rust 侧等价性证据为逐行静态推演记录加既有测试覆盖清单（如实标注仅有 Go 行为覆盖的行），区分单侧自动回归与静态等价。任一侧算法变更必须同步另一侧与用例表。不引入代码生成或跨语言共享库。若未来要求双侧逐行行为回归，须先取得允许补充 Rust 测试的范围变更批准。

### D4：控制面校验不移动

Scheduler 保留全部形状与状态校验。理由：控制面有多类调用方（Rust store client、Go discovery、生成代码可裸调），且 Scheduler 是元数据权威、有持久化副作用；单一可信客户端前提只覆盖 KV 数据面。`api-subset.md` 写明该分工。

### D5：两处服务端边界项归类裁定

- 负 limit 的服务端 `InvalidRequest` 归类为 wire 解码的**数值可表示性**（`i64→usize` 转换失败），不是业务矩阵重复；客户端矩阵中的"非负 limit"是以 etcd 兼容语义（InvalidArgument）拒绝，两侧错误形态与职责不同，都保留。
- `end_key` 缺失归类为原生协议有限半开区间合同的 **wire 完整性**检查；proto 的 `optional` 仅为 prost 编码细节，不改 proto、不删检查。

### D6：kubernetes wrapper LeaseID 合同修正

`PutOptions.LeaseID` 接口合同改为"当前仅支持 `NoLease`，非零值在正规化时拒绝"，行为不变，消除承诺与实现的矛盾。

## 替代方案

- 服务端删除全部校验、裸信客户端：状态门禁（epoch/范围/admission/屏障）与 wire 解码物理上不可移动，且违背已裁定不变量，拒绝。
- 收紧 proto 去掉 `end_key` 的 `optional`：proto3 下 prost 无法区分空值与缺失，零收益，拒绝。
- 不端口算法、保持服务端 `UnrepresentableRange` 为唯一防线：与已裁定合同（客户端独占资源形状拒绝）冲突，且多一次可避免的往返，拒绝。
- Rust/Go 共享实现（代码生成或 FFI）：为约 80 行纯函数引入构建链复杂度，过度工程，拒绝；改用 D3 用例表锁定。
- 删除 `PutOptions.LeaseID` 字段：字段保留可承载未来 lease 轮次，仅修正合同文本成本最低，拒绝删除。

## 后果

- 不合规区间请求在客户端本地失败，不再产生到 Store 的往返；合规调用面（K8s v1.35.5 实际形状）无任何行为变化。原经服务端 `UnrepresentableRange` 拒绝的请求公开类别不变（InvalidArgument）；原走路由覆盖检查返回 `FailedPrecondition` 的越 Region 区间改为本地 `InvalidArgument`，既有断言迁移（见 D1）。
- 漂移风险：两份算法实现靠 Spec S1 用例表与 D3 的分层等价证据锁定；任一侧变更未同步是本轮引入的唯一新维护义务。
- Watch/Lease/Compact 的客户端矩阵随各自实现轮次补充，本轮不建空结构。
- 实现权限随后投影到 Plan/Todo；执行者不重新决定本 ADR 已裁定的归属。
