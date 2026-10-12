# ADR-041：原生接口细化、错误处置与 Stage 009 交付边界

## 状态

已接受（2026-10-11：用户在 user_design.md 裁决基础上，要求核对 journal Txn、路由错误优先由客户端重试、不重建 Rust 错误体系，选择方案 7C、保持现有 Region 范围，并接受其余推荐）。

2026-10-11 追加身份裁定：RegionMismatch 仅比较 region_id；受信元数据与实际 Peer 的 peer_id 不一致必须 fail-fast，不定义可返回/可重试的 PeerMismatch。以系统不变量的对应条款为准，不扩大当前运行实现范围。

本 ADR 补充 ADR-040，不改写其历史方向记录。其记录的消息职责、业务语义与交付边界已接受；具体 field number、导出符号/文件复制清单和生成命令仍需在 Spec/API 契约中精确化。未开始代码实现。

## 日期

2026-10-11。

## 上下文与问题

[user_design.md](../../../../../../user_design.md) 已裁定必要 Go 调用面的源码 drop-in、业务错误统一放原生响应头、公开错误与 etcd 一致，并将本轮范围限定为原生协议定义＋Range/CAS。随后用户进一步裁定：

1. journal 使用单层且受支持参数的 Txn，仍应精简 KubeMeta 实现，并要求源码验证。
2. RegionMismatch 等元数据过期相关错误先考虑客户端重试，其他没有直接对应公开错误的类型同样先判断可恢复性，再决定映射。
3. 不重建 Rust 错误体系。
4. 选择方案 7C：Go 完整构造/自动路由运行路径延后，不增加 Store 元数据握手或最小 Scheduler 实现。
5. Region 保持现有范围；Compact 尚未实现，本轮不考虑其业务可用性。
6. 其余细化建议接受；当前只有主模型一个 agent，不安排额外写者防护检查。

源码核对结果与剩余语义必须分开：journal 的请求形状已经支持，不表示其 key 在当前生产 Region 内；RegionMismatch 的写入确定性可以由代码证明，不能仅凭名字断言其原因必然是缓存过期。

## 决策

### 1. 必要源码兼容语法与精简 CAS 共存

- 保留调用者实际使用的 `Txn(ctx).If(...).Then(...).Else(...).Commit()`、Compare/Version/ModRevision、必要 Op/options、结果与辅助类型，不要求调用者改写 journal 为自有方法。
- `Commit` 只接受现有单 key CAS 模板，正规化为一个 key、一个条件、一个 Put/Delete 成功动作及无操作/读取当前值失败动作。
- 不复制通用多 key/嵌套事务执行器，不在原生 proto 中保留 etcd 的通用操作树。Kubernetes 五方法包装与 Txn 语法共享同一套原生表达，不建立第二套执行路径。
- journal 的具体模板已核实为 `Version(key)==n → Put(value) / ReadCurrent`，无需扩展领域执行能力。

### 2. 未实现能力、非法输入与内部不变量分开

- 用户明确要求保留的未实现 Go 方法是不可用入口，调用时 panic；这不是假成功，也不计为业务能力交付。
- 有 error 出口的已实现执行方法，对非法或不支持的输入返回兼容错误；原生 Server 的外部非法请求返回类型化响应头错误。
- 不改变必要 helper 的源码兼容签名。无 error 出口的构造 helper，错误可在执行入口报告；必要时保留上游原有的构造参数 panic 行为，不将它推广为 Server 对外部请求 panic。
- 内部不变量破坏继续 fail-fast。完整 Kubernetes 运行兼容不属于本阶段声明，不能以 Go API 存在或编译通过冒充。

### 3. 原生消息职责

- 文件按 error/meta/kv/scheduler 组织；对外兼容消息不增加 KubeMeta 路由字段。Go/Rust 从同一份原生 schema 生成绑定，保留上游来源与许可证。
- Store 表达身份与客户端地址；Peer 区分 peer_id/store_id；Region 表达身份、范围、epoch、peers；当前 leader 是独立路由提示，不是 Region 成员描述本身。
- region_id 与 peer_id 分开建模和比较，不把其中一个 ID 当作另一个 ID 使用。RegionMismatch 是 region_id 的请求路由错误；peer_id 的受信一致性是系统内部不变量。
- 原生范围类型允许显式无界，协议能表示不等于本轮生产 Region 改成无界；当前部署仍按第 7 节执行。
- 公共请求头携带 cluster_id，KV 另携带 region_id/epoch 上下文；不照搬 TinyKV 的目标 Peer/term 请求字段。
- 公共响应头只放 cluster_id 与类型化 error；KV 成功结果另携带实际 store/region 身份、revision 与 raft_term，不要求 Scheduler 填无意义的 MVCC/Raft 数值。
- Command/MVCC 不依赖 proto/tonic；RPC 边界负责协议转换，wire 消息不直接成为 Raft 日志格式。

### 4. Range/CAS 保持当前业务语义

- revision=0 读取最新视图；正数读取指定历史版本；响应 revision 保留当前发布视图的版本语义，KV create/mod revision 表示记录自身版本。Go 包装不能为了简化将响应 revision 改成请求的历史 revision。
- 保留当前单资源范围、字节序、分页/limit/count/more 语义与四种单 key 写模板；协议简化不自动扩大业务形状。
- compare、成功写入与失败回读在一次 apply 内完成；compare 失败、未命中读取、删除不存在的 key 为业务结果。
- 不实现 TSO，不切换水位读屏障，不改变现行 MVCC revision 分配与 Raft 应用进度发布保证。

### 5. 原生错误先处置，再转换为公开错误

- 原生业务错误统一放响应头，使用类型化变体与必要详情；gRPC 本身失败仍通过传输错误返回。
- cluster_id 不匹配归非法请求类别，但保留 ClusterIdMismatch 的结构化原因与 expected/actual，以便永久拒绝、禁止重新绑定，并转换为对应的 etcd 公开错误。
- 客户端拿到原生错误后，先判断结果确定性和可恢复性，必要时校正元数据并在同一 context/deadline 内有限重试，最终才映射为 etcd 错误或标准 gRPC Status。不能因没有对应 sentinel 就直接给所有情况套 Internal/InvalidArgument。
- 用户指定的路由 RegionMismatch 按上述有限重试规则处理。现行同名 PeerError 在 admission 前返回，已确定无写入副作用；其重试安全性来自发生点，不来自名称。它目前不能被证明只由缓存过期产生，刷新后仍失败不承诺客户端可以修复内部派发错误。
- RegionMismatch 只比较请求 region_id 与 Region 身份，不比较 peer_id。受信元数据/装配中的 peer_id 与实际 Peer 身份不一致，在发现处 fail-fast；不进入原生响应头、客户端重试或公开错误转换，不定义普通 PeerMismatch 错误变体。该规则不要求本轮新增目标 Peer 请求字段或独立副本身份运行实现。
- 写的 OutcomeUnknown 及请求已发出后无法确认结果的传输/协议失败不自动重放；FutureRevision、非法参数、集群不匹配不作为无条件重试错误。
- 最终公开类别与 etcd 一致；有对应 sentinel 的直接转换，避免通用包装破坏已有错误比较。没有对应 sentinel 的失败使用有实际依据的标准 gRPC Status，不虚构 lease/compaction/连接丢失等原因，不新增公开 ErrOutcomeUnknown。
- Go 自动路由/重试运行实现延后；本轮定义错误 schema、服务端转换与将来客户端的处置契约，不通过空缓存或伪 Scheduler 演示重试已交付。

### 6. 不重建 Rust 错误体系

- Service 输入转换失败在 RPC 边界生成原生响应头错误；Node/Peer 继续提供领域错误，只在确有不同处置意义时增加必要变体。
- ConfigLoadError、StartupError、RaftStartError、直接 DB 来源与 OpenRaft storage trait 的诊断边界继续沿用。
- 不新增覆盖全项目的 KubeMetaError，不逐层新增同义中转包装；protobuf Error 是远端请求契约，不是 Rust 所有错误的总枚举。

### 7. 选择 7C 与现有部署范围

- 本轮完成原生协议、Rust Server Range/CAS、必要兼容 API/proto 产物；不把 Go Client.New/完整连接生命周期、自动发现/路由运行路径列为已交付能力。
- 真实 RPC 验收使用明确给出原生请求头的调用者或生成 stub；不增加只读元数据握手，不实现最小 Scheduler，不用隐式默认 Region 1 兜底外部请求。
- 生产继续使用现有单 Store、单 voter、固定 Region 1、`[/registry/, /registry0)`、fresh-start。这里的固定身份是现行受信装配，不是新增的请求默认路由或兼容 shim。
- `compact_rev_key` 不在当前 Region 内，仍被门禁拒绝。journal 形状受支持与 compactor 当前可运行是两回事；本轮不实现 Compact，不特殊绕过该 key，不改成全范围初始化或改变 Bootstrap 来源规则。
- Scheduler、TSO、持久化/恢复、补副本、Split、Watch/Lease/Compact/Status 业务化及 Go 构造/自动路由属于后续运行工作；本轮只按已接受范围定义原生协议，不能以 schema 存在声称服务可调用。

## 源码依据与语义辨析

### journal

Kubernetes v1.35.5 的 `storage/etcd3/compact.go::Compact`：一个 Version 等值 Compare、一个同 key 的普通 OpPut、一个同 key 的普通 OpGet；没有嵌套、lease、prev_kv 或额外 options。Compare 失败走同次 Txn 的 Range 结果；revision 从外层 Header 读取。CAS 成功且传入 rev 非零时，随后才另调用 Compact。

该形状对应当前 `service/kv/convert.rs` 的 `IfVersion + Put + ReadCurrent`，Op 默认值也符合当前转换约束。复用已有单点 CAS 足够，不需要通用事务能力。

来源：https://github.com/kubernetes/kubernetes/blob/v1.35.5/staging/src/k8s.io/apiserver/pkg/storage/etcd3/compact.go ，符号 `Compact`。可复用外部结论见 [etcd Go 客户端领域记录](../../../../domain/etcd-go-client.md)。

### RegionMismatch

现行 `server/src/node/router.rs::resolve` 按 `meta.region_id` 精确查 Peer，并将同一个 meta 传给该 Peer；`peer.rs::txn/range` 在最前面检查 route.region_id 与 self.region_id，不同就返回 RegionMismatch。故普通派发不因过期地址或范围缓存自动制造这个同名错误；这些情况需要分别表现为 Region 不存在、范围拒绝或未来的 epoch 拒绝。

该返回发生在范围/permit/admission 之前，可以证明本次写未生效。为落实“先重试后映射”，必须保留这一确定性条件，不能把所有同名错误或多节点 Raft ForwardToLeader 都概括成缓存过期且可安全重放。

## 考虑的替代方案

- 复制通用事务执行器：journal 的单层 Version CAS 已被当前子集覆盖，无必要。
- 为纯 import-path drop-in 增加真实 Store 元数据握手或最小 Scheduler：用户选择 7C，拒绝本轮扩入运行依赖。
- 全范围初始 Region或 compact_rev_key 特殊绕过：用户明确保持现有范围，拒绝。
- 所有无对应错误一律映射 Internal：会丢失可恢复路由问题，改为先按确定性尝试处理，再映射。
- 所有 RPC 失败重放 CAS：结果可能已经生效，与结果确定性契约冲突，拒绝。
- 重建全局 Rust 错误树：用户明确不重建，沿用现有边界。

## 后果与验证门禁

- 可以精简 native CAS 消息和服务端转换，同时保留必要 Go 调用语法；协议形状受支持不代表当前 keyspace 覆盖所有 Kubernetes 特殊 key。
- 本轮真实运行验收是原生 Rust Range/CAS，而非完整 Go 客户端、Scheduler 或 Kubernetes 运行。兼容产物的编译检查与运行验收分开记录。
- 继续遵守系统不变量、模块出口、无注入/冒烟测试与无生产测试埋点规则；当前仅一个 agent，不创建写者锁、不做额外写者防护或工作区并发检查。
- 当前只完成源码核对与决策记录。字段级 Spec/API 契约、Plan/Task 和运行证据尚待后续阶段产物；不得把本次链接检查当作业务验证。

## 实施结果（Stage 009，2026-10-12 补记）

裁定已全部落地并经 R1–R4 审查：受限 Txn 收敛为 native CAS 四模板（含 n=0 失败回读）；错误为类型化响应头信封（unknown/缺失变体非成功），Go 侧 ClassifyError 先确定性分类（NoEffect/ReadOnly/Unknown）再映射 etcd sentinel，cluster mismatch 永久拒绝、未知写不重放；RegionMismatch 仅比 region_id，无 PeerMismatch；7C 与有限 Region 范围保持。R2/R3 审查抓出的保守性缺陷（写路径 ReadUnavailable、头 cluster 不符重试语义）已修复关闭。证据见 Stage 009 [STAGE 验证结果](../../STAGE.md)与[实现审查记录](../../verify/implementation-review-log.md)。
