# Stage 009 Spec：原生接口重构与三方协同契约

**日期**：2026-10-11。
**版本**：v2（R1–R6 修订，reviewer 已达成一致）。
**状态**：reviewer 共识版，待用户确认；未实现、未封版，不产生 READY Task Contract。

## 1. 目标、依据与范围

### 1.1 目标

将 Rust 服务端从 etcd wire 接口切换为精简 KubeMeta 原生 Range/CAS；Go 边界保留 Kubernetes 所需的 etcd 派生调用语法、结果和错误；在同一协议族中定义 Scheduler 与 Store/Peer/Region 元数据。外部 Go 兼容、原生 RPC、内部 Command 是三个独立契约，不因字段相似合并成同一种消息。

依据：[系统不变量](../../../architecture/invariants.md)、[模块边界](../../../architecture/module-boundaries.md)、[ADR-040](../docs/adr/ADR-040-native-api-compatibility-boundary.md)、[ADR-041](../docs/adr/ADR-041-native-contract-scope-and-errors.md)、[用户裁决](../../../../../user_design.md)。完整背景见 [D01–D40](../../../design/kubemeta-client-server-scheduler-discussion.md)。

字段、方法、编号和 Go ABI 的唯一来源是 [API 契约](../design/native-api-contract.md)。本 Spec 写完整行为与验收，不另外维护冲突的字段表。

### 1.2 本轮交付

| 产物 | 本轮要求 | 不等价于 |
|------|----------|----------|
| 原生 meta/error/KV/Scheduler schema | 完整可生成、Go/Rust 共源；只含目标子集 | Scheduler/TSO 等运行服务已经实现 |
| Rust 原生 Kv 服务 | 真实 Range 与 CompareAndMutate，保持现有业务/发布/容量语义 | 新的全局 revision、水位读或恢复机制 |
| 必要 Go 兼容产物 | 上游调用面、消息、options、受限 CAS 正规化及结果/错误适配；ABI 可编译 | 完整 Client.New/连接/自动发现/路由/重试运行路径 |
| 显式原生调用者 | 用生成 stub、真实 endpoint 和明确请求头验证 Rust RPC | 默认 Region 1 的库兜底或假 Scheduler |
| 迁移与清理 | 服务注册、旧 etdc converter、生成/测试/活文档一致迁移 | 新增第二套 etcd wire 服务桥 |

用户选择 7C：本轮不实现完整 Go 构造运行链路，不增加 Store 元数据握手、不实现最小 Scheduler。保留的 Go 不可用入口明确 panic，不能用 nil、关闭 channel、伪 header 或成功空结果替代。用户唯一目标上层应用为 Kubernetes v1.35.5；本轮只承诺必要调用面的源码兼容与已有业务子集，不宣称完整 K8s 运行兼容。

### 1.3 保持的运行边界

- 单 Store、每组单 voter，生产 Region 1，范围 `[/registry/, /registry0)`；显式原生调用者按部署给出 cluster/region/epoch。
- 配置仍由现有 Config 路径读取；cluster_id/member_id 仍初始化 Store 身份，不改为 Scheduler 分配。
- 部署方保证 fresh-start；不增加非空目录检查、身份文件、catalog、重启恢复或清目录行为。
- revision 仍由各 Region 的 MVCC apply 自增；只随真实 keyspace change 推进，不跨 Region 比较。数值上限不加新处理。
- 读屏障仍是 ensure_linearizable 与同组完整 LogId/AppliedView 校验；不是 TSO 水位屏障。
- Compact/Lease/Watch/Status、补副本、Split、快照、调度指令与 Scheduler/TSO 运行留后续。compact_rev_key 不属于当前 Region，不开特例。
- region_id 与 peer_id 分开。受信 metadata 与实际 Peer 的 peer_id 矛盾必须发现处 fail-fast；没有普通 PeerMismatch 错误。本轮不为了测试此未来门禁而新增独立 peer_id 字段或生产测试钩子。

### 1.4 表示细化默认

API 契约采用 native package `kubemeta.v1`、Go 模块 `github.com/13eholder/KubeMeta/client` 与静态 epoch `(1,1)`。这些用于把已接受的消息职责精确化，不改变持久化/拓扑/业务保证；必须经本轮 Spec 审阅，不能以 reviewer 同意代替用户确认。未来需要不同架构决定时先追加 ADR，不能在 Plan 内暗改。

## 2. 技术栈、目录与命令

### 2.1 技术栈

Rust edition 2024；现有 Tokio 1、tonic/prost 0.14、openraft =0.9.25（storage-v2+serde）、rust-rocksdb 0.25、bincode 2；lockfile 仍是依赖来源，不升级 Raft/存储依赖来完成接口切换。Go 基线 1.25，与目标 apiserver 一致；etcd 派生代码固定 v3.6.5，生成区别按 API 契约执行。

### 2.2 目标文件与出口

| 文件/目录 | 要做什么、对应结构 |
|-----------|-------------------|
| `proto/protos/kubemetapb/{meta,error,kv,scheduler}.proto` | 以 API 契约为准的四份源 schema |
| `proto/build.rs`、`proto/src/lib.rs` | 生成/导出 `proto::kubemetapb`，native bytes 使用 Bytes；移除无消费者的旧 etcd/auth/version Rust 出口 |
| `proto/protos/etcdcompat/`、`client/go/api/` | 必要上游消息闭包、独立 descriptor namespace、Go 生成物与来源/许可证 |
| `client/go/client/v3/`、`client/go/client/v3/kubernetes/` | 必要 ABI、options、受限 Txn 表达与纯适配；不复制完整连接/retry/watch/lease loop |
| `client/go/internal/compat/` | 正规化、结果/错误转换的单一实现；不创建空路由器/MetaStore 抽象 |
| `client/go/generate.sh`、`client/go/go.mod` | 固定工具、从唯一 proto 源生成；以可复现命令替代手改 `.pb.go` |
| `server/src/service.rs`、`service/kv.rs`、`service/kv/convert.rs` | native trait、输入与 outcome 编码、类型化 error header，删除原 etcd 通用形状在 Rust 的检查 |
| `server/src/server.rs` | 只注册 native KvServer；网络预留/listen/serve 生命周期不变 |
| `server/src/command.rs`、`command/kv.rs` | 协议无关 Route/epoch 与现有 Range/Txn 类型；RaftCommand/持久 Txn 编码不换格式 |
| `server/src/node/global_ctx.rs`、`node.rs`、`node/router.rs` | 不可变描述的真实初始 epoch、根出口、精准路由/epoch 拒绝；不接 Scheduler、不新增动态装配 |
| `server/src/peer.rs` | 现有不透明 RaftGroup/permit 机制；仅补必要错误数据，不重建错误体系 |
| `server/tests/server.rs`、`server/tests/unit/{service,node}/`、`server/tests/unit/{service,node,peer,raft,config}.rs` | 按新 wire 迁移真实行为测试，删除旧 incidental wording/shape 断言；不假称已有 command/ 目录，新出现的非 trivial command 行为用例才按镜像布局建立 |
| `scheduler/` | 本轮不注册/启动任何新 RPC，不实现控制面；schema 通过 proto 产物交付 |

不得将 node 私有 Router/GlobalCtx 子模块、raft 内部 reader/backend 直接暴露给 service；服务只依赖现有根出口。RegionEpoch 是纯领域值，可在 command 根声明、供 node 与 service 使用，不导入 generated message。CommandMeta 只保留实际领域路由数据（region_id、epoch），不继续携带已经由 Service 校验/不再使用的兼容 cluster/member 字段。所有跨模块导出修改在代码阶段先查 LSP references，再迁移所有调用者。

### 2.3 命令

以下是后续实现验收命令，不代表本次已经执行：

```bash
cargo build --workspace
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test -p server --lib
cargo test -p server --test server
cargo test --workspace
cargo run -p server --bin server
```

Go module/生成入口建立后，从 `client/go` 执行：

```bash
./generate.sh
go build ./...
go test ./...
```

目标调用者编译见证使用实际 Kubernetes apiserver/kubeadm 所需原表达式，只有 import 前缀替换。不能靠重新定义 VersionComparePut、改变 Config literal、改 Watch 返回类型或删除报错调用让见证通过。构建完整 K8s 时使用其 pinned Go 版本与本地 module 替换；不把需要网络 etcd 的全量运行 suite 纳入 7C。

本轮 Spec 审查验证只做链接、字段/IDL 编译与审查证据；不执行生产运行、注入或冒烟。

## 3. 原生入口、验证与错误

### 3.1 Service 流程

1. tonic/prost 解码；无法解码、消息尺寸/连接/RPC 生命周期失败仍用真实 gRPC status。
2. RequestHeader 必须存在，cluster_id 必须等于共享 StoreMeta 的 cluster_id；不等返回 InvalidRequest.ClusterIdMismatch。
3. RegionContext 与 epoch 消息必须存在；不补默认 Region/epoch。
4. 业务 shape 正规化/校验，再通过 NodeStorage 根入口精准查 Region。region_id=0/未注册为 RegionNotFound，不构造 Region 1。
5. 与不可变 RegionMeta 的真实 epoch 比较，不等为 EpochMismatch；更高请求 epoch 也不能被接受或让服务端反向更新描述。本轮所有受信静态描述初始为 `(1,1)`。
6. Peer 核对 region_id，执行完整范围门禁，随后进入原有 permit/读写执行。
7. 成功使用 outcome；失败编码 response.header.error，不能返回成功 execution/result。

既有 Rust etcdRequest 的 sort/serializable/min/max filters/嵌套等 shape 检查移出服务端：native 消息不可表达这些字段。Go 兼容正规化仍必须拒绝它们，不丢弃用户 options。原生必要字段、负数/不支持范围、模板仍须在外部边界检查。

### 3.2 错误来源与最小领域变化

- 延用 PeerError 与 node 透传，不新增全局 KubeMetaError 或每层 wrapper。
- Router 的注册 miss 增加明确 RegionNotFound，避免与 permit/读屏障失败的 Unavailable 混淆。
- RegionMismatch 携带 requested/actual region_id；FutureRevision 携带 requested/current revision；OutcomeUnknown 在发生处保留 timeout/reply-lost 分类，不能在 Service 猜原因。
- Unavailable 的已知底层诊断在发生处最小保留，无法获知时明确 generic diagnostic；不抛弃实际可得来源再填伪原因。必要 owned diagnostic 只在错误路径构造，不要求 PeerError 继续 Copy。
- KeyOutOfRegion 的请求与当前范围可由错误发生点或 Service 已持有的廉价 Bytes/描述提供；不为每次成功请求深拷贝整个 message，也不从未匹配的 Region 伪造 actual 范围。
- StartupError/ConfigLoadError/RaftStartError 与 DB/OpenRaft 来源边界不变；受信 peer_id 矛盾、应用视图落后等不变量直接 fail-fast，不进入 wire Error。

### 3.3 错误分类与可重试性

本轮服务端不自动重试写入、不修正路由。API 契约的公开映射是纯适配与目标客户端职责；完整循环延后。

- 已确认 admission 前拒绝及当前单 voter 普通写的追加前拒绝是 NotAdmitted；不能推广到多 voter ForwardToLeader。
- admission 后 deadline/回执丢失是 OutcomeUnknown；取消/异常编码或传输丢失不证明未执行。
- 读屏障失败是 ReadUnavailable；不能用旧视图补成功。
- RegionMismatch/RegionNotFound/EpochMismatch/KeyOutOfRegion 在已知未生效前提下将来先修正元数据，有限重试后才映射。刷新仍无法覆盖整个范围，就返回明确失败，不跨 Region 拆分或截取。
- 非法输入、集群不匹配、FutureRevision 不用无条件重试掩盖。
- 每次尝试共用调用者原 context/deadline；本轮服务端仍按共享 Config 生成一次命令 deadline，不增加 gRPC timeout 解析或新的客户端超时配置。
- 外层响应矛盾/未知错误变体、已发出写的传输失败，先保守标为未知；不能拿一半 error 信息判断写一定没发生。

## 4. Range 行为

### 4.1 形状与资源门禁

点 key 非空；Interval 必须有限、起点非空、end>start，且正规化后属于一个 Kubernetes 资源。保留现有五形状：

1. 点读。
2. 无尾 `/` 的资源根 LIST，如 `[/registry/pods, /registry/podt)`。
3. 有尾 `/` 的资源 LIST，如 `[/registry/pods/, /registry/pods0)`。
4. 资源内续页，end 不变，start 为最后 key＋`\x00`。
5. 同资源有限区间，例如 namespace 子范围。

资源识别沿用内置资源一段、带点 API group 的两段规则；不因 native schema 能表示更多形式就支持 registry 根全扫描、任意跨资源区间、`[0]` sentinel 或全 keyspace。

limit 必须非负且能转换为 usize；0 不限制，正数限制返回条数。revision 必须非负；0 用最新视图，正数读历史。当前 finite Region 完整包含门禁先于 permit，不裁剪、不跨组转发。

### 4.2 读屏障与一致性

Peer 仍用独立完成任务运行 ensure_linearizable，并将 barrier＋permit 转交请求任务。加载完整 AppliedView 后确认 last_applied 不落后于同组完整 read_log_id，然后在同一 MvccView 扫描；同步扫描结束才归还 permit。

读等待超时/取消不提前归还在途 permit；屏障真实结束后才释放/移交。视图不覆盖成功屏障是 fail-fast；不能改成 ReadUnavailable 或旧数据。

### 4.3 结果与 revision

- 点未命中：kvs 空/count=0/more=false，不是 NotFound 错误，不造全零 KV。
- kvs 按完整 key 字节序递增；count 是整个请求范围在所选历史版本上的总匹配数，limit 不改变 count。
- keys_only 只置空 value，保留 key 与 create/mod/version；count_only 优先，只返回总 count、空 kvs、more=false，不受 limit 截断。两者同时真沿用 count_only 优先，不新加冲突错误。
- 普通 Range.more 表示总 count 大于实际返回条数，不靠追加页伪造。
- 请求 R 控制 KV 历史版本；execution.revision 仍是本次加载的发布视图当前 revision H，可能 H>R。term 来自同一 AppliedView，不从另一次 metrics 查询凑齐。
- 请求 R>视图当前 H 返回 FutureRevision，不等待未来写或伪装“已追上”；没有 Compact，本轮不返回 Compacted。

### 4.4 兼容分页

Get 使用 Point；List 使用 prefix_end(prefix)，Continue 非空替换 start、不改变 end；Count 使用相同 prefix Range＋count_only。原生消息本身不再用 etcd 空 range_end 来混合点读/无界。

后续 Go 适配严格保留上游行为：Get/List 包装 Revision 恒取 RangeResponse.Header.Revision，即 native execution.revision 的当前 H；OptimisticPut/Delete 包装 Revision 恒取本次 TxnResponse.Header.Revision，即 CAS outcome revision。请求历史 R 只控制 KV 版本，不能覆盖任何包装 Revision。多页固定历史版本由调用者继续携带同一 R，不做隐式重新取号，不提供跨 Region 全局快照。

## 5. 单点 CAS 行为

### 5.1 形状

只接受 API 契约的四行矩阵，完全对应当前 convert.rs 的 supported_shape。ModRevision=0＋Put＋ReadCurrent 与创建无 failure 的形状分别保留，不能误删；Delete 必须 ModRevision>0＋ReadCurrent；Version 仅 Put＋ReadCurrent。

oneof 区分 expected=0 与 missing、空 put value 与 missing。success/failure 共用一个 key；无 lease 字段，纯适配遇到兼容 LeaseID 非零必须拒绝，不能 silently strip。MVCC 继续消费普通 TxnCommand、lease_id=0，不从 proto 读取字段。

### 5.2 原子性、发布与结果

- compare 对最新记录 ModRevision/Version 等值，缺失记录按 0 比较。
- success 或 failure 在同一次 apply 内选择；失败回读是判定时的 current，不能随后 Get。
- Put/实际 Delete 推进一次业务 revision；compare 失败和领域 no-op 不推进。Raft last-applied 与完整视图仍在每批发布，不能只在 revision 变化时发布。
- AppliedPut/AppliedDelete/FailedNothing/FailedReadCurrent 分开编码；缺失 current 是真实 optional，不生成假 KV。
- 领域层已有 AppliedDelete(None) 是正常 no-op，转换 deleted=0，即使本轮外部四模板不会产生该路径也不能把它编码成 1。不因此放宽外部 shape 或专门增加只测转发的永久测试。
- success outcome 的 revision/raft_term 来自同一 apply entry；网络超时不撤销已提交写。

### 5.3 容量与 deadline

保持现有同组 Semaphore；route/范围拒绝不占 permit。permit、admission 与回执等待共享一个服务端 deadline，结果分支优先于同次轮询已到期 timer。

admission 成功后，receiver 与 permit 立即移入不可取消完成任务，中间不得插入 await。请求任务超时只停止等待，完成任务仍持有 permit 至真实回执终结；不因 RPC 取消/编码失败释放在途容量。没有请求去重/透明恢复，不新增 retry storms/backoff 框架。

### 5.4 journal 的限定结论

上游 journal 是 Version==n→Put/ReadCurrent，属于第四模板；value 为 opaque bytes，不解释 compaction 数字。结构匹配支持保留 Txn 调用语法并生成一个 native CAS；不需要通用操作树。

当前 key `compact_rev_key` 在生产 Region 外，按现有范围拒绝。此结论不构成 journal/compactor 可运行验收，不特殊放行，不实现 Compact；同形状的区域内 key 可在真实 RPC 集成验证中证明 CAS 功能。

## 6. Go 与 Scheduler 的协同边界

### 6.1 Go 兼容产物

API 契约列出必要方法/字段/helper/import 映射。纯正规化与结果转换只有一套，五方法包装、原生 Get 和受限 Txn 语法共享它；不维护第二份 error 字符串匹配表。

- 自有 import 类型与上游不是同一 Go 类型，调用者所有相关 pb/mvcc/rpctypes imports 同步替换；不能以 type alias 回指上游再生成一份重名 descriptor。
- 复制必要 Proto option 与 gofast 生成逻辑，保留 public 字段/enum/oneof/source ABI；现代 native generator 与旧兼容 generator 各服务自己的契约，不混同。
- 正规化对不支持 options/flags/多 key/嵌套/不同 key 拒绝；无 error 出口 helper 保留签名，按上游已有构造错误行为或延后到可返回 error 的执行入口，不能为了统一 error 修改调用者语法。
- 未实现的网络/管理入口明确 panic。构造参数和辅助类型能编译，不意味着所有 Config 默认、TLS/认证、keepalive、Close 行为本轮已实现。
- 对外实际业务错误采用对应 etcd sentinel 或有依据的标准 gRPC Status；不新增公开 PeerMismatch/NativeError/ErrOutcomeUnknown。

### 6.2 Scheduler schema

13 方法及每个字段的最低结果含义以 API 契约为准。没有服务实现、本轮启动不调用 GetMembers/Bootstrap/AllocId、没有注册心跳；proto 的生成 stub 不注册到 server。

v2 的持久化/纯内存、冷启动窗口、容量策略、时钟新鲜度等是后续运行 Spec；本轮不产生这类恢复与持续可用承诺。所有非 GetMembers 请求携带 cluster_id；Region 上报与查询共享 meta 定义。RegionHeartbeat response 没有调度命令。

Go 客户端将来只调用发现/查询，Bootstrap/AllocId 属于 Store 管理路径。KV 请求不带 peer_id；后续独立 Peer 身份若与受信 metadata 矛盾须发生处 fail-fast，而不是添加可重试 PeerMismatch。

### 6.3 双端错误与元数据演进

未来缓存按范围/Region epoch/leader term/Store 地址分开更新；更低 epoch/term 的迟到回复不能覆盖已知更新值，epoch 更高的请求与落后副本交互时不能反向降低缓存。metadata 查询可跨 Region，实际 Range/CAS 仍不可跨。

这是协同契约，不要求本轮写缓存、retry loop、连接池、单飞加载器或 fake scheduler。后续运行阶段需要单独确认预算/生命周期实现；本轮只交付现在可验证的 schema、纯转换和 Server 行为。

## 7. clean cutover 与活文档

代码实施时必须同时迁移：

1. Rust native 服务注册、输入/结果/error 转换、proto build/lib 和依赖。
2. 所有受影响真实 RPC 测试、fixture、request header 与 stub；非法业务输入应检查 native header.error，而不是重新固定旧 InvalidArgument 文本。
3. Go 必要 copied types/helper/profile、生成与错误/结果适配；调用编译见证只换 import，不能重写 API 表达式。
4. 现行 api-subset/request-flow/module-boundaries 中旧 wire 与 gRPC 业务错误出口，改为本轮真实能力，保留内部保证。
5. 原 design/v2 中“扩展 etdc 请求头”的本轮传输选择标为由 native 取代，但其后续 TSO/Scheduler 目标仍按阶段归属，不把目标回写成现行能力。

旧 Rust etdc service 模块、converter、无消费者 re-export/生成输入在所有使用者迁移后删除。不要保留静默默认 Region、旧服务 alias、gRPC 失败后改走旧接口的 fallback。原型 `_kubemeta_client` 在当前读取位置不存在，不要求恢复或以不存在的代码作为复制来源；以用户证据与上游 v3.6.5 的实际类型为准。

## 8. 风格与边界

### 8.1 沿用的代码风格

领域数据保持 owned Bytes/不可变快照/类型化 Result，错误转换集中 RPC 边界；保留当前结构共享方式，例如实际 writer 的：

```rust
pub(crate) fn view(&self) -> MvccView<B> {
    MvccView::new(self.state.clone(), self.revision)
}
```

proto bytes 不做序列化再反序列化来转换，能借用/移动/Bytes slice 的不深拷贝；必要返回消息编码成本与错误路径诊断不属于额外业务计算。注释仅解释前提/行为，不引用 ADR/Spec。

### 8.2 始终做到

- 根据最高优先级不变量区分请求失败、内部不变量破坏、真实运行失败；保持同组来源与事务原子性。
- 在边界验证原生输入；内部不重复做已经确立的同一业务形状验证；不信任客户端缓存或 incoming metadata。
- 所有 affected callers/tests/docs 与唯一 schema 同步，不把编译/descriptor/消息存在当作业务交付。
- 实施代码前满足 Spec/ADR/Plan/Task 门禁；只有一个代码写者。当前 reviewer 只读，不创建额外写者防护或并发检查。

### 8.3 先取得批准

改变 Region 范围/静态装配、TSO/MVCC revision/读屏障、恢复/持久化语义、引入新的跨模块依赖、去重或真实 Scheduler/Go 自动路由，都超出本轮。不能在反例出现时用特殊 key/错误吞没替代上游裁决。

### 8.4 永远不做

不注册空服务，不返回 fake success，不暴露普通 PeerMismatch，不将未知写自动重放；不做注入/冒烟测试，不添加生产逻辑 cfg(test) 分支/埋点；不修改 vendor/generated/binary 的无关内容，不手改 pb.go。

## 9. 验收与验证矩阵

本次文档审查不是下面业务项的通过记录。后续实现的行为验证按现有布局，命名 `test_<场景>_<行为>`；更新既有测试优先，仅为真实边界/不确定性增加永久用例。永久测试不测字段抄写、纯 forwarding、trivial panic、措辞、getter、源码文本或 incidental 配置默认。

| AC | 可观测要求 | 验证方式 |
|----|------------|----------|
| AC-01 | native four-file schema 与 13 Scheduler 方法完整、仅 Kv 两个 runtime 方法 | 真实 protoc/Go/Rust 生成编译；实际服务行为见 AC-12 |
| AC-02 | 必要 Go A/B/C 调用点只替换 import 后编译 | 实际消费者或编译见证；不改表达式/删除失败调用，不永久测试源码文本 |
| AC-03 | 点读命中/未命中、历史 R 与当前 Header.H 分别正确 | 真实 native RPC：写两个版本后用旧 R 读，确认旧 value 与当前 H；未命中是空结果 |
| AC-04 | LIST 按序、limit 不改变 count、Continue 保持 end 与 R，无漏项/重复 | 真实 RPC 多页/资源与 namespace 边界；使用独立临时目录 |
| AC-05 | keys_only 保留版本元数据；count_only 优先且 more=false | 消费可观察结果，覆盖真实键集及 limit，不测试内部结构 |
| AC-06 | 四种 CAS 模板真执行，失败 current 来自同次事务，失败/no-op 不推业务 revision | 迁移现有 CAS RPC 与 MVCC invariant 行为；区域内 journal 同形状 key；不为测试放行 compact_rev_key |
| AC-07 | 外部 malformed/不支持模板不写数据；合法业务 unknown Region/epoch/越界为对应 native error | 真实 RPC 前后读/版本证明无副作用；不只断言非空或 not-throw |
| AC-08 | 原生结果转为兼容响应不造 KV/count/deleted/header | 纯适配中有消费者可见差异的边界用例；delete no-op 结合现有领域行为验证，不只测 forwarding |
| AC-09 | error 先确定性分类再映射；unknown/malformed error 不当成功、不重放写 | 纯错误处置决策/适配边界；本轮不声称自动缓存/retry loop 已验证，不执行故障注入 |
| AC-10 | 当前读屏障/发布/permit 取消语义不退化 | 保留并运行已有真实行为单元/集成回归；不新增生产钩子；只做接口切换而不模拟未实现恢复 |
| AC-11 | peer_id 内部矛盾不成为 RPC/重试错误 | schema 与设计审查确认无 PeerMismatch；当前无独立 peer_id 不制造虚假运行测试，真实模型引入时落实 fail-fast |
| AC-12 | endpoint 只提供 native Kv；旧服务/未实现 native服务不可成功调用 | 实际注册面验证旧方法不可达；不 re-pin unimplemented 文本/默认行为永久测试 |
| AC-13 | fresh-start/固定生产身份/有限范围与启动失败来源保持 | 现有生产入口与 startup/bind/DB failure 回归；不新增非空目录恢复测试或检查 |
| AC-14 | 本次 docs/生成源/Stage 记录与真实交付一致 | 当前 Markdown 相对链接/索引与 review 证据；不引用历史通过替代本轮 |

只在上述本轮范围内验收。Go New/自动路由、Scheduler、TSO、全量 Kubernetes/sonobuoy 运行不属于本轮验收；API 声明或 panic 能力不作为已实现业务。

## 10. 门禁与未决项

- 本轮架构方向、7C、有限 Region、错误职责与双身份规则已经接受，不再重开。
- Spec/API v2 已有 reviewer 明确共识；用户随后授权生成 Plan/Todo/Contract，并要求执行者知识自包含。相关执行资料和契约已落盘审查，仍未创建 READY 或修改生产代码；实现前上游/计划的人类确认与依赖实证保持门禁。
- 已核实的调用、闭包、flags、结果和错误细节由 [执行知识手册](../tasks/execution-handbook.md)、[完整兼容素材](../design/compatibility-materials.md)、[验证recipe](../tasks/verification-recipes.md) 提供，执行者不再到外部库/调用者核查语义；自身源码阅读仅用于编辑，差异交主模型。
- reviewer 若发现现有实现与已裁定不变量矛盾，按高优先级规则记录并修正规范；不得反向修改不变量以迎合现实现。
- 当前没有以占位/后续为借口省略的本轮 schema。后续运行语义仅在明确排除范围内延后；发现必须改变本轮范围的实质冲突时报告而非默默缩减。
