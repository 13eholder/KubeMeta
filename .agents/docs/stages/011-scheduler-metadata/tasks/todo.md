# Stage 011 任务列表

TASK-001～019 全部完成并验收：TASK-006～010 为设计、共享基础设施与规则收敛历史；TASK-011～019 于 2026-10-15 按六批三审编排实施完毕，逐批验收 COMPLETED，R1／R2／R3 合并对抗审查均 AGREE；各任务 AC 勾选与验证证据以下文及对应 Contract Required Evidence 为准。

## TASK-001：确认完整能力范围与 Spec

**描述**：与用户讨论 scheduler 的完整集群元数据管理能力及项目优化范围，形成可验收的 Spec。

**验收条件**：
- [x] AC-01：12 个 Scheduler 元数据 RPC 的交付行为、状态生命周期与后续 Server／客户端接入边界明确；Tso 保留 schema。
- [x] AC-02：Scheduler 库／本体 service／薄二进制、协议再生成与消费者机械迁移范围明确。
- [x] AC-03：最终 [Spec](../spec/scheduler-metadata.md) 已链接，成功标准 AC-01～10 可验证，无未决架构阻断。

**验证**：AC-01～03 → 对照用户最终裁定、现行 schema／权威文档与 reviewer 最终共识，见 Spec 和 [ADR-049](../docs/adr/ADR-049-scheduler-metadata-authority-and-layout.md)。

**依赖项**：无。

## TASK-002：接受设计决定与 API 契约

**描述**：先记录并接受影响实现的架构决定，再确定有效 API 合同与跨模块边界。

**验收条件**：
- [x] AC-01：元数据权威、Peer 发号、配置身份、持久化与布局决定已写入 ADR-049 并获接受；后续 Region ID 仅保留来源说明。
- [x] AC-02：Spec 中 API 契约覆盖 12 个 RPC 的并发、错误、流式交互与调用方责任。
- [x] AC-03：现行不变量／边界已核对；当前实现状态保持，新增能力在实施收尾同步正本；Stage 链接已更新。

**验证**：AC-01～03 → `SchedulerDesignReviewer` 最终 AGREE，无剩余阻断；对照 ADR／Spec 与现行正本的一致性，本次链接／索引结果记录在 [Stage](../STAGE.md)。

**依赖项**：TASK-001。

## TASK-004：按最新裁定重做 Scheduler 设计

**描述：** 以统一 Metadata 所有权、独立 Allocator 与薄 Scheduler service 入口为组件方向，纳入用户最新 StoreId、ClusterId、地址变更和 ID 序列决定，重做可实现设计。

**验收条件：**
- [x] AC-01：身份取得、cluster_id 持久化／核对、Store 注册地址变更与 URL 冲突的完整请求时序和错误合同明确。
- [x] AC-02：统一批量 ID 序列的 next／reserved_end／issued_end／启动加载／溢出边界明确；RegionId 冲突已获用户裁定并同步系统不变量。
- [x] AC-03：Scheduler、Metadata、Allocator、StoreRegistry、RegionView、MetaStore 的结构体字段、所有权、持久性与锁边界明确。
- [x] AC-04：公开构造／加载／调用函数、内部业务入口和 RPC 适配均有精确 Rust 签名、错误及线性化／发布后置条件。
- [x] AC-05：URL 规范化、`url` 依赖、地址迁移与生成物消费者清单可执行；未扩入生命周期、Split、补副本或 TSO。
- [x] AC-06：`SchedulerDesignReviewer2` 对设计草案和落盘文档多轮审查后最终 AGREE，全部阻断及非阻断建议均已收敛。
- [x] AC-07：[ADR-050](../docs/adr/ADR-050-scheduler-runtime-identity-and-persistence.md) 取代 ADR-049；[当前 Spec](../spec/scheduler-metadata.md)、Stage、Plan、Task、系统不变量和架构总览已同步。

**验证：** AC-01～07 → 对照用户八项裁定、`invariants.md`、当时 schema、生成 tonic trait 与错误边界完成逐条设计审阅；reviewer 最终 AGREE。该 Task 为设计交付，`scheduler.proto` 仅清理一行不进入 descriptor 的过期 service 注释，无 wire 变化，未实现 Scheduler 生产行为。

**依赖项：** TASK-001、TASK-002（历史需求与前一版基线）；均已满足。

**Task Contract：** 本任务为主模型设计与文档任务，不委派实现，不创建 Task Contract。

**可能涉及的文件：**
- `.agents/docs/stages/011-scheduler-metadata/docs/adr/ADR-050-*.md`
- `.agents/docs/stages/011-scheduler-metadata/spec/scheduler-metadata.md`
- `.agents/docs/stages/011-scheduler-metadata/STAGE.md`
- `.agents/docs/stages/011-scheduler-metadata/tasks/{plan,todo}.md`
- `.agents/docs/architecture/invariants.md`（仅先取得 RegionId 裁定后）

**估算范围：** 大（阶段内完整设计与接口合同；需拆分子文档工作，但由一位设计 owner 维护一致性）

## TASK-005：共享 crates 与 bootstrap 设计

**描述：** 在 Stage 011 内新增 ADR-051 和独立 Spec，冻结 `protos/`／Rust proto crate／RocksDB crate 布局、Column Family fail-fast、`BootstrapError` 合并、client listener 预绑定、peer 端点延后与迁移边界；设计由用户主动审阅，不委派 reviewer。

**验收条件**：
- [x] AC-01：ADR-051 明确当前问题、决定、替代方案、后果、新类型理由及用户审阅点。
- [x] AC-02：Spec 精确到目录、Cargo 依赖、`Db`／`Server` 字段、公开与内部函数、错误、启动顺序、迁移面和验收标准。
- [x] AC-03：CF 缺失为 fail-fast；不新增 `ColumnFamilySpec`、`StartupError`、Builder、网络资源包装类型、存储 trait 或假 Peer 服务。
- [x] AC-04：文档明确 client listener 必须在 Store 持久状态前绑定，peer 端点随真实 transport 合同延后，并记录启动期 TCP backlog 的可观察后果。
- [x] AC-05：用户于 2026-10-15 逐项审阅并明确接受；未以 reviewer 结论替代用户批准。

**验证：** AC-01～04 → 静态核对新 ADR／Spec、现行源码、LSP 消费者、Stage／Plan／Task 和相对链接；AC-05 → 本对话中的用户明确批准。

**依赖项：** TASK-004。

**Task Contract：** 设计与文档任务，不委派实现，不创建 Task Contract；设计审阅按用户要求未调用 reviewer。

**可能涉及的文件：**
- `.agents/docs/stages/011-scheduler-metadata/docs/adr/ADR-051-*.md`
- `.agents/docs/stages/011-scheduler-metadata/spec/shared-crates-and-server-bootstrap.md`
- `.agents/docs/stages/011-scheduler-metadata/{STAGE.md,tasks/plan.md,tasks/todo.md}`
- `.agents/docs/stages/011-scheduler-metadata/spec/scheduler-metadata.md`（仅登记提议门禁，接受后再改实施合同）
- `.agents/docs/stages/INDEX.md`

**估算范围：** 中（设计文档与 Stage 同步，不修改生产代码）。

## TASK-003：冻结实现任务与验证安排

**描述：** 在 TASK-004／005 的已接受合同基础上，把 ADR-051 的 M1／M2／M3 拆为 TASK-006～008 及对应 Task Contract；Scheduler 业务实现另行拆分，不在本任务补定架构。

**验收条件**：
- [x] AC-01：共享 crates／bootstrap Spec 的 AC-01～AC-07 完整映射到 TASK-006～008 的稳定 AC，依赖和可写文件边界明确。
- [x] AC-02：每个实施 Task 都有消费者可见行为、回归和架构边界验证；协议迁移包含 LSP 核对的全部 Rust 消费者、Go 生成线及内嵌生成流程图。
- [x] AC-03：三份 Contract 经 `BootstrapContractReviewer` 对抗审查并最终 AGREE；实现前门禁时 TASK-006 转为 READY，TASK-007／008 因前序未完成保持 DRAFT。

**验证：** AC-01～03 → reviewer 首轮唯一 blocker 为 TASK-006 未授权更新 `docs/assets/proto-generation.svg`；补入 C5/V5 并同步澄清 Spec §8.5 后复审最终 AGREE。该条记录实现前门禁状态；当前完成状态以各 Contract 与 Stage 镜像为准。

**依赖项：** TASK-004；TASK-005/AC-05。

## TASK-006：M1 迁移 protobuf 唯一源与 Rust 生成 crate

**描述：** 将现有 schema 原样迁移到根 `protos/`，把 Rust 生成入口迁移并改名为 `crates/kubemeta-proto`，一次性迁移 Rust／Go 消费者和当前活文档，不改变 wire schema。

**验收条件**：
- [x] AC-01：根 `protos/` 是唯一 schema 源，`crates/kubemeta-proto` 是唯一 Rust 生成入口，旧 `proto/`、`proto` dependency alias 和兼容 re-export 均不存在。
- [x] AC-02：`kubemeta_proto::kubemeta` 构建成功；全部旧 Rust 消费者已迁移，server 与 scheduler manifest 使用新 package 名。
- [x] AC-03：`client/go/generate.sh` 只从根 `protos/` 读取；连续两次生成字节稳定，Go API 构建／测试通过，生成物只由脚本刷新。
- [x] AC-04：workspace 与 Server 真实 gRPC 路径无回归，活文档只保留新路径，历史 Stage／ADR 原文未批量改写。

**验证：** V1～V5 全部通过，完整命令与结果见 [TASK-006 Contract](../task-contract/TASK-006.md) Required Evidence；生成器仅清除一处文件中的两段既有注释漂移，未改变 wire/API。

**依赖项：** TASK-005。

**Task Contract：** [TASK-006](../task-contract/TASK-006.md)。

## TASK-007：M2 提取同步 RocksDB 机制 crate

**描述：** 新建 `crates/kubemeta-rocksdb`，把通用 LZ4 打开、固定同步写、pinned get 与迭代机制从 Server 移出；Server 继续拥有 Raft CF/key schema，Scheduler 仅取得后续 MetaStore 所需依赖。

**验收条件**：
- [x] AC-01：`kubemeta_rocksdb::Db` 与 Spec 精确接口一致；default/声明 CF 可读写，重复／显式 default 声明及缺失 CF 按合同 fail-fast，真实引擎失败保留原始 Error。
- [x] AC-02：`Db::write_sync` 是共享机制唯一写入口，原始 DB 与 `sync=true` 策略不可分离；共享 crate 不含 Server／Scheduler 业务 key、编码或存储 trait。
- [x] AC-03：Server `SharedStorage`／`RaftLogStore` 改用共享 Db，meta/log key layout 与持久行为不变；server/scheduler 不直接依赖 `rust-rocksdb`。
- [x] AC-04：共享 crate 5 个聚焦测试、Server LogStore 3 个测试、workspace 60 个测试、真实启动 smoke 及活文档边界检查通过。

**验证：** V1～V5 全部通过，完整命令与结果见 [TASK-007 Contract](../task-contract/TASK-007.md) Required Evidence；default descriptor 机制修正已有依赖源码证据并同步 Spec。

**依赖项：** TASK-006 完成。

**Task Contract：** [TASK-007](../task-contract/TASK-007.md)。

## TASK-008：M3 重构 Server bootstrap 与 client 端点

**描述：** 把网络绑定、目录／DB、Node／Region 启动编排集中到 `server::bootstrap`，删除 Bind/Listen 两阶段和 `StartupError`，迁移 client listen/advertise 配置；Peer endpoint 继续保持未实现。

**验收条件**：
- [x] AC-01：`NetworkConfig`、`Config::new`、`BootstrapError`、bootstrap 函数与 `Server` 字段／方法和已接受 Spec 精确一致；构造器保持纯构造。
- [x] AC-02：client listener 在任何 data/snap/DB/Raft 副作用前通过一次 `TcpListener::bind` 完成 bind/listen；冲突返回 `BindClient` 且不创建目录，端口 0 经 `client_addr()` 返回实际地址。
- [x] AC-03：Region 保持 `create_peer → Peer::start → add_peer`、共享 deadline、首错取消和 panic 传播；现有 KV／Raft 行为无回归。
- [x] AC-04：旧 `StartupError`、`reserve`、`TcpSocket`、`local_addr()` API 和 `test_start_before_serve` 偶然行为合同全部删除，不留 alias。
- [x] AC-05：没有 peer 配置、第二 listener、空/no-op Peer handler、`peer_url` 发布、网络资源包装类型、Builder 或新增启动错误层。
- [x] AC-06：Server 实际 gRPC smoke、workspace 62 tests 与启动活文档更新通过。

**验证：** V1～V6 全部通过，完整命令、旧符号计数与实际启动观察见 [TASK-008 Contract](../task-contract/TASK-008.md) Required Evidence。

**依赖项：** TASK-007 完成。

**Task Contract：** [TASK-008](../task-contract/TASK-008.md)。

## TASK-009：外部只使用具名 CF

**描述：** 按用户复审决定，业务调用方显式使用具名 CF，RocksDB default CF 只作为引擎内部结构；共享 Db 不重复校验调用方常量，以 descriptor 一次打开 default 与全部具名 CF，并统一禁用压缩。

**验收条件**：
- [x] AC-01：ADR-051、共享 crates Spec、系统不变量和模块边界统一规定全部 CF 禁用压缩。
- [x] AC-02：`Db::open` 一次列出 default 与全部具名 CF，首次创建和数据库重开使用同一路径；空/default/重复 CF 校验代码不存在。
- [x] AC-03：Server `meta`/`log` 行为不变，未来 Scheduler 使用具名 `meta`；default CF 无业务读写路径。
- [x] AC-04：共享 Db 重开、LogStore、CAS 与 workspace 验证通过，旧 `DB::open + create_cf` 路径和 LZ4 死代码不存在。

**验证：** 共享 Db 2/2（同一测试完成写入、关闭、重开和读回）、LogStore 3/3、CAS 1/1、workspace 59 tests 与格式检查通过；旧打开路径、LZ4 helper 和编译警告清零。

**后续审计：** 上述历史测试通过，但后续源码审查确认 `DB::open_cf` 未为各 descriptor 显式设置 `CompressionType::None`；“全部 CF 无压缩”结论撤销，由 TASK-019 接管。TASK-009 的用户裁定与历史命令保留，不作为当前实现满足证据。

**依赖项：** TASK-007；2026-10-15 用户明确批准此规范调整并授权主模型直接实施。

**Task Contract：** 不适用；本任务由主模型直接执行，不委派 sub agent。

## TASK-010：收敛代码注释规则

**描述：** 删除独立上下文工程注释规范，把唯一规则收敛到项目 `AGENTS.md`：代码中不得新增注释，迁移代码时必须原样保留已有注释。

**验收条件**：
- [x] AC-01：独立注释规范文件已删除，`AGENTS.md` 知识地图不再索引该文件。
- [x] AC-02：`AGENTS.md` 硬规则明确“不新增注释；迁移代码时原样保留已有注释”。
- [x] AC-03：活文档与历史证据中的旧文件名引用已清理或改写，不产生断链。

**依赖项：** 2026-10-15 用户明确指示。

**Task Contract：** 不适用；本任务由主模型直接执行。

## TASK-011：迁移 Scheduler 协议与全部消费者

**描述：** 按最终 Spec 一次性修改三份 native proto，重新生成 Rust／Go 产物并迁移 Server 消费者；不保留旧消息、字段别名或兼容 re-export。

- [x] AC-01：Store、Interval、BootstrapRequest、PutStoreResponse、StoreNotFound 和 IdExhausted 的 schema 与字段号／reserved 合同精确落地。
- [x] AC-02：Rust 全量生成成功，Server 的有限 Region 区间与错误转换消费者全部迁移，无旧 `RegionRange`／`Store.address` 路径。
- [x] AC-03：Go 冻结生成连续两次稳定，compat 对新增错误 kind 保持保守分类，不增加猜测性重试。
- [x] AC-04：13 个 Scheduler RPC 与编号保持；Tso schema 保留；无手工生成物、旧 DTO、alias 或 shim。

**验证：** V1～V5 全部通过，命令与结果见 [TASK-011 Contract](../task-contract/TASK-011.md) Required Evidence。

**依赖项：** TASK-009。

**Task Contract：** [TASK-011](../task-contract/TASK-011.md)。

## TASK-012：实现 Scheduler 配置、模型与错误基础

**描述：** 建立 Scheduler 依赖、配置／URL 边界、ID 与运行时模型、错误层和 FatalState，为持久化及 RPC 切片提供冻结的 crate 内接口。

**验收条件**：
- [x] AC-01：Cargo 依赖、RawConfig／Config、默认窗口、配置文件与加载错误符合 Spec，公开配置字段保持封装。
- [x] AC-02：CanonicalUrl 完整实现显式端口、规范化与拒绝合同，无 DNS 或别名推断。
- [x] AC-03：ID newtype、Store／Region／Bootstrap／扫描模型字段、构造和相等语义完整，跨 ID 类型不能隐式转换。
- [x] AC-04：公开与内部错误、FatalState 首错保留／信号／服务门禁完整；不引入 anyhow、存储 trait 或测试注入钩子。

**验证：** V1～V5 全部通过，命令与结果见 [TASK-012 Contract](../task-contract/TASK-012.md) Required Evidence。

**依赖项：** TASK-009。

**Task Contract：** [TASK-012](../task-contract/TASK-012.md)。

## TASK-013：实现 MetaStore 持久化与恢复

**描述：** 实现 Scheduler 独占 `meta` CF、硬状态编码、首次初始化、完整加载和损坏拒绝；全部同步 RocksDB 操作进入 blocking 边界。

**验收条件**：
- [x] AC-01：首次打开原子写入 cluster 与 allocator；相同配置重开恢复，cluster mismatch、缺项、尾随字节和不变量损坏拒绝启动。
- [x] AC-02：Allocator、Store、Bootstrap 使用固定 key/version/bincode 布局和单 WriteBatch 同步提交；default CF 无业务读写。
- [x] AC-03：真实 DB 错误、编码／解码和 blocking Join 错误保留来源；MetaStore 不定义 trait 或内存替身。
- [x] AC-04：真实 RocksDB 测试覆盖初始化、重开、四类硬状态加载和损坏状态。

**验证：** V1～V4 全部通过，命令与结果见 [TASK-013 Contract](../task-contract/TASK-013.md) Required Evidence。

**依赖项：** TASK-012、TASK-019。

**Task Contract：** [TASK-013](../task-contract/TASK-013.md)。

## TASK-014：实现 Metadata 硬状态提交

**描述：** 实现 Metadata 恢复、Store 注册／换址、唯一 Bootstrap、claims、原子发布、不可取消 commit 与硬写失败 poison。

**验收条件**：
- [x] AC-01：恢复重建 StoreRegistry、Bootstrap、RegionView 和全局 claims，全部持久化不变量在开放服务前核对。
- [x] AC-02：PutStore 覆盖新 claim、规范幂等、同 ID 原子换址、跨角色 URL 冲突和并发唯一获胜。
- [x] AC-03：Bootstrap 覆盖完整输入校验、唯一提交、完整幂等比较以及 Bootstrap／Region／claims 同一发布点。
- [x] AC-04：硬写任务不随请求取消；DB 错误不发布内存状态，FatalState 只保留首错并阻止后续业务。

**验证：** V1～V5 全部通过，命令、并发与重开证据见 [TASK-014 Contract](../task-contract/TASK-014.md) Required Evidence。

**依赖项：** TASK-013。

**Task Contract：** [TASK-014](../task-contract/TASK-014.md)。

## TASK-015：实现统一 ID Allocator

**描述：** 实现 Store／Region／Peer 共用的批量 ID 序列、两个持久化前沿、窗口扩展、取消安全和 issued proof。

**验收条件**：
- [x] AC-01：从 AllocatorRecord 恢复 next／reserved_end／issued_end，非法前沿拒绝启动。
- [x] AC-02：对已经过 service 边界校验的合法 NonZeroU32 count，每批 issued_end 先同步后响应，扩窗、饱和和耗尽不回绕；1..=10000 wire 限制由 TASK-017 独占。
- [x] AC-03：不可取消任务持有 state 锁贯穿计划、持久化与发布；并发范围不重叠，取消只产生合法空洞。
- [x] AC-04：require_issued 使用 Acquire 已发布前沿，只接受有效且已消费 ID。

**验证：** V1～V4 全部通过，命令、范围集合与重开证据见 [TASK-015 Contract](../task-contract/TASK-015.md) Required Evidence。

**依赖项：** TASK-014。

**Task Contract：** [TASK-015](../task-contract/TASK-015.md)。

## TASK-016：实现心跳软状态与 Region 查询

**描述：** 在 Metadata 的短同步 published 锁域内实现 Store/Region 心跳、静态路由、有限区间查询和分页扫描，不增加持久写。

**验收条件**：
- [x] AC-01：StoreHeartbeat 只更新已注册 Store 的内存统计并检查容量，不改变 URL、claims 或 Region。
- [x] AC-02：RegionHeartbeat 只接受 Bootstrap Region，完整验证描述／leader／progress，正确处理 epoch/term 回退并更新软状态。
- [x] AC-03：GetRegion、GetRegionById、ScanRegions 满足有限半开区间、排序、limit、more、未命中和静态路由合同。
- [x] AC-04：软状态不落盘、不跨 await 持锁；重启只恢复静态 Region，leader／term／统计为空。

**验证：** V1～V4 全部通过，命令与结果见 [TASK-016 Contract](../task-contract/TASK-016.md) Required Evidence。

**依赖项：** TASK-014。

**Task Contract：** [TASK-016](../task-contract/TASK-016.md)。

## TASK-017：实现 Scheduler tonic Service

**描述：** 实现协议适配、11 个 unary RPC、RegionHeartbeat 双向流和 Tso 未实现出口，业务错误统一放响应信封。

**验收条件**：
- [x] AC-01：全部 decode/encode/error helper 与字段级错误映射符合 Spec，Metadata／Allocator 不依赖 tonic 类型。
- [x] AC-02：GetMembers 与其余 unary RPC 的 header、cluster、成功载荷和业务错误信封完整，poisoned runtime 统一 UNAVAILABLE。
- [x] AC-03：RegionHeartbeat 每流一个任务、容量 1、逐输入同序响应和背压；fatal、transport、关闭均终止且无永久任务。
- [x] AC-04：Tso 立即返回 UNIMPLEMENTED；不实现调度指令、重试、生命周期状态或无界队列。

**验证：** V1～V5 全部通过，命令与结果见 [TASK-017 Contract](../task-contract/TASK-017.md) Required Evidence。

**依赖项：** TASK-011、TASK-015、TASK-016。

**Task Contract：** [TASK-017](../task-contract/TASK-017.md)。

## TASK-018：实现 Scheduler 网络运行时与端到端服务

**描述：** 实现两阶段 TcpSocket 生命周期、启动装配、FatalState 关闭、薄二进制与真实 gRPC 集成验收，并同步当前架构文档。

**验收条件**：
- [x] AC-01：start 先按地址族 bind TcpSocket、再打开 Metadata／Allocator；bind 失败无新持久状态，start 成功尚未 listen。
- [x] AC-02：serve 的 listen、tonic、外部 shutdown 和 fatal 结果分别映射 Listen／Serve／Ok／Fatal，流与服务共同终止。
- [x] AC-03：crate 根只导出 Config、Server、start 和具名错误；main 只加载配置、运行服务并报告 source 链。
- [x] AC-04：真实 RocksDB／tonic 集成覆盖 Spec AC-01～AC-11，当前架构／请求流／错误文档与实然一致。

**验证：** V1～V6 全部通过（V6 与 C5 文档由主模型执行），命令、RPC/重启/并发结果与源码证据见 [TASK-018 Contract](../task-contract/TASK-018.md) Required Evidence。

**依赖项：** TASK-017。

**Task Contract：** [TASK-018](../task-contract/TASK-018.md)。

## TASK-019：纠正共享 Db 全 CF 无压缩打开

**描述：** 在 Scheduler MetaStore 实施前修正共享 Db：一次 descriptor 打开引擎 default 与全部具名 CF，全部显式无压缩（`DBCompressionType::None`），保持调用方常量不校验并支持数据库重开。

**验收条件**：
- [x] AC-01：`Db::open` 使用 `DB::open_cf_descriptors`，default 与全部具名 CF 均显式无压缩；旧 `DB::open_cf` 和 LZ4 helper 不存在。
- [x] AC-02：业务仍只通过具名 CF 读写；共享层不增加空/default/重复名称校验，write_sync 与现有调用方接口不变。
- [x] AC-03：真实 RocksDB 完成写入、关闭、同一 CF 集合重开和读回；现有 Server LogStore 行为不变。

**验证：** V1～V4 全部通过，命令与结果见 [TASK-019 Contract](../task-contract/TASK-019.md) Required Evidence。

**依赖项：** TASK-009 的用户裁定；现有源码尚未满足该裁定。

**Task Contract：** [TASK-019](../task-contract/TASK-019.md)。
