# 任务清单：Scheduler 真实接入

## TASK-001：权威文档迁移

**描述：** 按 Spec「权威文档迁移」清单更新五份活文档，使生产仅 Scheduler 装配、两阶段启动、心跳与 panic 语义、peer_id 门禁、Client/Server 校验职责、scheduler 模块依赖白名单成为权威表述，先于任何代码任务。

**验收条件：**
- [x] AC-01：invariants.md 删除 standalone 受信形态，写入 Scheduler 唯一装配、旧 Bootstrap panic!、两阶段启动、心跳重连上限 panic!、peer_id 三方一致性门禁；执行时门禁表述保留，业务参数矩阵链接 api-subset 正本、不复述
- [x] AC-02：module-boundaries.md 写入 bootstrap 不持 listener、bootstrap/server→scheduler 白名单、node 根 HeartbeatSnapshot 出口、scheduler 模块仅依赖 proto/tonic 与自有 DTO
- [x] AC-03：request-flow.md 按两阶段启动与 Scheduler 发现更新启动与请求路径；api-subset.md 写入 Client 业务矩阵与 Server 保留拒绝（缺 wire 字段、数值不可表示、UnrepresentableRange）；overview.md 装配形态同步
- [x] AC-04：活文档合规：不引用 stages/ 路径、无信息黑洞句、唯一正本不重复表述、相对链接与索引检查本次通过

**验证：** 见 Contract TASK-001 的 Acceptance Mapping 与 Verification。
**依赖项：** 无
**Task Contract：** `.agents/docs/stages/012-scheduler-integration/task-contract/TASK-001.md`
**可能涉及的文件：** `.agents/docs/architecture/{invariants,module-boundaries,request-flow,api-subset,overview}.md`
**估算范围：** 中（5 文件）

## TASK-002：Server 配置重构

**描述：** 重构 server 配置：NetworkConfig 增 peer_url，新增 SchedulerConfig（endpoint 与双心跳间隔），NodeConfig 删除 cluster_id/member_id，Config::new 改六参数签名，新增 with_heartbeat_intervals builder。

**验收条件：**
- [x] AC-01：config.rs 目标结构与 S1 冻结签名一致；serde 默认 10000/60000 与 deny_unknown_fields 生效
- [x] AC-02：config.toml 含 network.peer_url 与 [scheduler] endpoint，node 节不再含 cluster_id/member_id
- [x] AC-03：~~--config CLI~~（已删除：入口改用子进程工作目录与固定相对配置路径，不新增命令行接口）
- [x] AC-04：单元测试覆盖反序列化默认值、未知字段拒绝、六参数构造、builder 覆盖、from_toml 新结构

**验证：** 见 Contract TASK-002。
**依赖项：** TASK-001
**Task Contract：** `.agents/docs/stages/012-scheduler-integration/task-contract/TASK-002.md`
**可能涉及的文件：** `server/src/config.rs`、`server/config/config.toml`、`server/tests/unit/config.rs`
**估算范围：** 小（3 文件）

## TASK-003：动态身份装配与 HeartbeatSnapshot

**描述：** RegionMeta 增 peer_id 并贯穿 create_raft/Peer::start，Peer 保存 peer_id，构造、start 成功、Router 登记前三阶段三方一致性断言，node 根导出只读 HeartbeatSnapshot（Router 增内部只读 Peer 出口）；同步迁移 node.rs::test_support 与 node/peer/raft/router 单元测试中对 Config::new 与 config.node.cluster_id/member_id 的消费。

**验收条件：**
- [x] AC-01：S2 签名落地；Peer::start 以 peer_id（不再读 store_meta.store_id）初始化唯一 voter，OpenRaft NodeId 等于 peer_id
- [x] AC-02：Peer 构造、start 成功、Router 登记前三阶段均断言 RegionMeta.peer_id == Peer.peer_id == raft metrics id；三个落点各有故意错配 fail-fast 测试
- [x] AC-03：S3 HeartbeatSnapshot 字段真实来自 raft 状态与 applied watermark，leader 缺失时 leader_id 为 None
- [x] AC-04：store_id 仅表示承载节点，不再作为 Raft NodeId 或 voter 成员使用；S1 消费点（test_support、单元测试）不再读取 config.node.cluster_id/member_id

**验证：** 见 Contract TASK-003。
**依赖项：** TASK-001
**Task Contract：** `.agents/docs/stages/012-scheduler-integration/task-contract/TASK-003.md`
**可能涉及的文件：** `server/src/node/global_ctx.rs`、`server/src/node.rs`、`server/src/node/router.rs`、`server/src/peer.rs`、`server/src/raft.rs`、`server/tests/unit/` 对应镜像
**估算范围：** 中（5-6 文件）

## TASK-004：scheduler 模块与 Server 启动编排

**描述：** 新增 server::scheduler 模块（tonic 客户端、类型化错误、DTO、重试与心跳 RPC），bootstrap 改两阶段启动（先 bind 不 listen、控制面序列、动态装配、AlreadyBootstrapped panic!），server 拥有心跳任务监督与首次 ACK 后 listen。

**验收条件：**
- [x] AC-01：控制面启动序列 GetMembers → AllocId(1) → PutStore → AllocId(2) → Bootstrap 在 10s 总预算、2s 单次 deadline 内完成；重试分类与预算、Bootstrap 同请求 3 次符合 Spec
- [x] AC-02：BootstrapError 增 Scheduler（含 operation/source）与具名网络配置变体；peer_url 端口 0 与 https scheme 被拒绝；已有 Bootstrap 记录 panic!
- [x] AC-03：client socket 以 TcpSocket 机制先 bind 不 listen；首次 RegionHeartbeat ACK 通过信封校验后才 listen；advertise 端口 0 替换规则符合 Spec
- [x] AC-04：心跳任务 JoinSet 监督：ACK deadline 5s、断流 1s 退避重连、连续 5 次 panic! 且经 serve 观测传播；正常关闭先取消再 await，再释放连接与 Node
- [x] AC-05：心跳内容来自 HeartbeatSnapshot→DTO 显式转换，两条流均消费响应，StoreHeartbeat 数据不穿透 Peer/Raft

**验证：** 见 Contract TASK-004。
**依赖项：** TASK-002、TASK-003
**Task Contract：** `.agents/docs/stages/012-scheduler-integration/task-contract/TASK-004.md`
**可能涉及的文件：** `server/src/scheduler.rs`（拟新增）、`server/src/bootstrap.rs`、`server/src/bootstrap/node.rs`、`server/src/bootstrap/region.rs`、`server/src/server.rs`、`server/src/lib.rs`、`server/Cargo.toml`（scheduler path dev-dependency）、`server/tests/unit/` 对应镜像
**估算范围：** 大（7-8 文件）

## TASK-005：服务端业务参数校验迁移

**描述：** Rust 删除与 Client 重复的空 key/负值/业务支持矩阵判断，RangeError 收窄为 UnrepresentableRange，保留 wire 必需字段解码、数值可表示性与单资源视图拒绝，并保留直接原生请求回归用例。

**验收条件：**
- [x] AC-01：RangeError 仅余 UnrepresentableRange；convert.rs 不再含空 key/负 revision/负 compare/四模板矩阵判断及独立的负 limit 业务分支（i64→usize 表示转换及其拒绝保留）
- [x] AC-02：wire 拒绝保留：必需 oneof/字段缺失、Interval end<=start、limit 数值不可表示（i64→usize）；负 compare（ModRevision/Version 为 i64，无可表示性边界）属 Client 独占，服务端不再拒绝
- [x] AC-03：直接原生请求回归用例：跨资源区间返回 UnrepresentableRange、缺字段拒绝；cluster/region/epoch/范围门禁行为不变
- [x] AC-04：失效的原参数归属测试移除而非重新固定；保留的纯适配测试行为覆盖不变

**验证：** 见 Contract TASK-005。
**依赖项：** TASK-001
**Task Contract：** `.agents/docs/stages/012-scheduler-integration/task-contract/TASK-005.md`
**可能涉及的文件：** `server/src/command/kv.rs`、`server/src/service/kv/convert.rs`、`server/tests/unit/command/`、`server/tests/unit/service/`（含 RegionMeta::interval 三参与 config.node 消费适配）
**估算范围：** 中（4-5 文件）

## TASK-006：Go Client 运行时与 compat 两阶段

**描述：** clientv3 实现真实 New/Close/Ctx/Endpoints/Get/Txn.Commit：Config 支持矩阵、Scheduler 发现与 cluster 绑定、compat 两阶段、路由缓存、读有限重试、写不重放、cluster 不匹配 sticky 失败、Close 幂等；删除 unavailableKV 死实现，执行已批准的注释例外，更新 docs/client.md。

**验收条件：**
- [x] AC-01：Config 矩阵生效：消费字段见 Spec；TLS/Username/Password/DialOptions/AutoSyncInterval 等非零字段在 New 返回具名 unsupported 错误，有拒绝测试
- [x] AC-02：New 5s 有界发现绑定非零 cluster_id，失败不返回半构造 Client；cfg.Context 零值等价 Background
- [x] AC-03：S4 两阶段落地，本地参数检查先于数据 RPC；旧 NormalizeRange/NormalizeTxn 删除，调用方迁移
- [x] AC-04：Get/Txn.Commit 经路由缓存与 leader 预算内等待完成调用；读共 3 次尝试 50ms 退避；写发出后 transport 失败/OutcomeUnknown 不重放，无 gRPC/interceptor 隐式重试
- [x] AC-05：cluster 不匹配返回 `rpctypes.ErrClusterIDMismatch` 并持续失败；Close 幂等取消等待并释放连接；Ctx 在关闭后结束
- [x] AC-06：docs/client.md 调用面/Endpoints/生命周期按真实实现更新

**验证：** 见 Contract TASK-006。
**依赖项：** TASK-001
**Task Contract：** `.agents/docs/stages/012-scheduler-integration/task-contract/TASK-006.md`
**可能涉及的文件：** `client/go/client/v3/`、`client/go/internal/compat/`、`client/go/client/v3/kubernetes/client.go`、`docs/client.md`
**估算范围：** 大（6-8 文件）

## TASK-007：冷启动入口 devstart 与集成测试迁移

**描述：** 新增 client/go/cmd/devstart 冷启动入口（临时目录、生成 cluster_id、子进程工作目录下按固定相对路径写双方配置、spawn、readiness 绑定子进程、退出总清理）；server/tests/server.rs 迁移到真实 Scheduler 与动态 ID，形状拒绝场景按新校验职责重写。

**验收条件：**
- [x] AC-01：devstart 完整生命周期：隔离临时目录、非零 cluster_id 写入 scheduler 配置、子进程 cwd 下固定相对配置路径、先 Scheduler 后 Server、GetMembers readiness（cluster_id 匹配且子进程存活）、SIGINT/子进程失败时终止双方并等待后清理目录
- [x] AC-02：Scheduler 端口被旧实例占用且可响应时，devstart 不启动 Server，终止子进程并清理（对应 Spec AC-13）
- [x] AC-03：~~scheduler --config~~（已删除：与 server 一致不新增 CLI，配置经子进程工作目录提供）
- [x] AC-04：server/tests/server.rs 迁移到进程内真实 Scheduler 与 Bootstrap/路由动态 ID，硬编码身份字面量清零；test_server_shape_rejections 按新职责重写（保留 wire 拒绝断言、移除业务形状断言、补 UnrepresentableRange 用例）；端口 0、独立外部端口、https 拒绝用例就位

**验证：** 见 Contract TASK-007。
**依赖项：** TASK-004、TASK-005
**Task Contract：** `.agents/docs/stages/012-scheduler-integration/task-contract/TASK-007.md`
**可能涉及的文件：** `client/go/cmd/devstart/`（拟新增）、`server/tests/server.rs`
**估算范围：** 小（2 文件）

## TASK-008：端到端验收与证据入档（主模型）

**描述：** 主模型以 devstart 整套冷启动执行 Spec AC-01～AC-13 真实验收，运行 cargo fmt/test/clippy 与 go test（含 race）验证批，reviewer 对抗审查实现，证据写入 STAGE。

**验收条件：**
- [x] AC-01：Spec AC-01～AC-13 逐项有本次运行证据
- [x] AC-02：`cargo fmt --all -- --check`、`cargo test --workspace`、`cargo clippy --workspace --all-targets -- -D warnings` 通过
- [x] AC-03：`go test ./...` 与相关包 `-race` 通过；gofmt 仅修改文件
- [x] AC-04：STAGE 验证结果与差异表收口，链接与索引检查本次通过

**验证：** 主模型直接执行并记录命令与输出。
**依赖项：** TASK-005、TASK-006、TASK-007
**可能涉及的文件：** `.agents/docs/stages/012-scheduler-integration/STAGE.md`
**估算范围：** 小（验收执行）
