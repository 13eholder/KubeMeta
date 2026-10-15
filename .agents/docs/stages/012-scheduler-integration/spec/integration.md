# Spec：整套冷启动的 Server/Client 接入

**日期**：2026-10-16
**修订**：3
**状态**：已批准（修订3 全部内容经用户确认，含两项注释规则新增）；代码任务分派待用户明确指令。
**依据**：[ADR-052](../docs/adr/ADR-052-cold-start-scheduler-integration.md)。

## 目标与范围

在现有原生 proto 上实现单 Store、单 voter、有限固定 Region 的真实 Go Client → Scheduler → Rust Store Range/CAS。整套部署每次创建新集群会话与专用干净目录。peer_url 仅登记不使用；TSO、Watch、Compact、Lease、Status、Split、补副本、跨进程续跑均保持在本轮范围外。

## 技术与代码约定

沿用 Cargo workspace、Rust edition 2024、OpenRaft 0.9.25、Tokio/tonic、共享 RocksDB，以及 client/go 的 Go 1.25 与现有 gRPC 依赖。生成协议不变。代码不新增注释，迁移代码保留原注释。用户已批准的一次性例外（2026-10-16）：仅被本轮真实实现直接作废的注释允许删除或改写为真实行为——client/go 中声称 New/Close/Get/Txn.Commit/连接 runtime 不存在、调用即 panic 的注释，以及 Config 结构体与字段上"只是声明、无 runtime"的注释；server/src/bootstrap.rs::start 的生产固定 Region 1、bind_client_listener 的 bind 同时 listen、server/src/server.rs::Server::new 的接收已监听 listener 等被动态 ID 与两阶段 socket 作废的 Rust 注释。随被删除函数/分支一并移除的注释属于代码删除本身，不算改写（用户已批准，2026-10-16）。例外增补（用户已批准，2026-10-16）：client/go/internal/compat/errors.go 中声称"本轮没有执行器消费"的注释，随真实执行器落地作废。例外增补（用户已批准，2026-10-16）：client/go/internal/compat/normalize.go 包注释中声称"本轮没有执行器"的表述，随真实执行器落地作废，改写为真实行为。其余迁移注释原样保留。不引入 mock Scheduler 或无效成功路径。Rust 单元测试沿用 tests/unit 镜像布局；现有纯适配测试继续保留行为覆盖，失效的参数归属测试移除而非重新固定。

## 运行边界

- 统一入口创建只属于本次部署的临时目录、Scheduler/Server 配置与新非零 cluster_id，先启动 Scheduler，再启动 Server；收到退出/子进程失败后终止并等待双方，再清理自身目录。独立库入口不删除任意调用者路径。入口不新增命令行接口：为每个子进程设置独立工作目录，在其下按既有固定相对路径（server/config/config.toml、scheduler/config/config.toml）写入本次配置；默认端口 2380/2379/2381，占用即报错退出。readiness probe 绑定本次子进程：probe 期间监听 Scheduler 子进程退出，GetMembers 返回的 cluster_id 必须等于本次入口生成并写入配置的值，任一不符立即终止已启动子进程并清理目录。
- Server 若发现已有 Bootstrap，视为违反不变量并立刻 panic!。
- 保留真实 Scheduler/RocksDB 实现。每次统一入口启动都从空元数据与空 Store 开始，不实现 identity/pending/cross-process resume。

## Server 合同与 ownership

- config 只解析：NetworkConfig 增 peer_url；删除 NodeConfig.cluster_id/member_id；新增 SchedulerConfig.endpoint。Config::new 目标签名为 `(client_listen_address: SocketAddr, client_url: String, peer_url: String, scheduler_endpoint: String, data_dir: PathBuf, snap_dir: PathBuf) -> Self`。client_listen_address 支持端口 0：bind 后仅当 advertise client_url 自身端口也是 0 时，以实际绑定端口替换（保留配置 host/scheme），否则保持独立通告值；peer_url 不监听，端口 0 在 server::start 以具名网络配置错误拒绝；本轮无 TLS listener，scheduler_endpoint/client_url 只接受 http scheme，https 以同类配置错误拒绝；含端口 0、独立外部端口与 https 拒绝测试。
- 拟新增 scheduler 顶层模块负责 tonic 客户端、类型化远端失败、同进程请求重试与心跳 RPC；它定义协议无关的心跳输入 DTO，只依赖 proto/tonic 与自有类型，不依赖 node/peer/raft；Server 采集 HeartbeatSnapshot 并显式转换为该 DTO。bootstrap 拥有发现/分配/注册/Bootstrap 和 Node 装配顺序；server 拥有后台心跳与 gRPC 生命周期。允许 bootstrap/server 依赖 scheduler；node/peer/raft 不反向依赖网络客户端。
- RegionMeta 增 peer_id；interval 目标签名 `(start: Bytes, end: Bytes, peer_id: u64) -> Self`。NodeStorage::create_peer 读取该 peer_id；create_raft 第一个参数语义改 peer_id；Peer::start 用真实 peer_id 初始化单 voter。元数据归属不一致 fail-fast。
- 先 bind client socket（不 listen，端口冲突先于 Scheduler 副作用暴露），随后 GetMembers → AllocId(1) → PutStore → AllocId(2) → Bootstrap；同一完整 Bootstrap 丢响应可重试，共 3 次尝试。控制面启动共享统一总预算 10 秒、单次 RPC deadline 2 秒；可重试结果为连接拒绝、Unavailable、等待响应超时/DeadlineExceeded、响应前 transport EOF/reset（均按结果未知处理），50ms 起步退避；GetMembers 与 AllocId 的超时重试按新申请处理（允许 ID 跳号），PutStore 与 Bootstrap 必须复用同一完整请求与已保存的三类 ID，不重新 AllocId，Bootstrap 共 3 次尝试且全部尝试在预算内。冷启动入口先以真实 GetMembers 建立 Scheduler readiness barrier，再启动 Server。Region 使用 Scheduler 分配 ID，固定范围和 epoch。构造共享 StoreMeta 前完成完整描述，不变共享后不可变与 start 后登记原则。生产不保留 standalone 固定 Region 装配路径。
- server::start 的 BootstrapError 扩展 Scheduler 类变体：发现、发号、注册、Bootstrap 请求失败与响应协议错误，均保留 operation 与 source；仅旧 Bootstrap 冲突属不变量违反，走 panic!，不产生错误变体。
- Peer 保存 peer_id（OpenRaft NodeId）；构造、start 成功与 Router 登记前断言 RegionMeta.peer_id == Peer.peer_id == raft metrics id，心跳 leader 取自同一身份快照；错配 fail-fast，并有故意错配的 fail-fast 测试。
- create/start/add 完成后从真实 Peer 状态产生首次 RegionHeartbeat 并等待成功 ACK，收到 ACK 后才 listen 并对外服务 KV；Store/Region 心跳间隔默认 10/60 秒（参考 TiKV），配置字段为 scheduler.store_heartbeat_interval_ms / scheduler.region_heartbeat_interval_ms，Config::new 六参数不变，with_heartbeat_intervals 覆盖入口供测试与部署使用；两条流均消费响应：每次 StoreHeartbeat 与每个 RegionHeartbeat 输入设 5 秒 ACK deadline，超时取消并重建流、计入连续失败；ACK 校验分公共信封（header 存在、cluster 匹配、无业务错误）与 RPC 专属（RegionHeartbeat 校验 region_id 匹配；StoreHeartbeat 校验 store_state=UP 且时间字段可表示），通过才清零失败计数或开放 listener。心跳状态经 node 根导出的只读 HeartbeatSnapshot（region/peer 身份、epoch、leader/term、applied watermark、last-log）原子汇集，Server 采集并显式转换为 scheduler 模块的输入 DTO，scheduler 模块仅做网络编码；StoreHeartbeat 数据不穿透 Peer/Raft 内部。断流以固定 1 秒退避重连，连续失败 5 次即 panic!；Server 持有两个心跳任务的 JoinSet，serve 同时 select gRPC、外部 shutdown 与任务完成，观测到心跳 panic 后 resume_unwind；正常关闭先取消、再 await 两个循环，最后释放 Scheduler 连接与 Node 资源，不泄漏无界队列。独立 Peer URL 不监听。

## Client 合同与 ownership

- client/v3 拥有连接、集群绑定、路由缓存、有限重试和生命周期；internal/compat 继续独占纯参数正规化、结果解码与错误分类，禁止反向依赖 facade。
- New 同步发现，默认发现期限 5 秒；使用 cfg.Context 和 DialTimeout 的更早期限，失败关闭部分连接。cfg.Context 零值等价 context.Background()。Config 字段支持矩阵：本轮消费 Endpoints、DialTimeout、Context、MaxUnaryRetries、BackoffWaitBetween、Logger、LogConfig；其余字段（AutoSyncInterval、DialKeepAliveTime、DialKeepAliveTimeout、MaxCallSendMsgSize、MaxCallRecvMsgSize、TLS、Username、Password、RejectOldCluster、DialOptions、PermitWithoutStream、BackoffJitterFraction）非零/非空时 New 返回具名 unsupported 配置错误，不静默忽略，调用方 interceptor 不能隐式重放写；含 TLS/认证配置拒绝测试。Endpoints() 返回 Scheduler 引导地址副本。Close 幂等且取消后台/在途等待；Ctx 在关闭后结束。
- Get 与 Txn.Commit 走 compat 两阶段接口：阶段一不依赖身份的参数正规化，返回路由 key 与完整有限范围；经 Scheduler 发现路由后，阶段二把真实 header/RegionContext 绑定到原生请求。不使用默认 region/epoch；完整范围须由同一 Region 覆盖；leader 缺失预算内等待。Store 连接按身份/URL 复用；刷新不能使旧结果覆盖新状态。
- 每次调用原 context 与客户端关闭 context 合并。尝试上限为 1+MaxUnaryRetries，零值使用 3 次总尝试；默认退避 50ms，有界等待可取消。读 transport/暂时拒绝可重试；写 transport 失败后保守返回，不能以 gRPC 默认重试或 interceptor 隐式重放。
- 原生响应 header、cluster、必需 result/execution 校验沿用 compat；cluster 与绑定值不匹配时返回 compat 既有 canonical sentinel `rpctypes.ErrClusterIDMismatch`（不新增第二套错误类型），后续调用持续失败，不自动重新绑定，调用方须新建 Client。业务失败输出兼容错误。
- 未进入本轮的公开接口继续显式 panic/unavailable；删除被 Get/Txn 真实实现替代的 unavailableKV 死实现，不建立第二套执行器。

## 参数迁移与执行门禁

Client 在发出数据 RPC 前拒绝空 key、负 revision/limit/compare、不支持参数、跨资源范围、无界范围和不在四模板内的 Txn。资源范围算法与既有 Rust 资源根、prefix-end、分页续点和 namespace 子范围一致。

Rust 删除重复的空 key/负值/业务支持矩阵判断；保留必需 oneof 解码、数值到 usize 的可表示性和 MVCC resource-local 视图转换。「不能正规化为单资源视图」是 Server 保留的类型化领域拒绝（UnrepresentableRange）：wire 完整且整体落在 Region 范围内的跨资源区间不假定可执行，并保留直接原生请求的回归用例。数据面执行时继续校验 cluster/region/epoch/范围，继续 apply-time CAS compare、FutureRevision、admission、线性读屏障与 fail-fast 不变量。

## 测试迁移

现有 server/tests/server.rs 外部集成测试（硬编码 cluster_id=1、region_id=1，仅能用公开 Config::new/start）随 standalone 删除迁移到真实 Scheduler：经 Bootstrap/路由取得动态 ID 并更新全部请求头与断言。固定元数据显式装配仅保留在 crate 内单元测试，不为此保留生产 shim。

## 权威文档迁移（实施首个任务）

以下活文档迁移是实施的首个任务，先于任何代码改动完成，并作为后续代码任务的门禁：

- architecture/invariants.md：删除 standalone 受信形态，生产仅 Scheduler 装配；旧 Bootstrap 冲突为违反不变量 panic!；两阶段启动（先 bind 不 listen、首次 RegionHeartbeat ACK 后 listen）；心跳断流重连上限 panic!；peer_id 三方一致性门禁。
- architecture/module-boundaries.md：bootstrap 不再持有已监听 listener；允许 bootstrap/server 依赖 scheduler 模块；node/peer/raft 不反向依赖网络客户端；node 根导出协议无关只读 HeartbeatSnapshot，server 经该出口采集心跳状态，禁止穿透 Peer/Raft 内部；scheduler 模块只依赖 proto/tonic 与自有 DTO，不依赖 node/peer/raft，Server 负责 HeartbeatSnapshot → DTO 显式转换。
- architecture/request-flow.md：启动与请求路径按两阶段启动与 Scheduler 发现更新。
- architecture/api-subset.md：Client 负责业务形状矩阵；Server 仅拒绝缺失 wire 字段、数值不可表示与 UnrepresentableRange，删除 Service 在路由前完成业务形状校验的现行表述。
- architecture/overview.md：按需同步装配形态描述。

docs/client.md 不属于首任务门禁：其内容与 Client 代码同步更新，归 Client 任务的交付。

## 验收标准

- AC-01：统一冷启动建立真实 Scheduler 与 Store，重复整套启动得到新会话，旧业务数据不可见。
- AC-02：分配的三类 ID 在 Router、实际 Raft NodeId、心跳 leader 与执行响应中一致，region_id 不固定为 1。
- AC-03：Go New 经 Scheduler 绑定集群，Get/Txn 经真实 Store 返回兼容结果；CAS 创建/更新/删除/失败回读语义正确。
- AC-04：资源根/namespace/分页范围与固定 revision 读取正确；非法形状由 Client 拒绝。
- AC-05：服务端仍拒绝错误 cluster/region/epoch 与越界范围，拒绝不产生写副作用。
- AC-06：写未知结果/transport 失败不自动重放；读可取消、重试有界；Close 幂等并取消等待和释放连接；含自定义重试 interceptor 的非空 DialOptions 在 New 被拒绝。
- AC-07：首心跳填充路由；心跳双向响应被消费，关闭无遗留业务循环。
- AC-08：Bootstrap 首次提交成功但响应丢失时，以逐字段相同的请求与相同三类 ID 重试，Scheduler 仅存在一条 Bootstrap 硬记录（真实 Scheduler + 一次性丢响应代理验证）。
- AC-09：Server 发现已有 Bootstrap 立刻 panic!。
- AC-10：首次 RegionHeartbeat ACK 前 client 端口未 listen（连接拒绝），ACK 后可服务。
- AC-11：心跳连续 5 次断流后 Server 进程终止。
- AC-12：整套重启后旧 Client 调用持续返回显式 cluster 不匹配错误，不自动重绑定。
- AC-13：Scheduler 端口被旧实例占用且仍可响应时，入口不误启动 Server（readiness 校验 cluster_id 与子进程存活），并清理本次目录。

## 验证命令与证据

仓库根执行 `cargo fmt --all -- --check`、`cargo test --workspace`、`cargo clippy --workspace --all-targets -- -D warnings`；client/go 执行 `gofmt`（仅修改文件）、`go test ./...` 与必要的 `go test -race ./client/v3/... ./internal/compat/...`。实际启动冷部署入口，通过 Go 门面执行创建/读取/分页/CAS失败回读/删除/Close，并结束后再启动一次验证空 keyspace。运行证据由主模型记录；实现子任务不并发构建或测试。

## 待解决问题

无。修订2 全部内容与修订3 新增的两项注释规则（删除即带走原则、errors.go 注释例外增补）已于 2026-10-16 由用户确认。Plan 与七份 Contract 以修订3 为输入版本。
