# 请求生命周期：从 gRPC 到 MVCC

**最后核实**：2026-10-22

## 启动装配顺序

端点绑定、控制面发现、复制入站与业务就绪由`Server::run`统一编排。配置在入口解析一次；`Server::bind`只校验网络并保留client/peer双socket，`bootstrap::assemble`发现拓扑并构造资源与启动计划，`NodeStorage::start`是Peer集合唯一启动入口。

```mermaid
flowchart TD
    Config["解析共享配置"] --> Bind["Server::bind：client / peer socket 先 bind，无控制面副作用"]
    Bind --> Run["Server::run 取得装配所有权"]
    Run --> Discover["GetMembers / 分配Store身份 / PutStore真实地址"]
    Discover --> Role{"节点角色"}
    Role -->|bootstrap| Stores["有界等待完整Store集合 / 分配Region与全部peer"]
    Stores --> Bootstrap["Bootstrap或采纳匹配的已有记录"]
    Role -->|join| Lookup["查询Region / 找到本地peer / 解析完整地址映射"]
    Bootstrap --> Resources["冻结StoreMeta与Config / 准备目录与共享存储 / 构造NodeStorage"]
    Lookup --> Resources
    Resources --> Plan["读取region_has_state / 构造BTreeMap启动计划"]
    Plan --> PeerListen["peer listen并启动受监督入站服务"]
    PeerListen --> Stage["构造全部RaftGroup与Peer / Router.stage发布ready=false复制视图"]
    Stage --> Start["按Region顺序Peer.start(mode, deadline) / 每组独立绝对期限"]
    Start --> Register["实际完整membership核对 / Router.register发布业务ready"]
    Register --> Heartbeats["启动心跳 / 分层client门禁"]
    Heartbeats --> Client["client listen / 原生Kv服务"]
```

Router是唯一Peer注册表：stage后的Peer可经NodeStorage复制入口处理vote/append/install_snapshot，业务txn/range要求ready且请求epoch与不可变描述严格相等；未知入站Region不会创建新组。目录、DB、NodeStorage与启动计划先于peer listen准备，peer listener先于组启动。

控制面发现使用有界预算。超时发号可以留下空洞；PutStore/Bootstrap重试复用同一完整请求，不重新发号覆盖已提交记录。AlreadyBootstrapped经既有Region与Store图校验后采纳；不匹配返回具名失败。描述在共享前完整建立，包含真实peer到Store/peer地址的映射。启动计划在共享存储移入NodeStorage前构造：`config.cluster.bootstrap && !region_has_state(region_id)`选择Initialize，否则选择Join；查询失败保留来源进入启动错误。

NodeStorage.start先校验计划恰好覆盖全部描述Region，再全部stage，随后按Region顺序逐组start/register；每组使用独立的`region_start_timeout_ms`绝对期限。任一失败立即返回类型化错误，已创建组留在Router复制视图中，由`Server::run`统一执行`NodeStorage.stop`收尾；已发生的元数据提交与初始化不回滚，请求取消也不等于已排空所有OpenRaft内部worker。

失败路径先停止client与心跳，再执行`NodeStorage.stop`（close→关闭TaskSet外部生产者→逐组stop→稳定归零），随后关闭并等待peer listener，最后`finish_stop`清空登记；已接受连接的IO随关闭/取消实际释放，半握手不会使组启动期限再次无界等待。内部装配不变量与运行错误的裁定见[系统不变量](invariants.md)及[错误合同](../conventions/error-handling.md)。

## 心跳与监督

Peer从RaftGroup metrics窄能力采集完整成员、leader/Store、复制目标进度，从AppliedView读取业务水位F；node汇集协议无关快照，server再转换为控制面DTO。进度排除leader自身，业务水位不使用Raft日志index替代。StoreHeartbeat继续由Server提供节点容量类输入。

RegionHeartbeat仅由当前leader发送。建流后与发送前重新采集角色；建流和等待ACK都受角色guard保护，固定角色tick独立于报告周期。正常角色/term变化触发首报；失势取消旧等待、丢弃旧流并进入follower门禁，不计为网络失败。

StoreHeartbeat每轮在网络等待前调用`NodeStorage::check_raft_groups`：健康运行组返回None，可观察fatal保真进入运行失败；该检查不依赖leader、ACK或业务请求。两条心跳流都消费并校验响应：公共信封检查cluster与错误，Region ACK检查对应Region，Store ACK检查节点状态与时间表示性。建立/交换均有ACK期限；运行断流按既定退避和连续失败边界终止节点。重试行动由[错误合同](../conventions/error-handling.md)维护。

leader在首个有效Region ACK后开放client监听；成员已收敛的follower直接开放，初始leader在ACK前失势也走该路径。角色guard与门禁不会等待旧ACK永久阻塞。

Server::run同时监督KV服务、心跳任务、peer服务与TaskSet完成流：数据任务panic在观察处恢复unwind，非预期取消进入RunError，意外peer/心跳退出进入统一收尾。正常退出先停止client与心跳，再执行NodeStorage.stop，随后关闭并等待peer listener，最后finish_stop；组内worker与DB的生命周期边界见[固定库结论](../domain/openraft.md#k10shutdown-不等于全任务排空或状态机-worker-join)。

## Scheduler 独立启动与请求流

Scheduler先bind、打开元数据，再listen；Store经`Server::bind`先保留client/peer双socket，run内完成发现、装配、peer listener与全部组stage，复制入站在成形前可用，业务client按角色门禁最后开放。两类Store端点不能共用同一个“先ACK再listen”顺序。

```text
scheduler main：Config::load → start(config)
→ reserve(listen_address)：按地址族 TcpSocket::new_v4/new_v6 + SO_REUSEADDR + bind，读取实际地址
  （bind 失败不创建 data_dir/DB；端口 0 取实际端口）
→ Metadata::open(&config, Arc<FatalState>)（返回 Metadata、Allocator 持久状态与 TSO 记录三元组；
   首次打开原子写 cluster+allocator+初始 TSO 上界 1；重开全量校验）
→ Allocator::new(metadata, persisted) → TsoAllocator::new(metadata, tso_record) → Scheduler::new
→ 返回 Server{socket, local_addr, scheduler, fatal}    未 listen，connect 被拒
→ serve：socket.listen(1024)（失败 → ServeError::Listen）→ 注册 kubemeta.scheduler.SchedulerServer
   shutdown = 外部信号（main 为 ctrl_c）或 fatal watch 任一触发；触发后经终止信号通知全部长流
   收束后：FatalState 有首错 → Fatal；tonic 返回错误 → Serve；两者皆无 → Ok(())
```

请求路径：unary 入口先 `ensure_serving`（poisoned → `tonic::Status::unavailable`）；GetMembers 只豁免 header/cluster 校验，不豁免 fatal 门禁。decode（含 cluster_id 比对与字段校验，bootstrap 拓扑规则由 topology 层统一裁定）后经 Metadata/Allocator 执行；业务错误一律编码进 `ResponseHeader.error` 信封、gRPC OK。RegionHeartbeat 每条流一个任务、mpsc 容量 1、逐输入同序响应；终止信号（正常关闭或 fatal）、输入关闭/错误、输出关闭均终止流且无永久任务。Tso 双向流同样逐请求同序响应：peek 要求 count=0、分配要求非零 count、min_revision 非负，模式非法走 InvalidRequest 信封不改状态、流继续；发号计算溢出 panic 经流任务监督上报 fatal；流任务的 panic 由独立监督任务经 `Metadata::report_tso_task_failure` 上报，不依赖等待方存活。硬状态写入（含 TSO 上界扩窗）先同步落盘（共享 Db `meta` CF）再在 published 写锁内一次发布；软状态重启清空。Bootstrap 提交后 GetRegion/ScanRegions 即可返回该 Region 的路由，但 leader 要等 Store 首次 RegionHeartbeat 上报并校验通过后才出现；此前返回的路由无 leader，Go Client 在预算内等待。

## Go Client 发现与请求路径

客户端以Endpoints作为Scheduler引导地址，有界发现并绑定集群身份；失败关闭部分连接。普通请求先正规化业务参数，再发现完整覆盖目标范围的Region，最后绑定真实身份发往Store。

- 阶段一（不依赖身份）：参数与形状正规化，产出路由 key 与完整有限范围；
- 路由：按 key 查本地路由缓存，缺失或过期时经 Scheduler 查询刷新；leader 缺失在预算内等待，完整范围必须由同一 Region 覆盖；
- 阶段二：把真实 `RequestHeader{cluster_id}` 与 `RegionContext{region_id, epoch}` 绑定到原生请求，经 Store 的 `client_url` 发起数据 RPC（连接按身份/URL 复用，刷新不能使旧结果覆盖新状态）。

失败RPC收到NotLeader时，已知Store hint直接用于下一次路由；无hint时重新发现。两条路径都只在该RPC使用的cache实例仍为当前项时修改，hint更新轮换实例但不占用metadata刷新序号，使已在途的新metadata仍能覆盖旧结果。旧RPC迟到的hint或失效动作不能清掉新route。

刷新与重试共用原调用/关闭context、次数和退避预算。已发出的未知写不会因重路由重放；确定性与行动由[错误合同](../conventions/error-handling.md)裁定。响应集群身份不匹配使该Client永久失败，不能透明绑定新会话；Close取消在途等待并释放连接。

## 请求头与路由前提

数据面请求必需原生 `RequestHeader{cluster_id}` 与 `RegionContext{region_id, epoch}`。service 的 `command_meta` 依次验证：header 存在且 cluster_id 与共享 `StoreMeta` 严格相等（不符 → `InvalidRequest.cluster_id_mismatch`，永久拒绝）、context 与 epoch 存在、wire 必需字段与 oneof 变体完整（含 kind/condition/mutation/failure 存在性、未知 enum、区间 `end <= start`）与数值可表示性转换（失败 → `InvalidRequest`）；业务形状矩阵由 Client 独占，服务端不重复校验，转换层无法把 wire 请求正规化为单资源视图时以 `UnrepresentableRange` 领域错误拒绝（见 [API 子集](api-subset.md)）。Router 精确匹配 region_id：未注册/0 → `RegionNotFound`；命中后请求 epoch 与不可变描述（Scheduler 装配固定 `(1,1)`）严格相等，不等 → `EpochMismatch`（不缓存、不回写描述）。不存在 `0` 号默认 Region。已解析 Peer 再核对 route.region_id 与自身一致（不一致 → `RegionMismatch`），随后在 admission 前执行范围门禁（见写/读路径）；本轮 /registry/ 范围包含健康检查 key /registry/health，不包含 compact_rev_key。

## 写路径（Txn）

```text
gRPC task
└─ service::compare_and_mutate        wire 解码与领域转换（业务形状矩阵归 Client）；身份逐请求取共享 StoreMeta
   └─ NodeStorage::txn
      └─ Router::txn               resolve（读锁内精确查找 region_id + epoch 严格相等）→ clone Peer，
                                  锁外由私有 command_timeout() 即时换算 deadline（不缓存配置）
         └─ Peer::txn(meta, deadline, TxnCommand)
            ├─ 核对 route.region_id == self.region_id                 不一致 → RegionMismatch
            ├─ ensure_point_in_region(command.key)   越界 → KeyOutOfRegion（admission 前拒绝，不占 permit）
            ├─ permits.acquire_owned（select! 与 sleep_until(deadline) 竞争）   超时 → NotAdmitted（未入队）
            ├─ 入同 Region 共享写队列（PeerExecution）：批次只为当前已等待写取号，
            │   下界 = max(各成员已观察 F, 当前视图 F)；按 TSO 返回区间固定槽位、次序 admission
            │   TSO 失败/超时（admission 前）→ NotAdmitted；诊断入 Unavailable
            ├─ client_write_ff(RaftCommand::Txn{revision, command})   失败/超时 → NotAdmitted（未入队）
            └─ admission 成功 → permit+receiver 立即移入 TaskSet 子任务（中间不得有任何 await）
               └─ 请求任务等待转交结果：
                   超时 / 结果丢失          → OutcomeUnknown{Timeout|ReplyLost}（不可区分已提交与否）
                   ForwardToLeader           → NotLeader（该提案确定未提交，保留可得leader身份）
                   其他确定拒绝               → NotAdmitted
                   Ok(Ok(Txn))               → TxnOutcome（RaftOutcome::Txn 解包）
                   Ok(Ok(RevisionReject))    → 仅此回执允许换号重提：首次外至多 3 次，同一逻辑请求
                                              持原 permit、共享原 deadline 重新入队；耗尽/取消/过期 → NotAdmitted
                   Ok(Ok(Advance/None))      → 控制日志结果，不作为 Txn 回执
```

- admission 成功后到`TaskSet::spawn`之间不得插入任何await（取消窗口内receiver已存在而permit仍归请求任务，任何await点的取消都会破坏有界性）。
- 完成任务持有 permit 直至回执终结并交付结果；openraft 异常不 resolve 则 permit 不释放（fail-stop）。替换提案不重新申请自己仍持有的 permit。
- deadline 只约束等待段（permit/取号/admission/回执共享同一次绝对期限），不约束同步执行段。各等待段使用 `select! { biased; ... }`，结果分支在定时器分支之前；同次轮询结果已就绪时优先处理结果，deadline 不是同步执行的硬截止时间。前次尝试已确定拒绝、正在等待下一轮号码时，结果分类仍是确定未生效（NotAdmitted 语义），不误报未知。

## 读路径（Range）

```text
service::range → NodeStorage::range → Router::range → Peer::range
└─ 核对 region_id → ensure_range_in_region(command.range().full())   越界 → KeyOutOfRegion
└─ 入同 Region 共享读批（PeerExecution）：peek 发出前冻结批次（后到读进新批），
   批次下界 = max(各成员已观察 F, 当前视图 F)；新鲜 peek 返回 C
└─ 目标判定：latest(0) → 目标 C；正数 R：R ≤ C → 目标 R，R > C → FutureRevision；负数 → 原生空读
└─ 加载完整 AppliedView：F ≥ 目标 → 直接扫描；F 不足 → 提交 Advance(目标) 覆盖整批，
   回执后重载视图并核验完整 LogId 与 F 达标（承诺缺失 → fail-fast）→ 扫描
└─ 扫描（显式目标过滤，响应头 revision = C）→ permit 归还（持到屏障真实终结并覆盖扫描全程）
```

范围门禁消费已正规化的Command，要求点或完整有限区间落在本Region；拒绝不裁剪、不跨组转发、不占permit。Advance屏障的ForwardToLeader返回NotLeader，其余等待/屏障不可用保持ReadUnavailable；FutureRevision在屏障之前判定。调用方超时/取消只停止等待，容量持到屏障实际终结；同批其它有效成员继续，已发出peek不复用给后到读。取消不回滚已提交Advance。

扫描只使用同一完整AppliedView的MVCC与F，历史/分页固定目标不随后续响应头漂移。revision由全局TSO发号，Region视图与水位按组独立；完整LogId核验保证屏障结果与发布点同源。

## apply 行为表（raft/state_machine.rs）

| EntryPayload | MVCC | applied/membership/watermark | 结果 |
|---|---|---|---|
| Blank | 不动 | applied 前进 | `RaftOutcome::None` |
| Membership(m) | 不动 | membership 更新；applied 前进 | `RaftOutcome::None` |
| Normal(RaftCommand::Txn{revision}) | r>F：`apply_txn` 消费显式 r（空操作不建版本）；term 由 raft 层补填 | applied 前进；F=r | `RaftOutcome::Txn(outcome)` |
| Normal(RaftCommand::Txn{revision}) | r≤F：不求值 compare、不改 MVCC | applied 前进；F 不变 | `RaftOutcome::RevisionReject{watermark}` |
| Normal(RaftCommand::Advance{revision}) | 不动 | applied 前进；F=max(F,T) | `RaftOutcome::Advance{watermark}` |

Normal 臂类型穷尽，无非法变体分支。raft 层在批次末无条件经 ArcSwap 发布包含 MVCC 视图、last-applied、membership 与 watermark 的完整 `AppliedView`，发布先于 apply 返回；MVCC 自身不负责发布、不发号。revision 由 Scheduler TSO 全局发号、可以稀疏；有效命令（含空操作）以携带的 r 推进 F。

## 逻辑快照与运行中追赶

状态机在串行应用边界捕获同一点的opaque MVCC view、F、完整应用点与成员。独立builder物化全部历史版本（含墓碑），以标准逻辑payload流式编码到临时文件，完成文件同步、rename与目录同步后采纳为current；旧builder不覆盖更先进current。

current元数据与打开的读取句柄必须属于同一版本，旧路径清理与并发传输不能使合法读取失去文件。临时路径guard跨阻塞编解码等待保留，失败或取消释放临时文件；正式current读取句柄关闭不删除文件。

日志策略由OpenRaft触发构建与既有LogStore purge。落后learner不能从已purge日志补齐时，默认SnapshotTransport从current句柄分块发送；复制入站通过已登记组接收，offset/done/snapshot_id边界由库处理。收到完整数据后执行解码/既定校验、内存重建、文件持久化，再一次替换并发布完整业务视图；SnapshotMeta独占应用点与成员，payload保存逻辑版本。

安装成功后以同一应用/成员基线继续append。错误路径保留原发布视图与current，临时状态不作为业务结果暴露；运行中追赶与同一Store保留目录后的进程重启恢复共用快照/日志事实，但由不同生命周期入口触发。


## 响应头组装

成功路径经 `response_header` + `result_meta` 同次组装：`execution` 字段携带 `ResultMeta`（store_id、region_id、revision、raft_term；无 member_id，Go 兼容侧才把 store_id 映射为 MemberId）。失败路径 `ResponseHeader.error` 携带类型化信封（requested/actual、revision、cause、可得诊断），不含 execution/result，gRPC 仍返回 OK；只有 transport/codec 失败才返回 `tonic::Status`。没有成功结果不构造成功响应。

## 失败与退出语义

启动与运行失败保留实际来源并进入`RunError`，不变量破坏按系统边界fail-fast。AlreadyBootstrapped走匹配采纳或具名拒绝，不作无条件panic。任一Region启动失败后，run对已接管NodeStorage执行统一stop并等待peer listener退出；已提交的元数据、目录和初始化不回滚，也不把取消当作所有库worker已结束。

run监督client、心跳、peer listener与TaskSet完成流，意外失败与panic进入同一收尾路径；正常关闭先停止client与心跳，再NodeStorage.stop，随后关闭/等待peer listener并finish_stop。库内worker与DB句柄遵循固定版本生命周期；Store保留用户业务目录，同一目录的重启恢复依赖持久Raft状态与快照，节点重入和滚动升级不在能力范围。

## 关键配置

Config在进程入口解析一次后由共享上下文消费；组件不重新解析或缓存项目子配置。Raft将只读RaftConfig映射到框架配置，运行deadline与Semaphore属于组件运行状态。网络配置区分client/peer监听与独立通告地址，`Server::bind`校验并保留端点，通告地址在装配时按实际端口换算；schema保持严格未知字段。字段与默认值见源码，部署前提由[系统不变量](invariants.md)维护。
