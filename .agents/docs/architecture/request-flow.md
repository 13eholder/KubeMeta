# 请求生命周期：从 gRPC 到 MVCC

**最后核实**：2026-10-31

## 启动装配顺序

配置只解析一次；Server唯一拥有双bind、启动与停止监督，bootstrap负责共享存储扫描、控制面发现和资源装配，NodeStorage唯一负责Peer集合启动。

```mermaid
flowchart TD
    Config["解析共享配置"] --> Bind["按本次配置双socket先bind / 取得实际通告地址"]
    Bind --> Run["Server::run从入口监督shutdown"]
    Run --> Load["打开SharedStorage / 扫描本地元数据、Raft及快照库存"]
    Load --> Discover["GetMembers / 复用或分配并同步提交身份 / 登记本次地址"]
    Discover --> Role{"本地是否已有Region记录"}
    Role -->|已有| Restore["复用持久Region描述"]
    Role -->|缺失| Lookup["按部署角色发现 / 首次Bootstrap或匹配采纳既有记录"]
    Lookup --> Persist["新增Region同步提交"]
    Restore --> Resources["冻结上下文 / 复用资源构造NodeStorage"]
    Persist --> Resources
    Resources --> Driver["运行受监督Client driver及Node观察"]
    Driver --> PeerListen["peer listen并启动受监督入站服务"]
    PeerListen --> Stage["构造全部RaftGroup与Peer / stage复制视图"]
    Stage --> Start["依据真实初始化事实首次成形或恢复等待"]
    Start --> Register["完整成员与应用进度通过 / register业务ready"]
    Register --> Gate["readiness身份与最新Active集合一致"]
    Gate --> Client["无await间隙后client listen"]
```

Router是唯一Peer注册表：stage后的Peer可经NodeStorage复制入口处理vote/append/install_snapshot，业务txn/range要求ready且请求epoch与不可变描述严格相等；未知入站Region不会创建新组。共享资源和NodeStorage先于peer listen准备，peer listener先于组启动。

控制面unary和启动查询共享原绝对期限，重试/退避不续期。双socket按本次配置bind，实际地址用于本次Store注册。资源准备一次读取当前本地元数据、Raft组ID和快照库存，后续阶段复用读取结果及资源句柄。

已有身份和Region描述直接复用，cluster身份与当前Scheduler核对；缺Region时按部署角色发现。提交先序和缺身份处理由[系统不变量](invariants.md#持久元数据与启动)维护。元数据存在不代表Raft已经初始化：pristine且有bootstrap权限才执行现有首次成形；已初始化的组恢复快照和日志后等待正常进展。未齐成员、learner/joint或无quorum保留当前状态，沿原期限等待或失败。

NodeStorage.start从不可变描述枚举组，在当前调用帧透传中立revision/地址端口；先构造并stage全部组，再逐组start/register，每组使用独立绝对期限。地址driver先行运行，Pending查询与登记独立于Active。创建工作完成并交给资源owner后才响应取消，部分资源留在Router供统一清理，真实提交和初始化不回滚。

所有失败和正常停止走同一顺序：Node.begin_stop并停止业务接纳与已接受IO → 停止并join本地观察及Client driver，关闭revision/地址receiver、取消在途交换并结清reply → Node.stop先等数据TaskSet归零再停Raft → 等待client transport服务及连接结束 → 关闭并等待peer listener → finish_stop清登记。地址worker主动结束，不等待Raft sender析构；停止期间保持创建future的资源交接和完成Handle单次消费。错误及日志职责见[错误处理约定](../conventions/error-handling.md)，连接完成语义见[tonic连接生命周期](../domain/tonic-server-lifecycle.md)。

项目直接拥有的任务与阻塞工作保持真实完成凭证。固定OpenRaft在new初始读取失败、尚无Raft句柄时，仅由库内部Drop取消tick，公共API不提供该失败路径join凭证；启动错误如实传播，不报告库内tick已退出。成功返回的Raft仍显式shutdown，并按[固定库事实](../domain/openraft.md)核对可观察资源释放；该库边界不能免除项目driver、创建future或TaskSet的结束义务。

两个进程入口将 SIGINT/SIGTERM 转为既有 shutdown future。监听结果由入口保留，先驱动服务收尾、等待服务返回，再消费监听错误；已有运行主故障优先。Server 就绪 channel 关闭时取得受监督 worker 的真实结果，继续统一停止。

## 心跳与监督

Peer从真实Raft metrics、完整AppliedView和静态Region描述产生command领域心跳，Node汇集为完整Pending/Active watch最新值。Active包含全部已登记Region，follower及unknown状态也发布；本地健康检查独立于网络等待，不以日志index替代业务水位F。

Client完整拥有Store/Region心跳、TSO与地址发现worker。Store worker在Pending按周期登记本次Store，Active遇到StoreNotFound在同一交换预算内重登；Region心跳按持久身份校验，不等待全部地址重登。Region通信每流最多一个在途交换，各Region独立计数失败；角色/term/成员身份变化推进观察代际并取消旧交换，普通进度更新只替换后续输入。原报告周期、ACK预算和失败边界保持。

ACK关联Region、本地peer、观察代际和流代际，codec核对响应cluster/Region。readiness携带已消费的观察身份；Server在start完成后核对其与最新Active集合一致，确认当前leader ACK或Active follower才listen。Pending、发送成功、旧ACK和陈旧readiness均不开门；核对到listen无await，保留一次性开门。

revision使用独立有界mpsc/oneshot，不与心跳共FIFO。入队、排队、RPC、重试及reply等待共享原deadline；worker同时观察reply.closed、deadline和stop，取消未完成交换丢整条流，迟到响应不能配给下一请求。receiver关闭结清全部reply，不回退本地号、不重放未知写。

地址查询使用独立有界端口，经Client执行GetStore。Factory内的Network共享成功连接，发现、连接与发送共用原绝对期限；不可达或外层取消只失效实际使用的实例，有效RemoteError保留连接。迟到查询不能覆盖新缓存，迟到失败不能清除新实例；后续Raft尝试重新发现，Network内部不循环重放RPC。

Server监督client、Node观察、Client driver、peer服务与数据TaskSet。真实通信失败与非预期任务退出进入统一停止，不变量panic保持fail-fast；TaskSet完成流只有一个消费者，停止监督消费后才交归零等待。库worker生命周期边界见[固定库结论](../domain/openraft.md#k10shutdown-不等于全任务排空或状态机-worker-join)。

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
   shutdown = 入口信号或 fatal watch 任一触发；触发后经终止信号通知全部长流
   收束后：FatalState 有首错 → Fatal；tonic 返回错误 → Serve；两者皆无 → Ok(())
```

请求路径：unary 入口先 `ensure_serving`（poisoned → `tonic::Status::unavailable`）；GetMembers 只豁免 header/cluster 校验，不豁免 fatal 门禁。decode（含 cluster_id 比对与字段校验，bootstrap 拓扑规则由 topology 层统一裁定）后经 Metadata/Allocator 执行；业务错误一律编码进 `ResponseHeader.error` 信封、gRPC OK。RegionHeartbeat 每条流一个任务、mpsc 容量 1、逐输入同序响应；终止信号（正常关闭或 fatal）、输入关闭/错误、输出关闭均终止流且无永久任务。Tso 双向流同样逐请求同序响应：peek 要求 count=0、分配要求非零 count、min_revision 非负，模式非法走 InvalidRequest 信封不改状态、流继续；发号计算溢出 panic 经流任务监督上报 fatal；流任务的 panic 由独立监督任务经 `Metadata::report_tso_task_failure` 上报，不依赖等待方存活。硬状态写入（含 TSO 上界扩窗）先同步落盘（共享 Db `meta` CF）再在 published 写锁内一次发布；软状态重启清空。Bootstrap 提交后 GetRegion/ScanRegions 即可返回该 Region 的路由，但 leader 要等 Store 首次 RegionHeartbeat 上报并校验通过后才出现；此前返回的路由无 leader，Go Client 在预算内等待。

Scheduler重开恢复硬身份、拓扑、allocator和TSO，运行登记与路由leader观察重新建立。Store首次claim先提交再发布，重登或改址只修改运行登记；首次Bootstrap要求参与者已登记，既有Bootstrap匹配采纳按硬记录处理。发现RPC返回面见[API子集](api-subset.md)。

## Go Client 发现与请求路径

客户端以Endpoints作为Scheduler引导地址，有界发现并绑定集群身份；失败关闭部分连接。普通请求先正规化业务参数，再发现完整覆盖目标范围的Region，最后绑定真实身份发往Store。

- 阶段一（不依赖身份）：参数与形状正规化，产出路由 key 与完整有限范围；
- 路由：按 key 查本地路由缓存，缺失或过期时经 Scheduler 查询刷新；leader 缺失在预算内等待，完整范围必须由同一 Region 覆盖；
- 阶段二：把真实 `RequestHeader{cluster_id}` 与 `RegionContext{region_id, epoch}` 绑定到原生请求，经 Store 的 `client_url` 发起数据 RPC（连接按身份/URL 复用，刷新不能使旧结果覆盖新状态）。

失败RPC收到NotLeader时，已知Store hint直接用于下一次路由；无hint时重新发现。两条路径都只在该RPC使用的cache实例仍为当前项时修改，hint更新轮换实例但不占用metadata刷新序号，使已在途的新metadata仍能覆盖旧结果。旧RPC迟到的hint或失效动作不能清掉新route。

Store地址缓存按实际target/连接实例条件失效，删除地址时保留刷新水位；较旧查询不能回填，旧失败不能关闭同地址的新连接。新发现发布不同地址时退休旧实例，其他当前target仍在使用的连接继续保留；同地址重发现保持实际连接归属。发现侧StoreNotFound可按原预算等待；NotLeader仍提示本次使用的Store时刷新地址，避免对陈旧但可达端点自重试。已发送写出现transport或未知结果时保持当前调用不重放，只让后续独立调用重新发现。

刷新与重试共用原调用/关闭context、次数和退避预算。调用方主动context.Canceled只结束本次调用，不据此失效共享连接；deadline与真实地址故障沿原恢复路径。已发出的未知写不会因重路由重放；确定性与行动由[错误合同](../conventions/error-handling.md)裁定。响应集群身份不匹配使该Client永久失败，不能透明绑定新会话；Close取消在途等待并释放连接。

## 请求头与路由前提

service从真实StoreMeta取身份并调用command_meta，依次验证header/CID→context/epoch→wire完整性/表示性；随后Router匹配Region/ready/epoch，Peer核对完整范围，再进入admission。业务形状矩阵由Client独占，不能正规化为单资源范围的请求保持UnrepresentableRange领域类型，具体协议见[API子集](api-subset.md)。不存在默认Region或缺字段兜底，越界不裁剪、不跨组转发。

## 写路径（Txn）

```text
gRPC task
└─ service::compare_and_mutate        取得真实上下文，调用command codec解码与编码
   └─ NodeStorage::txn
      └─ Router::txn               resolve（读锁内精确查找 region_id + epoch 严格相等）→ clone Peer，
                                  锁外由私有 command_timeout() 即时换算 deadline（不缓存配置）
         └─ Peer::txn(meta, deadline, TxnCommand)
            ├─ 核对 route.region_id == self.region_id                 不一致 → RegionMismatch
            ├─ ensure_point_in_region(command.key)   越界 → KeyOutOfRegion（admission 前拒绝，不占 permit）
            ├─ permits.acquire_owned（select! 与 sleep_until(deadline) 竞争）   超时 → NotAdmitted（未入队）
            ├─ 入同 Region 共享写队列（PeerExecution）：批次只为当前已等待写取号，
            │   TSO 失败/超时（admission 前）→ NotAdmitted；诊断随错误保留
            │   取号后检查本地metrics非leader → NotLeader（未提案，确定未生效）
            ├─ client_write_ff(RaftCommand::Txn{revision, command})   失败/超时 → NotAdmitted（未入队）
               └─ 请求任务等待转交结果：
                   超时 / 结果丢失          → OutcomeUnknown{Timeout|ReplyLost}（不可区分已提交与否）
                   ForwardToLeader           → OutcomeUnknown{ForwardToLeader}（回执结果未知，保留leader hint）
                   其他确定拒绝               → NotAdmitted
                   Ok(Ok(Txn))               → TxnOutcome（RaftOutcome::Txn 解包）
                   Ok(Ok(RevisionReject))    → 仅此回执允许换号重提：首次外至多 3 次，同一逻辑请求
                                              持原 permit、共享原 deadline 重新入队；耗尽/取消/过期 → NotAdmitted
                   Ok(Ok(Advance/None))      → 控制日志结果，不作为 Txn 回执
```

- admission 成功后到`TaskSet::spawn`之间不得插入任何await（取消窗口内receiver已存在而permit仍归请求任务，任何await点的取消都会破坏有界性）。
- 完成任务持有 permit 直至回执终结并交付结果；openraft 异常不 resolve 则 permit 不释放（fail-stop）。替换提案不重新申请自己仍持有的 permit。
- deadline 只约束等待段（permit/取号/admission/回执共享同一次绝对期限），不约束同步执行段。各等待段使用 `select! { biased; ... }`，结果分支在定时器分支之前；同次轮询结果已就绪时优先处理结果，deadline 不是同步执行的硬截止时间。前次尝试已确定拒绝、正在等待下一轮号码时，结果分类仍是确定未生效（NotAdmitted 语义），不误报未知。
- 写取消仅关联实际批次成员，正常完成、旧批完成和无关排队取消不能中断本批取号；当前成员取消/到期可剔除，最后成员离开终止等待。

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

状态机在串行应用边界捕获同一点的opaque MVCC view、F、完整应用点与成员。独立builder在阻塞任务中按revision归并各资源游标并逐条编码全部历史版本（含墓碑），不在状态机线程收集或排序全量records；临时文件完成文件同步后，在同一个current发布操作中判断新旧、rename并同步目录。只有last_log_id更新才替换current，Obsolete不覆盖或删除正式文件；恢复后的快照序号不复用。
current元数据与打开的读取句柄必须属于同一版本，旧路径清理与并发传输不能使合法读取失去文件。临时路径guard跨阻塞编解码等待保留，失败或取消释放临时文件；正式current读取句柄关闭不删除文件。

日志策略由OpenRaft触发构建与既有LogStore purge。落后learner不能从已purge日志补齐时，默认SnapshotTransport从current句柄分块发送；复制入站通过已登记组接收，offset/done/snapshot_id边界由库处理。收到完整数据后，在受控阻塞段完成解码、元数据/Region核对、watermark覆盖检查和全部记录的候选MVCC重建；候选成功后才持久提交文件，Published后直接接管候选并一次发布完整业务视图，不再重放。恢复复用相同候选构造，失败按存储边界传播。SnapshotMeta独占应用点与成员，payload保存逻辑版本。

安装成功后以同一应用/成员基线继续append。错误路径保留原发布视图与current，临时状态不作为业务结果暴露；运行中追赶与同一Store保留目录后的进程重启恢复共用快照/日志事实，但由不同生命周期入口触发。


## 响应头组装

成功路径经 `response_header` + `result_meta` 同次组装：`execution` 字段携带 `ResultMeta`（store_id、region_id、revision、raft_term；无 member_id，Go 兼容侧才把 store_id 映射为 MemberId）。失败路径 `ResponseHeader.error` 携带类型化信封（requested/actual、revision、cause、可得诊断），不含 execution/result，gRPC 仍返回 OK；只有 transport/codec 失败才返回 `tonic::Status`。没有成功结果不构造成功响应。

## 失败与退出语义

启动与运行失败保留实际来源并进入`RunError`，不变量破坏按系统边界fail-fast。AlreadyBootstrapped走匹配采纳或具名拒绝，不作无条件panic。任一Region启动失败后，run对已接管NodeStorage执行统一stop并等待peer listener退出；已提交的元数据、目录和初始化不回滚，也不把取消当作所有库worker已结束。

运行失败和正常关闭共用本文的统一停止顺序。Store保留用户业务目录，恢复依赖持久身份、Raft日志与快照；库内worker与DB真实结束须有完成凭证，不能把future drop或abort当作排空。

## 关键配置

Config在进程入口解析一次并直接产生SocketAddrV4、非零容量与有效时间间隔；共享上下文不重复解析地址。client/peer分别绑定IPv4端点，装配消费绑定后的实际地址作为通告值；schema保持严格未知字段。client/peer连接IO共享中立实现，Raft服务只拥有复制RPC。部署与身份恢复前提由[系统不变量](invariants.md)维护。
