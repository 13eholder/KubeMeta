# 实现验证记录

**状态**：实现、验收与代码提交已完成；用户于2026-10-19批准封版并提交文档，Stage为done，既有记录保留，本次不重跑实现验收。

## 规范前置

- TASK-001：主 agent 完成三份规范正本迁移；V1～V3 的语义核对与章节清单见对应 Contract Required Evidence。
- 2026-10-18：Python pathlib/正则检查三份正本，6 个相对链接可达，无 stages/、ADR 编号或 Stage 编号引用，退出成功。

## R1 基础实现

- Scheduler TASK-002→003、配置 TASK-004、MVCC TASK-009 实现已交接；TASK-005 拓扑发现执行中。
- 首次 `cargo test -p scheduler` 编译失败：metadata 单元测试引用缺失 store_record helper；输出 `artifact://28`，已交回原 agent 修复，尚无通过结论。
- TASK-004 删除失效端口0文案绑定集成用例，已补齐最小写集；TASK-009 删除未授权的 orphan 墓碑静默跳过，并删除无关联状态断言与纯实现/文案绑定测试。
- 第二次 `cargo test -p scheduler`：编译成功，156 个库测试通过、1 个失败；失败为 test_committed_bytes_layout 对 key 迭代顺序的绑定，输出 `artifact://32`。已删除该实现/编码拷贝测试，不重新固定排序；V1拒绝、V2实际恢复与全 peer claim 行为覆盖保留。后续审查修复尚待重跑。

### R1 合并审查进行中

- reviewer：R1Reviewer；先审稳定分支，待 TASK-005 交接后审完整拓扑/启动整合并给最终统一结论。
- P1：DualTree::replay 移动 record 后再访问 value，确定编译错误；交 TASK-009 实现者修复，要求提前保存标志、不额外克隆记录。
- P2：Metadata::plan_bootstrap 按 peer_id 排序后的相邻 Store 比较漏检非相邻重复；交 TASK-002/003 实现者修复，并覆盖拒绝后重开无 Bootstrap 的行为。
- 当前无 R1 最终通过结论，未完成任务仍 READY。
- 第三次 `cargo test -p scheduler` 退出0：157个库测试、17个真实 socket 集成测试通过（总174）；输出 artifact://37。包含 N=3 Bootstrap 与 Scheduler 重开恢复，未做 Store 重启实验。
- 原 reviewer 已定向确认 P1/P2 修复；Scheduler 分支已具备通过证据，完整 R1 仍待 TASK-005 与 server 验证。
- 第二次 `cargo test -p server` 退出0：120库+12真实socket集成（总132）通过，输出 artifact://41；首次失败为 TASK-005 导入误删，已恢复，peer.rs未越权修改。
- R1Reviewer 最终合并结论通过（correct，0.96），范围 TASK-001/002/003/004/005/009，四项发现均关闭；未把未实现的 R2/R3 能力算作已通过。
- 主 agent 已按全部 AC 与 Contract 边界验收，以上六份契约转 COMPLETED；进入 R2。

## 实施前配置接口补充

- 用户选择 create_raft 直接接收 `&RaftConfig`；ADR D09、interfaces 修订2、模块白名单与 TASK-006/010 已同步，尚无代码实现或运行结论。
- rust-analyzer references 核对旧 create_raft：生产与测试调用位于 node.rs、tests/unit/peer.rs、tests/unit/node/global_ctx.rs；TASK-006 写集已覆盖这些迁移点。

## 拓扑执行者更换

- 用户要求终止 Topo sub agent 后重新委派；`proc://TopologyDiscovery/kill` 返回 cancelled。
- 检查 `history://TopologyDiscovery`，无 edit/write/bash/eval 执行记录；bootstrap.rs、raft.rs、node/global_ctx.rs 仍为交接前状态，无该执行者代码残留需回滚。
- 新 agent `TopologyReassigned` 已收到同一 TASK-005 READY Contract 的精确路径与完整读取要求，接管全部原写集与 AC；Task 未取消，契约仍 READY，完成验收待执行。

## R2 数据面与成形

- RaftDataFormation 按 TASK-006→007→008 顺序接管共享写集；TASK-006 已交出 proto、TypeConfig/NetworkFactory、配置输入与创建调用方迁移，尚无本批命令结果。
- 主 agent 初步验收发现新增注释违规、非默认配置测试仅证明初始化不报错，已要求删除；同时指出编码/解码错误需闭合 RPCError 转换。TASK-007/008 完成后统一执行真实 tonic/成形场景与检查，再交新 reviewer 合并审查。

- 用户对单条超限处置补充“负载保证不会超出16MiB”；ADR D10与相关正本/接口/Contract已同步，不新增该前提之外的容错分支；可拆分多entry场景保留。
- 原 RaftDataFormation 最后交接成形源码后已明确停止所有写入；中间接管者因认证失败退出；RaftBehaviorClosure 作为唯一R2写者接管。当前无R2命令结果。
- R2Reviewer发现 join readiness 只检查last_applied存在，可能领先于最终membership应用；已交接修复，连同真实三组socket地址不一致问题一并闭合。
- SnapshotMismatch可在库的首个非零offset校验处真实触发；有效chunk与快照配置行为依赖TASK-010，保留目标并顺延证据窗口，不以本地codec自往返假造通过。
- 主agent为domain收口核实OpenRaft0.9.25 IntoNodes、add/change成员接口、Fatal/Infallible/InstallSnapshotError、RPCOption与SnapshotTransport/append错误链。发布包SHA256为a97014fb78acb77be3a40ac2da305f6dd3a6b243f3a908ace87d29b3972eaafd；snapshot_transport.rs发布包/本机SHA256同为d64885daa88e2f50fca73dbdc672163c61c59015bcc8ae6820139ffbe515998980。已沉淀domain/openraft.md K8/K12与固定源码链接，未做额外运行实验。

- R2第一次统一命令：`cargo build -p kubemeta-proto`成功；`cargo test -p server`编译失败（artifact://172），涉及RPC future所有权、snapshot错误泛型、测试导入/构造参数/Clone约束。已交原实现者修复，未改依赖或抑制警告。
- R2第二次 `cargo test -p server`：编译成功，库测试131通过/22失败（artifact://174）；失败包括新fixture使用非法TSO ID 0、纯接线测试在Tokio外创建Channel、旧panic文案绑定，以及旧拓扑测试未提供真实远端Raft。已交接真实消费者迁移，不弱化生产不变量；集成测试尚未在此轮执行。
- R2Reviewer新增半握手连接关闭阻断：tonic graceful可能无界等待未发送HTTP2 preface的已接受TCP连接。实现者在TASK-007私有PeerServer内补可取消IO与连接登记，要求正常/失败/取消真实关闭socket并有限收束，不只detach；当前修复与回归待交接。

- RaftBehaviorClosure已交接半握手修复：PeerIo在read/write/flush/shutdown检查逐连接取消，真实释放TcpStream；CloseConnections在正常关闭与serve future Drop时关闭登记，IO Drop移除登记。主agent已读取全部私有实现，无新公开API/配置/依赖/注释。
- 库fixture修复采用真实Scheduler discovery的合法TSO身份；两条旧N=3发现测试改用生产start启动真实三节点、保留完整拓扑/排序/身份断言，正常Server::serve收束。第三次 `cargo test -p server`运行中，尚无通过结论。

- R2第三次 `cargo test -p server`为151库通过/2失败（artifact://176），问题来自投票fixture的有效leader lease与大包fixture唯一voter合法自选举；改真实无日志接收组/真实membership learner前缀，保留授票与每包Success等业务断言。
- R2第四次 `cargo test -p server`退出0：153库+12真实socket集成共165通过（artifact://178）；proto构建此前成功。R2Reviewer最终correct（0.97）、无未关闭发现，007/008已完成，006保留snapshot配置子项待010/011。
- 主agent启动LogicalSnapshotEngine执行完整TASK-010；构造调用方已用rust-analyzer核对并补授权，快照配置真实传输子项纳入010/V6，R2验收依赖保持可追踪。

## R3 快照与运行闭环

- LogicalSnapshotEngine初版已交接；主agent读到open_current先复制路径再异步open、并发新current清理可导致合法读取ENOENT，已退回在取得同一meta对应打开fd后再交接。
- 初版额外header/frame层和每record encode_to_vec/read_segment增加未要求格式与分配，已要求改用冻结SnapshotPayload的标准bincode流式codec，删除额外硬cap/内部帧测试，保留恢复/错误/原子发布行为；尚未运行本批命令。
- 预备TASK-013时核对原生Error旧tags2～14，冻结新增not_leader=15；保留旧编号，修正Contract“不能手改生成物”原逆向笔误。TASK-014明确前序真实证据由各原Contract验收职责追加，禁止重写历史输入/通过记录；无目标缩减。

- 010首轮 `cargo test -p server`编译失败（artifact://260）：stream闭包结果类型、writer借用、测试属性/缺局部构造/trait导入；原执行者修复后第二轮剩测试AsyncReadExt/AsyncWriteExt缺导入（artifact://266），LSP无对应code action，主agent补齐两trait。
- 第三轮010命令168库通过/1失败（artifact://268）：源码已真实构建snapshot1499、purge499，测试误等snapshot>=1500；主agent删除该实现时序门槛，并将发布完整LogId与真实最后write回执比较，不修改生产策略或改钉1499。
- 编译告警清理：LSP删除快照无用imports；references确认RegionMeta::interval和SnapshotFile::path只有测试调用后限为cfg(test)，未添加allow抑制、未改已有注释。
- 第四轮010 `cargo test -p server`退出0：169库+12真实socket集成共181项通过，artifact://270；含build/install/错误不部分发布、真实文件Drop、旧builder/current、LogsSinceLast/purge/旧文件清理及真实socket安装后append。006/V7的默认自动传输配置证据仍待011，不提前计为通过。
- 已一批分派互斥分支：SnapshotReplication执行011；HeartbeatAndRouting顺序012→013。011接入新的内部snapshot_replication测试模块而不扩大生产出口；012已有node/peer心跳测试最小迁移授权；所有源码/命令由同一R3Reviewer最终合并审查，主agent统一跑命令。

- 011源码审查无新增缺陷（0.95），认可非默认chunk经真实默认fullSnapshot观测、timeout配置消费链联合真实hardTTL证据方案；未声称观测到7321ms超时。因012→013尚在写crate，本批命令统一等待交接后执行。
- 012首版交接后main读源退回：建流await后发送前须重新复核leader/term；等待ACK期间失势按角色tick进入follower门禁；failure String的partial move；以shutdown旧leader触发容错切换的新测试改为正常竞选/协议API或准确的term+gate联合证据，不展开故障注入。
- 同时要求删除新纯字段拷贝编码测试和水位小于logindex的方向默认绑定，保留F与真实回执/AppliedView相等的语义。Proxy真实观测/Tso/GetRegion转发已补最小授权，不新增drop/delay/fake模式。

- 012/013原执行者在部分Go工作后已明确停写；新GoNotLeaderRouting与RustProtocolValidation按同一013 Contract互斥接管Go/Rust，proto tag15冻结只读。RustQA新增真实三Store共享fixture、修并发启动/登记，补Peer与TCP NotLeader和优先级真实行为。
- 首轮`cargo test -p server -p scheduler`编译失败（artifact://378）：Proxy缺oneshot导入、两个方向task移动同一Sender；main用LSP添加导入、一次必要Sender clone及去真正无用Buf导入修复，不新增依赖/抑制。
- 第二轮同命令退出0，artifact://383：Scheduler157库+17集成=174，Server179库+12集成=191，合计365通过、0失败/ignored。main核对四个snapshot复制、hardTTL、正常elect切换、真实gate与follower Peer/TCP NotLeader/参数优先级均实际ok。
- R3Reviewer本批correct（0.97），验收006/V7、010/V6、011/012；对应Contract转COMPLETED，R2依赖清除。timeout按源码消费链+真实hardTTL，ACK按正常真实角色/生产guard/follower gate与TCP联合证据，未声称7321ms超时或wire延迟ACK。
- Go生成脚本exit0、原生error绑定已生成；主agent验收退回缺hint无条件失效（会抹新route）、新增KV/Scheduler脚本桩模拟，以及live读未先制造真实TSO空洞的问题。修完才执行Go命令，不以初版报告的“一切验证无误”代替真实结果。

## Go SDK 与真实多进程验收

- `client/go/generate.sh` 实际退出0，protoc31.1；只更新原生error绑定，未生成Go Raft绑定。`cd client/go && go test ./... && go test -race ./...` 两轮均退出0（bg_100、CLI更新后bg_102）；未设置live环境时的Skip不计真实行为证据。
- 已删除新增的模拟NotLeader服务测试、专用Scheduler桩扩展与纯getter测试；保留分类、缓存并发fence及真实live行为。hint更新和无hint失效均按当前route实例条件执行，不推进metadata刷新序号，不重放未知写。
- N=1：`go run ./cmd/devstart -replicas=1 -base-port=24779`，CID15967432680787623115，Region2/leaderPeer3/store1，真实CAS revision2；Scheduler PID1448497、Server PID1448616，目录`/tmp/kubemeta-devstart-478738746`。Ctrl-C后输出正常清理，Go run包装命令退出1；不将其记录为产品退出0。
- 默认N=3：`go run ./cmd/devstart -base-port=24879`，CID1033141286924890097，Region4/leaderPeer6/store2，leader URL `http://127.0.0.1:24879`，真实CAS revision2。Scheduler PID1449198，Servers PID1449284/1449285/1449286；client端口24879/24882/24885，peer端口24881/24884/24887；目录`/tmp/kubemeta-devstart-653357778`。三个Server配置/data/snap独立，仅首个bootstrap。
- 在该真实N3部署执行：`KUBEMETA_LIVE_SCHEDULER=http://127.0.0.1:24880 go test -race ./client/v3 -run '^TestLiveNotLeaderRetry$' -count=1 -v`，PASS，0.14s。先真实follower拒写制造TSO空洞，再用陈旧缓存执行SDK读屏障重路由；随后SDK Txn重路由并回读Version1。
- 从Scheduler父进程定位实际CLI PID1449189，仅向该自建CLI发送SIGTERM；整体命令退出0，输出清理。实际检查N1/N3上述两个目录及全部六个child PID均不存在。
- 默认2381端口预先已有监听，未终止占用者。`go run ./cmd/devstart` 实际返回BindPeer/AddrInUse、退出1并清理自身`/tmp/kubemeta-devstart-443747146`；检查目录不存在，其他本次默认端口无遗留，原2381监听仍在。

## 最终门禁发现与修复

- 初轮全仓构建/测试通过367项后，严格clippy报16项（artifact://407）；已修实际目录首项遍历、Option判定、超时返回大Err闭包、Copy clone、contains与测试参数组织。未增加allow、未box公共错误、未改依赖。测试专用`Config::new_cluster`复用既有NetworkConfig归并输入，所有调用迁移；公开六参数Config::new保持。
- 中轮漏迁移新cluster fixture导致编译失败（artifact://415/416），已补NetworkConfig。随后clippy通过，但Scheduler三个取消测试因固定次数yield耗尽而失败（artifact://418/419）；只将四个等待helper改为5秒期限内每1ms观察真实发布/完成条件，保留唯一性、发布及重开恢复断言，不改生产逻辑。
- 用户明确批准保留完整fmt所需六个纯格式文件：scheduler的src/server.rs、src/tso.rs、tests/unit/server.rs、tests/unit/tso.rs，以及server的src/mvcc/view.rs、src/scheduler/tso.rs。使用已有nightly rustfmt 1.9.0-nightly（14cae68132，2026-07-08）读取项目nightly配置，不改全局工具链；格式门禁命令为`cargo +nightly fmt --all -- --check`。
- bg_105：clippy通过，Scheduler157库+17集成通过；Server快照提前done场景挂起超过36分钟，主动停止，此轮不计全量通过。gdb DAP失败、lldb不可用，普通gdb附加被ptrace环境拒绝；没有实际挂起栈证据。
- reviewer与main分别定位到`send`将`metrics().borrow().vote`嵌入跨await的请求表达式；Tokio watch读锁可阻塞同线程metrics发布。修复为独立语句复制vote、释放借用后再等待真实RPC，不改超时、不删场景/断言。reviewer定向关闭P1；库边界及官方版本来源已沉淀domain/openraft.md K13。
- bg_106：`cargo test -p server --lib server::raft::tests::snapshot_replication::test_snapshot_premature_done_preserves_published_state -- --exact --nocapture`实际1通过，0失败，0.41s；随后nightly全量fmt检查退出0。
- 最终bg_107完整链退出0（artifact://434）：`cargo build --workspace --bins && cargo clippy --workspace --all-targets -- -D warnings && cargo test --workspace && cargo +nightly fmt --all -- --check`。366项通过，0失败；Scheduler174、Server190、共享RocksDB2，nightly全量格式检查通过。

## AC01～AC20 证据映射

| AC | 验收证据 |
|---|---|
| AC01 | TASK-003/005：N peer分配、完整拓扑与身份一致；R1 Scheduler174/Server132通过；真实N3配置和GetRegion。 |
| AC02 | TASK-005：join发现本地peer、AlreadyBootstrapped匹配采纳/不匹配拒绝，R1合并审查通过。 |
| AC03 | TASK-002/003：N1/N3 V2实际落盘重开、V1拒绝、唯一性和issued_end边界；174项Scheduler通过。 |
| AC04 | TASK-004/007/008：双bind先于副作用、peer入站先于start、Router后登记；真实半握手正常/失败/取消清理，artifact://178。 |
| AC05 | TASK-008：真实bootstrap→learner→voter、join完整成员LogId已应用发布与共享deadline；N1/N3实际运行。 |
| AC06 | TASK-006/007：proto构建、真实Vote/Append/InstallSnapshot、完整PeerNode与信封错投拒绝。 |
| AC07 | TASK-006/007：真实远端Fatal与SnapshotMismatch还原，165项及后续365项回归通过。 |
| AC08 | TASK-006：实际编码全长、多entry拆分、hardTTL、非默认payload批次；TASK-011实际chunk超过4MiB，双侧16MiB限制。7321ms为配置源码消费链联合hardTTL证据，不是观测到该时长的超时。 |
| AC09 | TASK-007：真实入站分发、未知Region、start前可复制不可业务路由、peer服务监督及收束。 |
| AC10 | TASK-009：三个Backend全历史/墓碑/跨resource恢复行为，opaque接口与可见性；R1通过。 |
| AC11 | TASK-010：临时/正式文件Drop、非空目录拒绝、ID唯一性及current句柄；artifact://270。 |
| AC12 | TASK-010：构建点、并发旧builder/current、LogsSinceLast真实构建/purge及旧文件清理；181项通过。 |
| AC13 | TASK-010：decode/校验/重建/持久化/一次发布、错误不部分发布、后续append；181项与365项通过。 |
| AC14 | TASK-011：真实默认full_snapshot、purge后空learner追赶、历史/墓碑/世代/水位/成员、offset/reset/seek/done和安装后append；提前done修复后真实单场景通过。 |
| AC15 | TASK-012：完整成员、真实F、排除自身progress、follower静默与正常竞选切换首报；artifact://383。 |
| AC16 | TASK-012：leader首ACK、follower gate、正常角色变化下生产guard/follower gate/TCP联合证据；不是wire ACK延迟实验。 |
| AC17 | TASK-013：真实Peer/TCP拒绝及参数优先级、普通Go/race、真实N3 SDK读写重路由和Version1。 |
| AC18 | TASK-002/003/012：规范化peer集合、proof/claim/恢复对称、Scheduler心跳拒绝和follower不覆盖。 |
| AC19 | TASK-014：本记录真实N1/N3进程、leader Range/CAS、SIGTERM退出0、默认端口冲突退出1、PID/目录清理。 |
| AC20 | 活文档与本轮Contract/差异/领域知识已更新；最终完整门禁、链接/索引/注释检查结果在本节后追加，未运行项不计通过。 |

## 验收边界

- 未做故障注入、模拟集群、mock网络回声、Store重启恢复、节点重入、跨版本迁移或发布/推送。
- 实现与代码提交时，Stage保持in-progress、文档保留工作副本；用户随后于2026-10-19批准封版与文档提交。

## 本次文档与注释检查

- 2026-10-18：对当前修改的活文档、本轮Stage与INDEX及implementation记录执行路径、Markdown锚点、Contract状态镜像和防腐检查：30篇文档、138条相对链接，失效路径0、锚点问题0、14份契约镜像错误0、活文档Stage/ADR回链违规0。初次检查状态为13 COMPLETED/1 READY，最终转换后复核索引。
- 对当前JJ源码差异逐项检查新增/改写注释，排除固定工具生成Go绑定、抵消原样迁移的旧注释：新增或改写手写注释0；解引用表达式不当作注释。
- 检查仅覆盖本次修改范围；没有修补历史Stage失效链接，没有将该检查声称为代码符号语义证明。

## 最终统一审查

- R3Reviewer最终correct（0.97），覆盖TASK-010～014及TASK-006剩余配置证据，无未关闭缺陷；与R1/R2结论共同覆盖全轮。TASK-014转COMPLETED，全部14份有效Contract已完成；Stage与INDEX保持in-progress，未擅自封版。
- 已取消的挂起验收进程PID1468935实际检查不再存活；没有保留后台挂起测试。
- 最终状态同步后重新检查：30文档、139相对链接、14份Contract全部COMPLETED且Stage镜像一致，未勾选AC为0，失效路径与锚点问题为0；Stage与INDEX均为in-progress。

## 非文档代码提交

- JJ change `tqpxmvyqxmzymltoyxwoqoykyllswloq`，commit `a2a4e34dc358e2b6abfd595370dae655d34f1425`，标题`feat: 实现多节点 Raft 复制与逻辑快照`。
- 以74个显式root-file路径执行split；本次边界核对：代码提交74个非文档文件、文档0；工作副本保留29个已跟踪文档差异、源码0。验证记录继续保留本地；未推送、未移动发布书签、未封版。

## 封版

- 2026-10-19：用户批准封版并提交文档，随后明确无需重新验收。同步Stage、INDEX、Spec及计划/任务状态为done，保留已完成Contract与既有结果，不改代码、不重跑测试或多进程场景、不推送远端。
- 本次封版文档检查：33篇文档、139条相对链接，失效或未归档目标0，14份Contract与Stage索引镜像错误0，Stage与INDEX均为done；链接依赖的已有设计及审查/实现记录一并归档。未重跑实现验收。
