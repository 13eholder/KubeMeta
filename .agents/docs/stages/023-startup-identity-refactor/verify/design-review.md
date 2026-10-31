# 启动身份设计审查与共识

**日期**：2026-10-31
**当前输入版本**：R4
**状态**：R4设计、实现与行为验收完成，两条reviewer AGREE实施R4；2026-11-01用户审核通过并批准封版，Stage为done

## 输入与授权

用户要求将独立计划迁入新 Stage、形成稳定 ADR/Spec，并交 reviewer 讨论达成一致；补充 Raft 启动与服务非原子，期间正常错误由客户端重试。

当前输入为 [ADR-070](../docs/adr/ADR-070-persistent-identity-runtime-address.md)、[ADR-071](../docs/adr/ADR-071-phased-startup-and-retry.md)、[Spec](../spec/startup-identity.md)、[Plan](../tasks/plan.md)、[Task](../tasks/todo.md) 的 R4。用户明确系统尚未运行，不需历史兼容或历史请求拒绝；本轮从需求必要性重新审视，不把 R1～R3 的可实施性同意当作保留扩展的依据。

本次 reviewer 只读，无实现或文档写权限；主模型是唯一集成与文档 owner。审查不运行 build/lint/tests/formatter。

## 审查切片

| 切片 | 范围 | 本轮结论 |
|---|---|---|
| MetaContractReview | 当前身份/存储/Scheduler、历史防护删除与必要门禁 | 明确 AGREE R4，无剩余技术阻断 |
| StartupContractReview | 首次成形/自然恢复、最小 Factory 缓存与当前并发/取消 | 明确 AGREE R4，无遗漏或技术阻断 |

## 分歧及处置

MetaContractReview 对 R1 未提出阻断项，原结论为“AGREE R1”“阻断问题：无”。其核对了类型复用、全部主要持久载体、SharedStorage 扫描/错误、旧格式拒绝及 Scheduler claim/运行登记/心跳/TSO。R2 复核明确“AGREE R2”“新增阻断：无”，确认取消 guard 仅为运行实例状态，未引入持久地址或扩大重试。

StartupContractReview 对 R1 返回“REQUEST_CHANGES R1”，提出一项 P2 缺口：缓存表没有明确数据面 Unavailable/连接拒绝/reset 的条件失效，也没有覆盖 OpenRaft 外层 TTL 先丢弃 future 的取消出口。

| 编号 | 证据与讨论 | 处置 | 状态 |
|---|---|---|---|
| R-01 | Spec S8 仅列发现失败与显式 Timeout；固定 0.9.25 的复制、heartbeat、vote 在 Network 外包 timeout，内层收尾可能未执行 | ADR-070 D5、Spec S8 增加不可达/外层取消的实例条件失效及无 await 取消 guard；V09 与 TASK-008/AC-03 同步；domain K15 补充固定库事实 | 两条 reviewer 对 R2 确认关闭 |
| R-02 | 用户指出快照不应额外扩展；R2 Spec S3.2 引入新文件头及 CRC 覆盖调整，与本轮最小范围不符 | R3 删除该格式要求及专用旧快照识别/兼容验收；ADR/Spec/Plan/Task 限定 Node 成员值类型联动，泛型自动适配处不主动修改 | 两条 reviewer 对 R3 确认关闭 |
| R-03 | 用户确认没有历史部署；R3 仍要求文件残留探测、旧键/模型拒绝和历史验收 | R4 删除这些要求及 V06，复用当前键/codec；现有 legacy Bootstrap 拒绝链及专用测试列入删除；不变量正本同步 | 两条 reviewer 对有效 R4 确认关闭 |
| R-04 | 按当前真实需求重审，强制拆存储文件、Node 管理层、single-flight、任意 leader 成员修复并非必要 | SharedStorage 原位置扩充；Factory 内最小缓存；现有首次成形/自然恢复与原期限失败；当前身份、取消、缓存代际及未知写安全保留 | 两条 reviewer 对有效 R4 确认关闭 |

StartupContractReview 复核原结论为“AGREE R2”“R-01 在设计合同层面已关闭，本审查切片无剩余技术阻断”。其逐项确认不可达失效、外层取消、迟到事件隔离、RemoteError 保留及 V09/AC 同步，并确认非原子启动、组状态推进、stop 结清和未知写不重放保持。两条 reviewer 对同一 R2 已达成一致；未以形式共识掩盖 R1 的真实分歧。

R3 差异复核中，MetaContractReview 明确“AGREE R3”“R-02 在文档合同层面已关闭”；StartupContractReview 明确“AGREE R3”“未发现新增合同冲突”。双方确认保留原快照机制不等于旧成员编码兼容，必要 inventory/身份门禁和 R-01 取消安全未被撤回，也未再增加功能。

R4 必要性讨论：MetaContractReview 指出拟删除设施“不承担当前模型的必要语义”，确认现有 legacy Bootstrap 链也可删除。StartupContractReview 明确任意 leader 补 learner/续 joint 是新增活性承诺，Factory 内共享足够；两者均要求保留当前缺身份、I/O/解码错误、持久化先序、当前请求安全与运行期缓存失效。两条切片未预先批准尚未落盘的 R4，须复核有效文档后再归档共识。

有效 R4 落盘后，MetaContractReview 明确“AGREE R4”“本切片无剩余技术阻断”，确认删除项已同步、当前持久化与身份边界未削弱。StartupContractReview 明确“AGREE R4”“未发现遗漏或技术阻断”，确认不再承诺任意 leader 修复，Factory 内共享与并发 miss 的迟到查询保护齐全；R-01 保持关闭。双方均重读有效文档，未沿用前版 AGREE 代替本次判断。

## 文档检查

R2 归档检查：7 个 Stage 产物连同 invariants/openraft 两个正本，共 9 个当前文档的 42 个本地链接目标存在；23 条 Stage 索引、ADR-070/071 唯一编号、11 个任务及 AC/引用有效。该记录只对应 R2；R3 增加 TASK-012，须重新检查，不将历史结果当本轮通过。

R3 本轮检查：7 个 Stage 产物的 35 个本地链接目标有效；12 个任务编号、各三项 AC 与依赖有效且无环，全部实施任务以 TASK-012 为前置；23 条 Stage 索引有效且本 Stage 保持 draft。新增快照头要求已从有效 Spec 删除，格式文件不再是主动改写目标。最终状态归档后复核同一检查集，未运行构建/测试或修改实现。

R4 本轮检查：7 个 Stage 产物的 34 个本地链接目标有效；13 个任务各三项 AC、引用及无环依赖有效，全部实施任务以 TASK-013 为前置；V06 撤销，11 个当前有效验收和任务引用一致；23 条 Stage 索引有效。额外本地版本字节、替代 Store 前缀和快照头已退出有效 Spec，不变量正本中的历史防护条款已移除。最终状态归档后再核对同一检查集，不用 R3 结果冒充本版通过。

## 设计共识结论

R2/R3 的完成与讨论记录保留；R4 按用户确认的真实前提完成必要性重审并获两条 reviewer 共识，TASK-013 完成。当前实现由主模型独立集成，Stage/INDEX 保持 draft；下文单独记录实现验收和代码审查。

## 本轮实现与验证

用户要求主模型独立完成代码，完成后仅委派 reviewer；未使用其他 sub agent。实现复用既有领域值与 SharedStorage，删除独立身份文件及 legacy Bootstrap 分类/拒绝；没有新增版本字节、替代键、快照格式、全局连接管理或成员修复器。

### 已执行结果

下表为实施审查四项 P2 修正后的最终结果，未沿用首次验证代替修复后复验。

| 检查 | 当次结果 |
|---|---|
| `cargo build --locked -p server -p scheduler --bins` | 通过；Rust 1.96.1，dev 构建4.54s |
| `go test ./client/v3/... ./internal/compat/...` | 通过；client/v3 0.607s，compat缓存命中 |
| `go test -race ./client/v3/... ./internal/compat/...` | 通过；client/v3 1.875s，compat缓存命中，Go 1.26.2 |
| `cargo test --locked --workspace --no-fail-fast` | 通过；395 tests、13 suites；包含共享祖先目录并发创建、vote-only保留状态及Pending登记回归 |
| 独立目录真实 Scheduler/Store 进程，公开 Go Client | N=1/N=3全部通过；过程15.28s，所有停止均为正常SIGTERM、退出码0 |
| `go test ./client/v3 -run '^TestLive' -count=1` 对本轮真实三Store集群 | 通过0.262s；NotLeader、发现侧StoreNotFound、主动取消Get/Txn保留连接后三项实际回归 |
| 实际 `devstart -replicas=3 -base-port=33379` | 通过；修复后重新构建启动器，真实Range/CAS revision2后SIGTERM，启动器及全部子进程正常退出 |

### 真实进程证据

验收在独立临时目录运行当前构建，N=1/N=3 各只创建一个公开 Go Client，不修改私有缓存，不以重建 Client 代替恢复。先冷启动完成 CAS/Range，再重开运行中的 Scheduler、验证同身份重登记与发号不复用；随后保留 Store data/snap 目录，停止全部进程并重开 Scheduler，观察地址表为空。同一预热 Client 的同一次公开 Get 在地址表为空时保持等待，Store 以确定不同的双端点重开并登记后，该 Get 返回原业务值，响应 header revision 为2003；之后继续CAS/历史读取。

| 场景 | Store ID | Region ID | revision 观察 |
|---|---|---|---|
| N=1 | `[1]` | 2 | 首次写2；Scheduler重开后1003；换双端点并恢复后2004 |
| N=3 | 初次进程顺序`[2,1,3]`，恢复后同一集合 | 4 | 首次写2；Scheduler重开后1003；换双端点后2004；复用端点后3005 |

两种规模均保留原 Region/peer 映射与 epoch `(1,1)`，历史 revision2 仍读到首次业务值。三 Store 继续交换各 Store 的业务/复制端点，仍由同一个预热 Client 完成读写；实际命中缓存 leader=2、当前 leader=2 的自指 hint 场景，重新发现后成功。全程使用本次地址登记，没有恢复持久旧地址。

修复后重新构建并实际运行三Store devstart，观察 cluster_id=14465357562736695325、Region=4、leader peer/store=5/1、range_cas_revision=2。SIGTERM后启动器和全部子进程正常退出，工作目录已由启动器删除。

### 测试修订边界

删除只固定身份文件布局、历史拒绝、纯 serde 回显或私有转发假设的测试；当前缺身份/孤儿组/解码损坏、并发缓存水位、实际连接退休、外层取消、RemoteError、快照RPC换址和真实资源收尾保留行为验证。TSO fixture 只运行既有真实 TSO/地址 worker，地址由对应场景显式注册，不以虚构 Store 的 Pending 登记覆盖实际端点。投票探测使用实际成员身份，按真实 Raft 拒绝结果验证连接，不把投票接受或固定任期当缓存合同。

### 有效验收映射

| 验收 | 本轮行为证据 |
|---|---|
| V01 | N=1/N=3真实进程冷启动CAS/Range，及三Store devstart实际业务探测 |
| V02 | 同目录、同ID双端点变化后的业务和历史revision恢复；bootstrap重开水位、snapshot policy恢复完整last_applied回归 |
| V03 | 真实SharedStorage的Region/vote/log孤儿及缺身份fail-fast；当前损坏、尾随字节、快照坏CRC和snapshot inventory缺描述回归 |
| V04 | 元数据先提交再首次成形；peer初始化事实回归；vote-only原票保留、无初始化日志；完整成员/applied等待和原期限失败回归 |
| V05 | 实际三Store换peer端点后保持身份并完成仲裁CAS；快照RPC从同一Factory发现已迁移端点；现有真实快照追赶、安装与恢复回归 |
| V07 | Scheduler实际重开claims/拓扑/allocator/TSO，API地址表为空、GetStore暂未登记；同ID重登和原子地址冲突回归 |
| V08 | Pending持续保持时实际PutStore可发现；真实进程中Active Store恢复Scheduler重登记；地址登记前RegionHeartbeat按硬身份接受，revision不复用 |
| V09 | 实际Scheduler/Peer RPC覆盖Factory共享、迟到查询/失败、外层取消及RemoteError保留；所有阶段沿原deadline |
| V10 | 同一个公开Go Client跨双端点迁移和端点复用恢复；同一次Get从空地址表等待至重登记成功；Go实际连接退休、其他target引用保护、主动取消隔离及Close回归，race通过 |
| V11 | 既有`TestCommitRetriesOnlyDefiniteRejections`保留真实gRPC handler接收次数；transport/OutcomeUnknown只接收一次，真实三Store NotLeader验证确定拒绝可重路由 |
| V12 | Node创建/等待取消保留owner与首因、已消费peer handle不重等；本轮所有真实进程正常SIGTERM收束并原目录/端口重开 |

完整测试不证明任意成形中断点自动补完，也没有运行故障注入或历史迁移。

实施审查前文档检查：14个当前文档的74个本地链接及锚点有效；23条Stage索引、13个任务及各三项AC/无环依赖、11个有效验收通过，Stage保持draft。最终归档后再检查本轮文档状态。

### 实施审查

主模型完成代码和首次验证后仅委派只读 reviewer；此前设计 AGREE 不作为实现同意。两条切片共提出四项 P2，主模型逐项复现、修复与复验，随后交回原 reviewer 复读实际源码。

本轮只读实施审查由 R4StorageReview（持久身份/Scheduler）和 R4RuntimeReview（地址/启动/Go生命周期）承担，代码写集为空；主模型处理反馈。两条切片均要求审查实际代码与消费者，发现问题必须提供当前可发生的案例，不把假想历史或未来能力扩张列为修复。

| 编号 | 当前可发生的问题及修复前证据 | 实际修复与修复后证据 | 结论 |
|---|---|---|---|
| I-01 | 多Store共享缺失祖先目录时，检查后create_dir竞争导致AlreadyExists；真实三线程目录回归已复现 | create_dir_all容忍并发创建，保留逐层父目录sync_all和真实I/O错误；该回归及workspace395tests通过 | R4StorageReview复读源码后关闭 |
| I-02 | GetStore的StoreNotFound先进入不支持该变体的KV分类，发现侧重试分支不可达；真实三Store回归报protocol Unknown | typed StoreNotFound在发现侧先处理，保留CID/StoreID核验并返回可重试Unavailable；KV写分类保持；真实回归及同一次Get跨空表等待通过 | R4RuntimeReview复读源码后关闭 |
| I-03 | 两个并发发现先后发布不同地址，较新结果覆盖target后旧ClientConn未退休；实际ClientConn回归观察旧连接仍打开 | 同地址重发现保留实际conn，异地址发布核对旧指针及其他当前target引用后锁外退休；实际连接退休/共享引用/迟到事件回归与race通过 | R4RuntimeReview复读源码后关闭 |
| I-04 | 单个调用方主动取消Get/Txn也触发共享ClientConn关闭，影响无关在途调用；真实集群取消Get观察到Shutdown | 仅context.Canceled豁免连接失效，deadline/真实地址故障保持；真实Get/Txn取消后复用原连接完成独立CAS/Range，首次写version为1；已发送未知写仍不重放 | R4RuntimeReview复读源码后关闭 |

R4StorageReview 重新核对最新持久身份、库存扫描、提交先序、快照交接和Scheduler硬/软状态分离，明确“AGREE 实施 R4”“原 P2 关闭”，并核对修复前失败、修复后395tests及二进制构建证据。

R4RuntimeReview 重新核对全部地址/缓存、Raft启动及Server/Go生命周期切片，明确“AGREE 实施 R4”“原三项 P2 均关闭，未发现剩余技术阻断”。补送本次15.28s真实进程与三项live结果后，其再次确认“本切片证据已闭环，维持 AGREE 实施 R4，无剩余技术阻断”。

两条 reviewer 均未修改文件或自行运行检查，运行证据由主模型执行并提供；没有其他 sub agent。TASK-002～TASK-011据此完成，Stage/INDEX保持draft，未执行提交、封版或历史迁移。

实施审查归档本轮检查：15个当前文档的77个本地链接及标题锚点有效；23条Stage索引、ADR-070/071唯一编号及R4状态、13个任务的39项已完成AC与无环依赖、11个有效验收均通过，V06保持撤销，Stage/INDEX保持draft。

## 封版验收（2026-11-01）

用户确认审核通过，并要求阶段封版、分批提交及遵循提交规范。本次将Stage及INDEX同步为done，日期闭合为2026-10-31—2026-11-01。

- 门禁：13个任务的39项AC全部完成，11项有效验收具备实现证据；V06按已批准R4撤销。当前Stage没有可编辑委派Contract，也没有取消Contract残留。
- 共识：两条reviewer对最新实际源码明确AGREE实施R4，I-01～I-04全部关闭；本次用户审核通过。
- 归档：差异表五项稳定结论均已回沉淀到architecture正本；领域知识保留固定版本和源码依据。本轮无新增技术债或未决例外，既有台账保持原状态。
- 证据版本化：根忽略规则包含`verify`；已仅对本文件显式执行JJ跟踪，审查与验收记录随封版提交，不扩大忽略规则或带入其他生成报告。
- 执行边界：代码与真实进程验证执行于2026-10-31，结果保留于前节。本次只调整封版文档和提交边界，未重跑代码测试，提交整理前后核对文件树等价。
- 本次检查：2026-11-01重新执行16个当前文档的89个本地链接及标题锚点检查；23条Stage索引、ADR编号唯一性、13个任务的39项完成AC及无环依赖、11项有效验收、5项稳定结论回沉淀与零Contract门禁均通过，Stage/INDEX为done。

### 提交边界

| 批次 | 范围 | 提交标题 |
|---|---|---|
| 1 | Scheduler元数据、恢复与行为测试 | `refactor: 分离 Scheduler 持久身份与运行地址` |
| 2 | Server领域、共享存储、Raft发现、启动收尾与对应测试 | `refactor: 统一存储身份与 Raft 启动地址发现` |
| 3 | Go地址重发现、连接生命周期、真实集群回归及客户端领域文档 | `fix: 完善客户端地址重发现与连接生命周期` |
| 4 | 架构正本、设计、验收证据、封版状态与索引 | `docs: 封版启动身份与运行地址分离` |
