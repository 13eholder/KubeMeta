# 系统不变量与错误边界

**最后核实**：2026-10-18
**适用范围**：fresh-start 的 N Store、单全范围 Region、N voter Multiple-Raft；以下为已批准的实现约束。

## 优先级与分类

本文记录的已裁定系统不变量优先于其他架构文档、历史 Stage 记录、现有实现与测试中相冲突的表述。发现冲突时，以本文判断预期行为，报告并修正文档、代码和测试；现有代码的行为不能反向批准不变量的例外。更改不变量须先取得用户的新裁定并更新本文。

- **不变量破坏**：受信的系统内部装配或状态出现不允许的形态，必须 fail-fast，不以可恢复的 `Result` 交由调用方继续处理。
- **请求失败**：外部请求未满足路由条件，或者 Peer 检测到 Region 不匹配，返回可由调用方捕获的类型化错误，不以 fail-fast 代替。
- **运行失败**：目录、数据库、Raft 初始化等操作真实失败时，传播错误并保留原因；不能因为其发生在受信装配流程中就当作不变量破坏。
- **受信前提**：由部署方负责满足；系统不为其引入额外的启动校验或恢复路径。

fail-fast 指不把不变量破坏降级为可继续处理的错误；进程退出机制随构建模式决定。

## Store 描述与 Peer 登记

一个 Store 对同一 Region 至多有一个描述、一个已登记 Peer。Region ID 必须有效：不能为 `0` 或 `u64::MAX`；描述必须是非空的有限半开区间 `[start, end)`，满足 `start < end`，同一 Store 的各 Region 区间不得重叠。Store 描述通过 `StoreMeta::add_region` 建立，在移入共享 `GlobalCtx` 后不可变。

- 重复添加同一 Region、重复登记同一 Region 的 Peer、非法 Region ID、非法或重叠的描述，均是内部装配不变量破坏，必须 fail-fast。
- `Router::register` 的登记唯一性和 `StoreMeta::add_region` 的描述唯一性遵循同一规则；不能将其中一个实现为可继续服务的拒绝分支。
- 描述已发布后的代码不得修改 Region 身份或范围；已登记的 Peer 必须对应其 Store 的描述。
- region_id 与 peer_id 是不同身份，不得交叉比较或互相代替。peer_id 是 Region 副本在 Raft 中的身份（OpenRaft NodeId 与 voter/learner）；store_id 只标识承载节点，不作为 NodeId。Region 描述中的 peer_id、Peer 持有的 peer_id 与 Raft metrics 身份必须三方一致；在 Peer 构造、start 返回前与 Router 登记前三阶段核对，错配立即 fail-fast。完整成员映射包含每个 peer 对应的 store 与 peer 通告地址；不能只比较 voter ID。
- 完整成员描述中，本地 Peer 的承载 Store 必须与节点 Store 身份一致；错配是共享前装配不变量破坏，必须在发布描述前 fail-fast。crate 内显式单副本测试装配可使用既定默认成员描述，生产装配必须来自真实 Scheduler 拓扑。

节点装配顺序：先建立完整、共享后不可变的 StoreMeta，再启动 peer listener；随后 create_peer 创建 Raft 实例并登记到独立入站注册表，调用方执行 Peer::start，成功后 add_peer 登记数据面 Router。create_peer 不隐式启动或等待就绪；未描述 Region、重复入站登记均为内部装配不变量破坏。真实创建、初始化与就绪失败保留运行错误来源。

bootstrap 节点以只含自身真实成员描述的映射初始化单 voter，成为 leader 后逐个加入 learner，等待 matched 追平，再一次提升全部目标 voter；join 节点不 initialize，等待 leader、最终完整成员映射与 applied。两条路径共享有界启动期限；bootstrap 成形后执行线性读就绪屏障。

## 请求 Region 与 Peer 错误

自研客户端显式指定 Region。请求指定的 Region 未注册（含缺失、`0`）时，Router 精确匹配失败，返回可捕获的 `RegionNotFound`（`ResponseHeader.error` 信封，gRPC OK）；这不表示 Store 描述或登记不变量已被破坏。

Peer 收到的 `route.region_id` 与自身 Region ID 不一致时返回可捕获的 `RegionMismatch`；仅比较 region_id，不比较 peer_id，副本 peer_id 一致性按上一节的三方门禁 fail-fast。当前 Router 按同一 `meta.region_id` 查找 Peer 并传递该 `meta`，正常派发不会自行制造此错误；Peer 的请求错误出口保留。

非 leader 写入或读屏障的 ForwardToLeader 返回类型化 NotLeader，携带可得的 leader peer/store 信息供客户端重路由；该拒绝确定未生效。回执丢失与 admission 后超时仍是结果未知，不能因重路由而重放未知写。

## 全局 revision 发号

业务 revision 唯一由 Scheduler 的 TSO 发号：有符号 `i64`，与元数据 ID 分配相互独立。Scheduler 维护逻辑当前值 C 与同步持久化的包含端点上界 H，保持 C≤H；扩容窗口先落盘持久化，再发布内存状态并应答。新建 Scheduler 的 C=1，首次取号从 2 开始；正常重开设置 C=H，剩余窗口废弃。上界持久化独立于 Store 的恢复能力，只保证已发号码不复用。

分配 count=n 时以 B=max(C, min_revision) 为下界，返回区间 [B+1, B+n] 并将 C 推进到 B+n；peek 将 C 推进到 max(C, min_revision)，不额外加一。候选号码超出 `i64` 表示范围时在计算时 fail-fast，发生在持久化提交、内存发布和响应之前；不使用回绕、饱和或普通耗尽错误代替。预留余量可以用更宽中间计算截断到 `i64::MAX`。

号码一经发出不可回收：调用方取消、响应丢失、窗口重开造成的空洞是合法状态，revision 与数据修改次数解耦。Server 只经注入的窄网络句柄取号，任何路径不得回退本地发号、复用缓存 peek 或以旧视图继续提供线性读。

## 读屏障与发布视图

Region 水位 F 由 Raft 状态机唯一拥有，初始为 0：有效 Txn 携带的 r>F，apply 后 F=r；有效但无数据变更的执行同样以 r 推进 F；Advance(T) 将 F 更新为 max(F,T)，T≤F 是正常成功空操作。F、MVCC 视图、完整 LogId 和 membership 在同一 `AppliedView` 中发布，发布先于 apply 返回；Blank、Membership 与水位日志也须推进并发布应用进度。Raft 应用进度的比较使用完整 `LogId`（含 leader 身份与 index），不得跨 Region 比较。

线性读的目标由本次新鲜 peek 返回的 C（最新读）或调用方指定的正 R≤C（历史读）确定；R>C 是可捕获的 `FutureRevision`。读取必须先确认同一完整 `AppliedView` 的 F 满足目标，不足时提交真实 Advance 并在其应用后的视图上扫描；扫描按固定目标做历史过滤，分页固定原快照，不随后续响应头漂移。空库的最新读同样以本次 peek 的 C 为目标并在 F<C 时执行 Advance；仅在 C=1 时对应 Advance(1) 与响应 revision 1，废号使 C>1 时空库响应头仍为 C。peek 只允许发出前已入批的读共享结果，后到读进入新批次。

读屏障失败或等待超时属于可返回的运行/请求失败，不得降级为旧视图读取；屏障已成功却无法观察到承诺的完整视图时，是系统一致性不变量破坏，必须 fail-fast，不得返回旧数据。目标水位尚未追上是正常等待，不是不变量破坏。

## MVCC 命令与业务结果

- 每个有效写事务最多产生一个 keyspace change，消费提案携带的显式 r 作为写版本；revision 使用 `i64`，号码来自 Scheduler 全局发号，可以稀疏。Txn compare 失败和对不存在 key 的删除是有效业务执行：不创建 MVCC 版本，但同样以 r 推进 Region 水位 F 并在响应中返回 r。携带 r≤F 的 Txn 是 `RevisionReject`：不求值 compare、不修改 MVCC、不推进 F，日志应用进度照常推进。
- 单个 Txn 只作用于一个 key：非法的业务形状组合由客户端在发出数据 RPC 前独占拒绝，服务端不重复矩阵校验；无法正规化为单资源视图的请求以类型化领域拒绝 `UnrepresentableRange` 返回，不假定可执行、不降级为默认命令。MVCC 不重复校验单 key 约束，也不校验 revision 数值上限；溢出在 Scheduler 计算时 fail-fast，MVCC 不重复该检查。
- MVCC 不发号、不感知 Raft term 或网络；`State`/`KeyIndex` 完全隐藏在 `mvcc/` 内部，模块根导出 `MvccStateMachine`（独占 writer）与 `MvccView`（不可变读取视图）。MVCC 无发布职责，完整 `AppliedView`（含水印）由 raft 层发布。

## Raft 日志落盘与回调

`RaftLogStore::append` 只有在约定的同步日志写入成功后，才能向 OpenRaft 的落盘回调报告成功；每次调用的回调恰好完成一次，不能先报告成功再返回写入失败。破坏该回调时序或重复/遗漏回调属于存储适配不变量破坏，须 fail-fast；实际 DB I/O、编码或解码失败经 OpenRaft 规定的 `StorageError` 等错误出口传播，不能当作不变量 panic。

## 逻辑快照与原子安装

快照覆盖全部 MVCC revision（含墓碑），跨 resource 按全局 mod_revision 排序，通过 MVCC 根的不透明视图导出并恢复索引；raft 不访问 State/KeyIndex。构建点的 MVCC、水位、完整 LogId 与 membership 必须一致。构建在独立任务执行，只有 last_log_id 更新才替换 current；日志策略触发快照后由 OpenRaft 驱动 purge。

接收临时文件随句柄释放删除，current 正式文件不随读取句柄释放删除。安装按 decode/校验 → 内存重建 → rename 与同步持久化 → 原子替换并发布完整 AppliedView 的顺序执行；任何失败都不得部分发布。安装后应用进度、membership 和后续 append 保持一致。region 快照目录非空由 SnapshotStore 返回具名启动错误；fresh-start 不加载旧快照。

## 共享 RocksDB 机制与 Column Family

同步 RocksDB 机制（按声明打开、全部 CF 禁用压缩、同步批量写、pinned 点查、迭代）由共享机制 crate 独立拥有；Server 的 `meta`/`log` CF、Scheduler 的 `meta` key layout 等业务 schema 归各自业务模块。业务模块必须以编译期常量显式使用具名 CF，不使用引擎 default CF；共享 crate 不重复校验调用方常量。打开后声明的具名 CF handle 缺失是内部装配不变量破坏，必须在发现处 fail-fast。真实引擎打开/读写失败返回原始错误并保留来源，即使发生在受信装配流程中也是运行失败而非不变量 panic。

## 受信部署前提

运行拓扑为 N Store 承载同一 Region，最终 N voter；默认与验收 N=3，N=1 保留。Server 仅经 Scheduler 动态装配：cluster 身份来自 GetMembers，Store/Region/peer 身份由统一 Allocator 分配并全局 claim，不固定 Region 1。Region 范围固定 `[/registry/, /registry0)`，epoch 固定 `(1,1)`。

client 与 peer socket 必须在任何 Scheduler 副作用前 bind。每个 Store 注册真实 client/peer 通告地址；唯一 bootstrap 节点有界等待恰好 N Store，一次分配 Region 与全部 peer，按 store 排序配对。其他节点从 Scheduler 发现自身 peer 与完整拓扑。AlreadyBootstrapped 时校验既有 Store 集合、范围与 epoch；匹配则采纳既有映射，不匹配具名失败，不覆盖已有记录。Scheduler 使用 N peer Bootstrap 持久记录，旧单 peer 格式明确拒绝，peer/store 唯一且已注册、有效 ID 严格小于 issued_end。

peer listener 先于 Raft 实例创建/入站登记开始服务，独立注册表先于 Peer::start 可入站；未知 Region 返回可重试拒绝，不隐式创建副本。peer 服务异常退出必须传播到节点终止；shutdown 收束监听与任务。客户端监听按角色门禁：leader 等首次 RegionHeartbeat ACK；follower 在成员收敛后监听；leader 在 ACK 前失势按 follower 路径继续，不死等本地 ACK。

RegionHeartbeat 只由当前 leader 发送，发送前复核 current_leader；完整 peers、leader store、replication progress 与真实 AppliedView 水位一起上报，progress 不包含自身。leader/term 变化触发首报；follower 不覆盖 Scheduler 的 leader 视图。StoreHeartbeat 与 RegionHeartbeat 均消费响应；运行期断流固定 1 秒退避，连续失败 5 次终止节点，数据面不以陈旧状态静默服务。

校验职责：数据面是可信自研客户端的原生调用面。业务参数正确性——空 key、负 revision/limit/compare、资源范围支持形状、CAS 四模板与不支持选项——由客户端在发出数据 RPC 前建立，其协议合同见 [API 子集](api-subset.md)。服务端保留执行安全层面的门禁：wire 必需字段与数值可表示性、cluster、Region、epoch、当前 Region 全范围、CAS compare、admission、读屏障与 FutureRevision；这些门禁依赖接收方实时状态，客户端检查不能替代。

本轮要求 Scheduler、Store 数据与快照目录 fresh-start；Store 数据目录不存在或为空由部署方保证，非空数据目录启动失败形态未定义；region 快照目录的非空拒绝按上文执行。MVCC 重启不恢复业务数据，不支持节点重入、旧数据迁移或滚动升级。Scheduler 元数据自身恢复合同保持独立，不赋予 Store 恢复能力。

这些是当前能力范围与受信前提；目录创建、数据库打开及 Raft 启动失败仍属于应传播的运行错误。

Raft 单条日志完整编码后的请求负载由调用方保证不超过 16 MiB；该上限包含协议信封，是受信负载前提，不新增越界时的容错、退避或恢复路径。可拆分的多日志 append 请求按实际编码总长产生 PayloadTooLarge 与 entries hint。
