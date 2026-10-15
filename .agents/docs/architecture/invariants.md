# 系统不变量与错误边界

**最后核实**：2026-10-17
**适用范围**：当前单节点、单 Store、单 voter 的 Multiple-Raft 骨架。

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
- region_id 与 peer_id 是不同身份，不得交叉比较或互相代替。peer_id 是 Region 副本在 Raft 中的身份（OpenRaft NodeId 与唯一 voter）；store_id 只标识承载节点，不作为 NodeId 或 voter 成员。Region 描述中的 peer_id、Peer 持有的 peer_id 与 Raft metrics 报告的身份必须三方一致；该门禁在 Peer 构造、start 成功返回前与 Router 登记前三个阶段执行，任一错配说明元数据或内部装配违反不变量，必须在发现处 fail-fast，不返回普通请求错误。

节点装配顺序：先在尚未共享的 `StoreMeta` 中建立完整 Region 描述（含 peer_id），再移入共享 `GlobalCtx`，之后由调用方依次执行 `NodeStorage::create_peer(region_id)`、`Peer::start()`、`NodeStorage::add_peer`。create_peer 只为已描述 Region 构造 Peer（peer_id 取自描述），不隐式启动或等待就绪；start 以该 peer_id 初始化唯一 voter，成功后才登记。`create_peer` 收到未描述的 Region ID 是内部装配违反前提，应 fail-fast；真实 Raft 创建/就绪失败分别经 create_peer/start 返回带来源的运行错误，不因前提断言而吞没。

## 请求 Region 与 Peer 错误

自研客户端显式指定 Region。请求指定的 Region 未注册（含缺失、`0`）时，Router 精确匹配失败，返回可捕获的 `RegionNotFound`（`ResponseHeader.error` 信封，gRPC OK）；这不表示 Store 描述或登记不变量已被破坏。

Peer 收到的 `route.region_id` 与自身 Region ID 不一致时返回可捕获的 `RegionMismatch`；仅比较 region_id，不比较 peer_id，副本 peer_id 一致性按上一节的三方门禁 fail-fast。当前 Router 按同一 `meta.region_id` 查找 Peer 并传递该 `meta`，正常派发不会自行制造此错误；Peer 的请求错误出口保留。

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

## 共享 RocksDB 机制与 Column Family

同步 RocksDB 机制（按声明打开、全部 CF 禁用压缩、同步批量写、pinned 点查、迭代）由共享机制 crate 独立拥有；Server 的 `meta`/`log` CF、Scheduler 的 `meta` key layout 等业务 schema 归各自业务模块。业务模块必须以编译期常量显式使用具名 CF，不使用引擎 default CF；共享 crate 不重复校验调用方常量。打开后声明的具名 CF handle 缺失是内部装配不变量破坏，必须在发现处 fail-fast。真实引擎打开/读写失败返回原始错误并保留来源，即使发生在受信装配流程中也是运行失败而非不变量 panic。

## 受信部署前提

当前运行范围是单节点、单 Store、单 voter。生产装配只有一种受信形态：Server 经 Scheduler 元数据装配。cluster_id 来自 Scheduler 的 GetMembers；store_id、region_id、peer_id 由 Scheduler 统一 Allocator 分配并完成全局 claim，region_id 取分配到的任意有效值（非 0、非 `u64::MAX`），不得固定或改写为 1。Region 范围固定 `[/registry/, /registry0)`，epoch 固定 `(1,1)`。生产路径不保留固定 Region 装配与自动退回固定 Region 1 的分支；固定元数据的显式装配只存在于 crate 内单元测试。

启动分两阶段：先 bind client socket 但不 listen（端口冲突先于任何 Scheduler 副作用暴露），随后执行 Scheduler 发现/分配/注册/Bootstrap、建立完整且共享后不可变的 `StoreMeta`、create/start/add Peer，从真实 Peer 状态产生首次 RegionHeartbeat 并等待成功 ACK，收到 ACK 后才 listen 并对外服务 KV。Scheduler 已有 Bootstrap 记录说明本次装配与既有元数据冲突，是违反不变量，立即 panic!，不猜测恢复身份、不覆写已获胜记录。peer_url 只是须与 client_url 不同的合法登记字段：不建立 Peer listener、不发 Raft 网络 RPC。

心跳监督：心跳内容来自真实运行状态（Region/peer 身份与 Raft 进度取自 Peer/Raft 快照，Store 容量类数据来自 Server 与配置层面），两条流都必须消费响应；运行期断流以固定 1 秒退避重连，连续失败 5 次即 panic!，由 Server 观测后传播到进程终止，数据面不继续以陈旧状态静默服务。

校验职责：数据面是可信自研客户端的原生调用面。业务参数正确性——空 key、负 revision/limit/compare、资源范围支持形状、CAS 四模板与不支持选项——由客户端在发出数据 RPC 前建立，其协议合同见 [API 子集](api-subset.md)。服务端保留执行安全层面的门禁：wire 必需字段与数值可表示性、cluster、Region、epoch、当前 Region 全范围、CAS compare、admission、读屏障与 FutureRevision；这些门禁依赖接收方实时状态，客户端检查不能替代。

Store 启动前数据目录不存在或为空，由部署方保证；非空 Store 数据目录启动不支持，失败形态未定义。MVCC 为内存状态，重启不恢复业务数据，日志落盘仅为 Raft 持久化。Scheduler 自身元数据目录的恢复合同不改变这些 Store/Raft/MVCC 前提。

这些是当前能力范围与受信前提；目录创建、数据库打开及 Raft 启动失败仍属于应传播的运行错误。
