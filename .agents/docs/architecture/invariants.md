# 系统不变量与错误边界

**裁定日期**：2026-09-23；2026-10-11 补充 region_id／peer_id 身份边界；2026-10-15 补充共享 RocksDB CF 装配边界。
**适用范围**：当前单节点、单 voter 的 Multiple-Raft 骨架。

## 优先级与分类

本文记录的已裁定系统不变量优先于其他架构文档、历史 Stage 记录、现有实现与测试中相冲突的表述。发现冲突时，以本文判断预期行为，报告并修正文档、代码和测试；现有代码的行为不能反向批准不变量的例外。更改不变量须先取得用户的新裁定并更新本文。

- **不变量破坏**：受信的系统内部装配或状态出现不允许的形态，必须 fail-fast，不以可恢复的 `Result` 交由调用方继续处理。
- **请求失败**：外部请求未满足路由条件，或者 Peer 检测到 Region 不匹配，返回可由调用方捕获的类型化错误，不以 fail-fast 代替。
- **运行失败**：目录、数据库、Raft 初始化等操作真实失败时，传播错误并保留原因；不能因为其发生在受信装配流程中就当作不变量破坏。
- **受信前提**：部署方负责满足；不是系统已经验证的保证，也不因本文引入新的启动校验或恢复承诺。

fail-fast 指不把不变量破坏降级为可继续处理的错误；不规定各构建模式下的进程退出机制。

## Store 描述与 Peer 登记

一个 Store 对同一 Region 至多有一个描述、一个已登记 Peer。Region ID 必须有效：不能为 `0` 或 `u64::MAX`；描述必须是非空的有限半开区间 `[start, end)`，满足 `start < end`，同一 Store 的各 Region 区间不得重叠。Store 描述通过 `StoreMeta::add_region` 建立，在移入共享 `GlobalCtx` 后不可变。

- 重复添加同一 Region、重复登记同一 Region 的 Peer、非法 Region ID、非法或重叠的描述，均是内部装配不变量破坏，必须 fail-fast。
- `Router::register` 的登记唯一性和 `StoreMeta::add_region` 的描述唯一性遵循同一规则；不能将其中一个实现为可继续服务的拒绝分支。
- 描述已发布后的代码不得修改 Region 身份或范围；已登记的 Peer 必须对应其 Store 的描述。
- region_id 与 peer_id 是不同身份，不得交叉比较或互相代替。受信元数据中的 peer_id 与实际选中/已登记 Peer 的 peer_id 必须一致；不一致说明元数据或内部装配违反不变量，必须在发现处 fail-fast，不返回普通请求错误。现行 Peer 尚无独立 peer_id 字段；独立副本身份引入时必须落实该一致性门禁。

节点装配顺序：先在尚未共享的 `StoreMeta` 中建立 Region 描述，再移入共享 `GlobalCtx`，之后由调用方依次执行 `NodeStorage::create_peer(region_id)`、`Peer::start()`、`NodeStorage::add_peer`。create_peer 只为已描述 Region 构造 Peer，不隐式启动或等待就绪；start 成功后才登记。`create_peer` 收到未描述的 Region ID 是内部装配违反前提，应 fail-fast；真实 Raft 创建/就绪失败分别经 create_peer/start 返回带来源的运行错误，不因前提断言而吞没。

## 请求 Region 与 Peer 错误

自研客户端显式指定 Region。请求指定的 Region 未注册（含缺失、`0`）时，Router 精确匹配失败，返回可捕获的 `RegionNotFound`（`ResponseHeader.error` 信封，gRPC OK）；这不表示 Store 描述或登记不变量已被破坏。

Peer 收到的 `route.region_id` 与自身 Region ID 不一致时返回可捕获的 `RegionMismatch`；仅比较 region_id，不比较 peer_id，副本身份不一致按上一节 fail-fast。当前 Router 按同一 `meta.region_id` 查找 Peer 并传递该 `meta`，正常派发不会自行制造此错误；Peer 的请求错误出口保留。

## 读屏障与发布视图

同一 Region 的线性读在 `ensure_linearizable` 成功后加载完整 `AppliedView`，其 `last_applied` 不得落后于读屏障返回的 `read_log_id`；只有确认水位满足后才允许扫描同一视图中的 MVCC 数据。Raft 状态机在 apply 批次末发布包含 MVCC 视图、应用进度和 membership 的完整视图，发布必须先于 apply 返回；Blank、Membership 和未改变 keyspace 的 Txn 也须推进并发布应用进度。比较的是 Raft 应用进度（完整 `LogId`，含 leader 身份与 index），不是 MVCC revision，且不得跨 Region 比较。

读屏障失败或等待超时属于可返回的运行/请求失败，不得降级为旧视图读取；屏障成功后发布视图落后于其水位则是系统一致性不变量破坏，必须 fail-fast，不得返回旧数据。

## MVCC 命令与业务结果

- 每个写事务最多产生一个 keyspace change；revision 使用 `i64`，与 keyspace change 一一对应，仅随 keyspace change 推进。Txn compare 失败和对不存在 key 的删除按业务结果处理，不作为系统错误，也不推进业务 revision。
- 当前受支持的 Txn 在 Command 转换时确定为只操作一个 key；MVCC 不重复校验该约束。revision 数值上限不校验。
- `State`/`KeyIndex` 完全隐藏在 `mvcc/` 内部，模块根导出 `MvccStateMachine`（独占 writer）与 `MvccView`（不可变读取视图）。MVCC 无发布职责，完整 `AppliedView` 由 raft 层发布。

## Raft 日志落盘与回调

`RaftLogStore::append` 只有在约定的同步日志写入成功后，才能向 OpenRaft 的落盘回调报告成功；每次调用的回调恰好完成一次，不能先报告成功再返回写入失败。破坏该回调时序或重复/遗漏回调属于存储适配不变量破坏，须 fail-fast；实际 DB I/O、编码或解码失败经 OpenRaft 规定的 `StorageError` 等错误出口传播，不能当作不变量 panic。

## 共享 RocksDB 机制与 Column Family

同步 RocksDB 机制（按声明打开、全部 CF 禁用压缩、同步批量写、pinned 点查、迭代）由共享机制 crate 独立拥有；Server 的 `meta`/`log` CF、Scheduler 的 `meta` key layout 等业务 schema 归各自业务模块。业务模块必须以编译期常量显式使用具名 CF，不使用引擎 default CF；共享 crate 不重复校验调用方常量。打开后声明的具名 CF handle 缺失是内部装配不变量破坏，必须在发现处 fail-fast。真实引擎打开/读写失败返回原始错误并保留来源，即使发生在受信装配流程中也是运行失败而非不变量 panic。

## 受信部署前提

当前运行范围是单节点、单 voter。生产装配存在两种受信形态：standalone Server 固定一个 Region，region_id 为 1，范围为 `[/registry/, /registry0)`；经 Scheduler 元数据装配的部署以 Bootstrap／RegionHeartbeat 发布的 Region 描述为准，region_id 为统一 Allocator 已消费并完成全局 claim 的任意有效值（非 0、非 `u64::MAX`），不得改写为 1。两种装配形态不得在同一部署混用；两者都保持单 Store、单 voter 和有限固定范围。

Store 启动前数据目录不存在或为空，由部署方保证；非空 Store 数据目录启动不支持，失败形态未定义。MVCC 为内存状态，重启不恢复业务数据，日志落盘仅为 Raft 持久化。Scheduler 自身元数据目录的恢复合同不改变这些 Store/Raft/MVCC 前提。

这些是当前能力范围与受信前提；目录创建、数据库打开及 Raft 启动失败仍属于应传播的运行错误。
