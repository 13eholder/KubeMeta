# 系统不变量与错误边界

**裁定日期**：2026-09-23；2026-10-11 补充 region_id／peer_id 身份边界。
**适用范围**：当前单节点、单 voter 的 Multiple-Raft 骨架；本文件只记录已明确裁定的约束，不预先规定尚未讨论的写入回执或其他内部状态约束。

## 优先级与分类

本文记录的已裁定系统不变量优先于其他架构文档、历史 Stage 记录、现有实现与测试中相冲突的表述。发现冲突时，以本文判断预期行为，报告并修正文档、代码和测试；现有代码的行为不能反向批准不变量的例外。更改不变量须先取得用户的新裁定并更新本文。

- **不变量破坏**：受信的系统内部装配或状态出现不允许的形态，必须 fail-fast，不以可恢复的 `Result` 交由调用方继续处理。
- **请求失败**：外部请求未满足路由条件，或者 Peer 检测到 Region 不匹配，返回可由调用方捕获的类型化错误，不以 fail-fast 代替。
- **运行失败**：目录、数据库、Raft 初始化等操作真实失败时，传播错误并保留原因；不能因为其发生在受信装配流程中就当作不变量破坏。
- **受信前提**：部署方负责满足；不是系统已经验证的保证，也不因本文引入新的启动校验或恢复承诺。

这里的 fail-fast 是指不把不变量破坏降级为可继续处理的错误；本文不另行规定所有构建模式下的进程退出机制。

## Store 描述与 Peer 登记

一个 Store 对同一 Region 至多有一个描述、一个已登记 Peer。Region ID 必须有效：不能为 `0` 或 `u64::MAX`；描述必须是非空的有限半开区间 `[start, end)`，满足 `start < end`，同一 Store 的各 Region 区间不得重叠。Store 描述通过 `StoreMeta::add_region` 建立，在移入共享 `GlobalCtx` 后不可变。

- 重复添加同一 Region、重复登记同一 Region 的 Peer、非法 Region ID、非法或重叠的描述，均是内部装配不变量破坏，必须 fail-fast。
- `Router::register` 的登记唯一性和 `StoreMeta::add_region` 的描述唯一性遵循同一规则；不能将其中一个实现为可继续服务的拒绝分支。
- 描述已发布后的代码不得修改 Region 身份或范围；已登记的 Peer 必须对应其 Store 的描述。
- region_id 与 peer_id 是不同身份，不得交叉比较或互相代替。受信元数据中的 peer_id 与实际选中/已登记 Peer 的 peer_id 必须一致；一旦发现不一致，说明元数据或内部装配违反不变量，必须在发现处 fail-fast，不返回普通 `PeerMismatch` 请求错误，不交给客户端刷新缓存、重试或映射为 etcd 错误。

节点装配顺序：先在尚未共享的 `StoreMeta` 中建立 Region 描述，再移入共享 `GlobalCtx`，之后由调用方依次执行 `NodeStorage::create_peer(region_id)`、`Peer::start()`、`NodeStorage::add_peer`。create_peer 只为已描述 Region 构造 Peer，不隐式启动或等待就绪；start 成功后才登记。创建 Peer 与新增 Region 描述不另行拆分为新的发布流程；`create_peer` 收到未描述的 Region ID 是内部装配违反前提，应 fail-fast。真实 Raft 创建/就绪失败分别经 create_peer/start 返回带来源的运行错误，不因前提断言而吞没。

## 请求 Region 与 Peer 错误

自研客户端显式指定 Region。请求指定的 Region 未注册时，Router 精确匹配失败并返回可捕获错误；这不表示 Store 描述或登记不变量已被破坏。当前 gRPC 行为是 `Unavailable`，包括缺失、`0` 或未注册的 Region；本文不把该行为扩展为长期协议兼容性承诺。

Peer 收到的 `route.region_id` 与自身 Region ID 不一致时返回可由外界捕获的 `RegionMismatch`，不得 fail-fast；这里仅比较 region_id，不比较 peer_id，也不把副本身份不一致归入本错误。当前 Service 将其映射为 gRPC `Internal`。当前 Router 按同一 `meta.region_id` 查找 Peer 并传递该 `meta`，因此正常派发不会自行制造此错误；Peer 的请求错误出口仍须保留。

## 读屏障与发布视图

同一 Region 的线性读在 `ensure_linearizable` 成功后加载完整 `AppliedView`，其 `last_applied` 不得落后于读屏障返回的 `read_log_id`；只有确认水位满足后才允许扫描同一视图中的 MVCC 数据。Raft 状态机在 apply 批次末发布包含 MVCC 视图、应用进度和 membership 的完整视图，发布必须先于 apply 返回；Blank、Membership 和未改变 keyspace 的 Txn 也须推进并发布应用进度。比较的是 Raft 应用进度，不是 MVCC revision，且不得跨 Region 比较。

读屏障失败或等待超时属于可返回的运行/请求失败，不得降级为旧视图读取；屏障成功后发布视图落后于其水位则是系统一致性不变量破坏，必须 fail-fast，不得返回旧数据或伪装为普通 `Unavailable`。

## MVCC 命令与业务结果

当前受支持的 Txn 在 Command 转换时确定为只操作一个 key；MVCC 不重复校验“一次写事务最多一个 keyspace change”。Txn compare 失败和对不存在 key 的删除按现有业务结果处理，不作为系统错误，也不推进业务 revision。revision 的数值上限本轮不考虑，不为此新增校验、错误分支或容量处理承诺。

## Raft 日志落盘与回调

`RaftLogStore::append` 只有在约定的同步日志写入成功后，才能向 OpenRaft 的落盘回调报告成功；每次调用的回调恰好完成一次。不能先报告成功再返回写入失败。破坏该回调时序或重复/遗漏回调属于存储适配不变量破坏，须 fail-fast；实际 DB I/O、编码或解码失败则经 OpenRaft 规定的 `StorageError` 等错误出口传播，不能当作不变量 panic。日志落盘回调的成功不扩大当前尚未实现的 MVCC 重启恢复承诺。

## 受信部署前提

当前运行范围是单节点、单 voter；生产固定一个 Region 1，范围为 `[/registry/, /registry0)`。启动前数据目录不存在或为空，由部署方保证。系统目前不承诺非空目录启动、MVCC 恢复或重启后恢复业务状态；日志落盘不等于已实现恢复。

这些是当前能力范围与受信前提，不是由系统运行时校验所建立的不变量。即使部署前提满足，目录创建、数据库打开及 Raft 启动失败仍属于应传播的运行错误。

## 与当前实现的差异

描述先行、共享后不变、`create_peer` 只消费已描述 Region、就绪后经 `add_peer` 独立登记，以及重复/非法 Region 与重复 Peer 登记 fail-fast 等行为均为现行实现（2026-09-29 生命周期改造已落地并验证：fmt/clippy 干净、lib 50 过、集成 7 过、workspace 全过；生产函数内无 `cfg(test)` 钩子，确定性时序由实现结构与代码审阅保证——2026-09-29 用户裁定）。

现行启动架构：crate 根 `start` 编排固定描述 → `server::reserve` 端口预留 → `node::bootstrap`（每 Region 一个独立 task，提交前记录固定 10 秒 deadline，覆盖排队至登记；首个普通失败/超时请求取消其余 task 后立即返回，不等待收尾）→ `Server::new` 组装 → `serve` 才 listen。raft 在模块内部由 `create_raft` 构造单组组件并返回封装同源 Raft/reader 的 RaftGroup；Peer 持有组句柄，由独立 `Peer::start` 调用 `start_single_voter(&group, store_id)` 初始化并等待就绪。`NodeStorage::create_peer` 只构造；bootstrap_region 显式执行创建 → start → 登记，创建与启动共用原组 deadline，不按步骤重置；node 不拼装内部组件。Server 仅持有网络与已就绪 NodeStorage；`BindError` 已删除，错误归属为 `StartupError`/`BootstrapError`/`RaftStartError`/`io::Error`。取消返回不保证任务退出、内部 Raft 任务关闭、资源释放或初始化回滚。

2026-10-11 用户进一步裁定：受信 peer_id 与实际 Peer 身份不一致属于元数据/装配错误，必须 fail-fast；RegionMismatch 只比较 region_id。本次只补充身份与错误性质规则，未给现行 Peer 添加独立 peer_id 字段或新增运行检查，也不引入 PeerMismatch RPC 变体。独立副本身份引入时必须落实该内部一致性门禁，不能声称当前已具备尚未实现的检查。
