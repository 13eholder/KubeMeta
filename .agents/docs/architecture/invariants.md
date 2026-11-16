# 系统不变量与错误边界

**最后核实**：2026-12-10
**适用范围**：静态 N Store（默认 N=3，保留 N=1 单节点测试配置）、单全范围 Region、N voter Multiple-Raft 骨架；首次集群启动由 Scheduler 协同首建，同一 Store 保留本地 data/snapshot 目录时支持进程重启恢复。

## 优先级与条款类别

本文记录的已裁定系统不变量优先于其他架构文档、历史记录、现有实现与测试中相冲突的表述。发现冲突时，以本文判断预期行为，报告并修正文档、代码和测试；现有代码的行为不能反向批准不变量的例外。更改不变量须先取得用户的新裁定并更新本文。

每条裁定按处理方式分三类，标签即处理模式：

- **[不变量]**：受信的系统内部装配或状态出现不允许的形态。在发现处 fail-fast，不把破坏降级为可恢复 `Result` 交由调用方继续处理；进程退出机制随构建模式决定。
- **[错误边界]**：外部请求失败或真实运行失败。返回可捕获的类型化错误或传播真实来源，不以 fail-fast 代替；具体处理模式由[错误处理约定](../conventions/error-handling.md)裁定。
- **[前提]**：由部署方或可信客户端负责满足。系统不为其引入额外的启动校验、容错或恢复路径。

## Store 描述与 Peer 登记

- [不变量] 一个 Store 对同一 Region 至多有一个描述、一个已登记 Peer。Region ID 不为 `0` 或 `u64::MAX`；描述是非空的有限半开区间 `[start, end)` 且 `start < end`，同一 Store 各区间不重叠。重复添加、重复登记、非法 ID、非法或重叠描述均是装配不变量破坏；`Router::register` 的登记唯一性与 `StoreMeta::add_region` 的描述唯一性同受此约束，不得实现为可继续服务的拒绝分支。
- [不变量] Store 描述经 `StoreMeta::add_region` 建立，移入共享 `NodeContext` 后不可变；已发布描述不得修改 Region 身份或范围，已登记 Peer 必须对应其 Store 描述。
- [不变量] `region_id`、`peer_id`、`store_id` 是不同身份，不交叉比较或互相代替；`peer_id` 是 Region 副本在 Raft 中的身份（OpenRaft `NodeId` 与 voter），`store_id` 只标识承载节点。`peer_id` 在 Region 描述、Peer 持有值与 Raft metrics 三方一致，于 Peer 构造、`start` 返回前、`Router::register` 前三阶段核对；完整成员映射包含每个 peer 对应的 store，不只比较 voter ID。
- [不变量] 完整成员描述中本地 Peer 的承载 Store 必须与节点 Store 身份一致，在发布描述前核对。
- [不变量] 不为未描述 Region 创建 Peer，不重复入站登记。
- [前提] 生产装配的成员描述来自真实 Scheduler 协同首建拓扑；crate 内显式测试装配可使用既定成员描述。
- [错误边界] 真实创建、初始化与就绪失败保留运行错误来源。

## 持久元数据与启动

- [不变量] 已有 Region 描述或 Raft 数据时，其所需的 Store 及关联 Region/peer 身份必须齐备；成功读取后发现必要身份缺失即 fail-fast，不重新分配身份、不补造描述，不降级为可捕获的启动拒绝。
- [不变量] 先同步持久化 Store 身份与完整 Region/peer 元数据，再启动对应 Raft 组。元数据已落盘而 Raft 尚未初始化是允许的中间状态；启动沿用已有身份和描述，不能仅因 Region 记录存在就认定 Raft 已初始化；只有 `!is_initialized()` 且本地副本为 `peers[0]` 时执行 `raft.initialize(all_peers)`。
- [不变量] 网络地址属于运行态，由本次配置、实际 bind 与当前注册/发现提供；Store 身份、Region 元数据、Scheduler 硬元数据以及 Raft membership 日志和快照均不持久化网络地址。持久成员映射保留 peer/store 身份，复制连接通过 `AddressBook` 使用当前运行地址并在连接/超时失败时驱逐重查。
- [错误边界] 身份与 Region 元数据的真实 I/O、编码或解码失败保留来源并传播，不解释为记录缺失。
- [错误边界] Raft 组启动、复制入口可达、成员成形与业务入口开放分阶段可见，不提供跨 Store 原子开门。过渡期间连接不可用、目标 Peer 尚未 `stage`/`ready` 或 leader 未确定，可正常返回相应错误；客户端及 Raft 调用方按既有结果确定性与原预算重试，已发送写的结果未知仍禁止自动重放。
- [前提] 开发期只采用当前实现的元数据模型与 RPC 协议，代码及全部消费方同步切换；不设置历史格式或历史请求的兼容、识别、专用拒绝或迁移流程。当前数据的真实损坏与当前请求的执行安全门禁按各自错误边界处理。

## 请求 Region 与 Peer 错误

- [错误边界] 请求指定的 Region 未注册（含缺失、`0`）→ 可捕获 `RegionNotFound`（`ResponseHeader.error` 信封，gRPC OK）；这是请求失败，不表示描述或登记不变量被破坏。不存在 `0` 号默认 Region。
- [错误边界] Peer 收到的 `route.region_id` 与自身 Region ID 不一致 → 可捕获领域错误 `RegionMismatch`（仅比较 `region_id`，`peer_id` 一致性由三方门禁承担）；它与 `EpochMismatch`、`KeyOutOfRegion` 等服务端内部路由与范围拒绝在 wire 信封层统一编码为 `RouteMismatch`（协议合同见 [API 子集](api-subset.md)）。
- [错误边界] 取号后、Raft admission 前的本地非 leader 检查与读屏障的 `ForwardToLeader` → 类型化 `NotLeader`，携带可得的 leader peer/store 信息供客户端重路由，该拒绝确定未生效；写回执的 `ForwardToLeader` → `OutcomeUnknown`，携带同种 leader hint，不能按确定失败重放。回执丢失与 admission 后超时同样是结果未知。

## 全局 revision 发号

- [不变量] 业务 revision 唯一由 Scheduler 的 TSO 发号：有符号 `i64`，与元数据 ID 分配相互独立。Scheduler 维护逻辑当前值 C 与同步持久化的包含端点上界 H，保持 `C <= H`；扩容窗口先落盘持久化，再发布内存状态并应答。
- [不变量] 候选号码超出 `i64` 表示范围时在计算时 fail-fast，发生在持久化提交、内存发布和响应之前；不使用回绕、饱和或普通耗尽错误代替。
- [不变量] 号码一经发出不可回收：调用方取消、响应丢失、窗口重开造成的空洞是合法状态，revision 与数据修改次数解耦。
- [不变量] Peer 直接经 `NodeContext.scheduler`（`TsoStream`）发号并受 `deadline` 约束；网络通信失败或超时返回 `SchedulerError` 并由 Peer 映射为 `NotAdmitted` / `ReadUnavailable`。任何路径不得回退本地发号、复用缓存 peek 或以旧视图继续提供线性读。
- [前提] 上界持久化独立于 Store 的恢复能力，只保证已发号码不复用；新建 Scheduler 的 `C = 1`，正常重开设置 `C = H` 并废弃剩余窗口，Scheduler 元数据恢复合同保持独立。

## 读屏障与发布视图

- [不变量] Region 水位 F 由 Raft 状态机唯一拥有，初始为 0；有效 Txn（含无数据变更的执行）以携带的 r 推进 F；`Advance(T)` 将 F 更新为 `max(F, T)`，`T <= F` 是正常成功空操作。
- [不变量] F、MVCC 视图、完整 `LogId` 与 membership 在同一 `AppliedView` 中原子发布，发布先于 apply 返回；Blank、Membership 与水位日志同样推进并发布应用进度。应用进度的比较使用完整 `LogId`（含 leader 身份与 index），不跨 Region 比较。
- [不变量] 读屏障已成功却无法观察到承诺的完整 `AppliedView`，是系统一致性不变量破坏，fail-fast，不得返回旧数据；目标水位尚未追上是正常等待，不是不变量破坏。
- [错误边界] 读目标由本次新鲜 peek 的 C（最新读）或调用方指定的正 `R <= C`（历史读）确定；`R > C` → 可捕获 `FutureRevision`。屏障失败或等待超时 → `ReadUnavailable`，不降级为旧视图读取。
- [错误边界] 空库最新读同样以本次 peek 的 C 为目标并在 `F < C` 时执行真实 `Advance`；仅在 `C = 1` 时对应 `Advance(1)` 与响应 revision 1，废号使 `C > 1` 时空库响应头仍为 C。

## MVCC 命令与业务结果

- [不变量] 每个有效写事务至多产生一个 keyspace change，消费提案携带的显式 r 作为写版本；有效但无数据变更的执行不创建 MVCC 版本。
- [不变量] 携带 `r <= F` 的 Txn 是 `RevisionReject`：不求值 compare、不修改 MVCC、不推进 F，日志应用进度照常推进。
- [不变量] MVCC 不发号、不感知 Raft term 或网络，无发布职责；完整 `AppliedView` 由 raft 层发布。
- [错误边界] 无法正规化为单资源视图的请求以类型化领域拒绝 `UnrepresentableRange` 返回，不假定可执行、不降级为默认命令。
- [前提] 单 Txn 单 key 等业务形状由可信客户端在发出数据 RPC 前独占保证，服务端不重复矩阵校验；MVCC 不重复单 key 约束与 revision 数值上限检查，溢出由 Scheduler 计算时承担。

## Raft 日志落盘与回调

- [不变量] `RaftLogStore::append` 只有在约定的同步日志写入成功后才向 OpenRaft 的落盘回调报告成功；每次调用的回调恰好完成一次。先报告成功再返回写入失败、重复或遗漏回调，均是存储适配不变量破坏。
- [错误边界] 实际 DB I/O、编码或解码失败经 OpenRaft 规定的 `StorageError` 等错误出口传播，不当作不变量 panic。

## 逻辑快照与原子安装

- [不变量] 快照覆盖构建点全部 MVCC revision（含墓碑），构建点的 MVCC、水位、完整 `LogId` 与 membership 一致；构建在独立任务执行，只有 `last_log_id` 更新才替换 current。
- [不变量] 快照文件提交按 `sync` 文件 → `rename` → `sync` 目录的顺序；安装按 decode/校验 → 内存重建 → 文件持久化 → 原子替换并发布完整 `AppliedView` 的顺序执行，任何失败都不得部分发布；安装后应用进度、membership 和后续 append 保持一致。
- [不变量] 同一 Store 重启保留原有 `data_dir` 与 `snap_dir`，Raft Group 身份不变；StateMachine 在 `applied_state` 返回前从 current 快照恢复 MVCC、水位、`last_log_id` 和 membership 并发布 `AppliedView`，随后重放该快照之后的已提交日志。
- [错误边界] 当前快照元数据、格式、Region 或数据损坏时传播启动/存储错误，不以空状态继续。
- [前提] 启动扫描 Region 快照目录，清理未完成的 `incoming` 文件，从有效正式文件中选择完整 `LogId` 最新者恢复。

## 共享 RocksDB 机制与 Column Family

- [不变量] 打开后声明的具名 CF handle 缺失是装配不变量破坏，在发现处 fail-fast。
- [前提] 业务模块以编译期常量显式使用具名 CF，不使用引擎 default CF；共享机制 crate 不重复校验调用方常量。
- [错误边界] 真实引擎打开/读写失败返回原始错误并保留来源，即使发生在受信装配流程中也是运行失败而非不变量 panic。

## 受信部署前提

- [前提] 运行拓扑为静态 N Store 承载同一 Region，N voter；默认与验收 N=3（`bootstrap_peers = 3`），单节点测试可配 N=1。Region 范围固定 `[/registry/, /registry0)`，epoch 固定 `(1, 1)`，不固定 Region 1。
- [前提] Server 仅经 Scheduler 动态协同装配：`cluster_id` 来自 `GetMembers`，Store/Region/peer 身份由统一 `Allocator` 分配并在 Scheduler 凑齐 `bootstrap_peers` 个 Store 时原子生成权威 `Region`。
- [前提] client 与 peer socket 在任何 Scheduler 副作用前 `bind`；每个 Store 注册真实 client/peer 通告地址。
- [前提] 集群已首建后：属于该 Region 的 Store 调用 `Bootstrap` 幂等返回权威 `Region`，非成员调用返回 `AlreadyBootstrapped`；重启节点本地已有 `META_REGION_KEY` 时只校验 `IsBootstrapped` 并恢复本地快照/日志。
- [错误边界] 控制面心跳存活性：`StoreHeartbeat` 与 `RegionHeartbeatSession` 在遇到单次断流或 Scheduler 重启返回 `StoreNotFound` 时执行在线重连、重登运行地址并立即补报 Store 与本地 Leader Region 心跳以恢复软状态路由；当连续心跳/重连失败达到上限或收到不可恢复拒绝时返回 `NodeRuntimeError::Heartbeat` 终止节点，数据面不无限期以陈旧状态静默服务。
- [前提] 数据面是可信自研客户端的原生调用面：业务参数正确性由客户端在发出数据 RPC 前建立，协议合同由 [API 子集](api-subset.md)裁定；服务端保留依赖接收方实时状态的执行安全门禁（身份、Region/epoch、范围、admission、读屏障），客户端检查不能替代。
- [前提] 首次运行使用空业务状态；同一 Store 重启保留 `data_dir` 与 `snap_dir`，以恢复当前实现产生的 Raft 元数据、日志与快照。
- [前提] Raft 单条日志完整编码后的请求负载不超过 tonic 默认 4 MiB gRPC 消息上限（含协议信封）；不新增越界时的容错、退避或恢复路径。
- [错误边界] 受信前提不免除错误传播：目录创建、数据库打开及 Raft 启动失败仍是应传播的运行错误。
