# ADR-060：Scheduler 生命周期终止信号、拓扑规则归属与无收益状态删除

## 状态

已接受（2026-10-21，实施后补记；实施由用户指令授权 agent 执行）

## 日期

2026-10-21

## 上下文

2026-10-21 的 Scheduler 架构审查（`scheduler-architecture-review-2026-10-21.md`，经逐条核实属实）确认了四类问题；本 ADR 覆盖其中三项 scheduler 侧决策。核实关键证据（自包含摘录）：

1. **正常关闭不通知长流（P1）**。`serve_with_incoming_shutdown` 只完成 tonic 的关闭信号；TSO/RegionHeartbeat 流任务只订阅 `FatalState`。真实复现：建立 TSO 长流 → 向 Scheduler 发 SIGINT → 3 秒后 `serve` 未完成 → 原流上再次 peek 仍成功 → 客户端关闭输入后进程才退出。Store 侧 `TsoClient` 成功交换后保留流槽位长期复用（`server/src/scheduler/tso.rs` 的 `StreamExchange::drop`），因此该挂起在真实部署必然出现。另一不一致：RegionHeartbeat 输出用裸 `tx.send().await`，队列满时不响应 fatal，而 TSO 分支已 select fatal。
2. **bind 未设地址复用（P2）**。tokio `TcpSocket` 默认不设 `SO_REUSEADDR`；Linux 下端口存在 TIME-WAIT 连接时 bind 必然 EADDRINUSE，隔离 Scheduler 正常退出后立即原端口重启失败。
3. **Bootstrap 业务规则三处重复维护**。peers 非空/唯一、含 bootstrap store、固定范围、epoch (1,1) 同一规则在 Service 解码、Metadata 决策、MetaStore 恢复校验三处各写一遍；`same_peers` 在解码已排序后仍再分配再排序。未来修改合法拓扑时可能出现"运行时接受并持久化、重启却拒绝"的分歧。另有 `BootstrapInput` 平行携带 `region.id`+`region_id: IssuedId`、`peers[].id`+`peer_ids: Vec<IssuedId>` 双表示，迫使 Metadata 维护对应性检查。
4. **无收益状态（编译器证实）**。ID allocator 每批同步持久化 `issued_end`、重开从 `issued_end` 继续，`window/reserved_end` 不减少写盘、不决定起点、不改变对外号段——与 TSO 真正用持久化窗口免写盘的设计形成概念误读。`RegionRuntime` 的 `watermark/compact_revision/leader_last_log_index/progress` 与 `StoreEntry.heartbeat` 只写不读（`cargo build` 告警逐字证实），路由实际只消费 leader/leader_term。`PersistedBootstrapV1` 从未构造；`service.rs` 文件级 `#![allow(dead_code)]` 掩盖死码。

**范围裁定（用户，2026-10-21）**：本轮更改限定 `scheduler/`。审查 P1#2（Store 保留目录重启在 `PutStore` 遭 `AddressOccupied`，修复点在 server 启动编排）与 reviewer 对审提出的两项 server 侧发现移出本轮，登记为遗留（见 Spec §7）；曾实现的 server 侧方案已撤销。

约束：beta 阶段允许破坏性变更，不承诺持久化兼容；不改 wire 协议（proto 不动）；代码不新增注释；业务错误编码进 `ResponseHeader.error` 信封、实例级 fatal 用传输层不可用的既有错误边界不变。

## 决定

1. **单一终止信号，Server 统一触发。**
   - `FatalState` 保留为实例级终止状态的唯一持有者：既有 `poison()`（写首错 + 置 `poisoned` + 触发 watch）之外，新增 `close()`——只 `send_replace(true)` 触发 watch，不置 `poisoned`、不写 `error`；`ensure_serving()` 语义不变，正常关闭不伪装成 fatal。
   - `Server::serve` 在 shutdown future 与 fatal watch 任一完成后调用 `close()`，随后进入 tonic 收束；`serve` 返回前仍按既有优先级检查 `fatal.error()`。
   - `run_tso_stream`/`run_region_heartbeat` 的订阅者语义从"fatal"改为"已终止"（fatal 或正常关闭任一）：**输入等待**与**输出发送等待**都 select 终止信号；RegionHeartbeat 的裸 `send().await` 一并纳入，两条长流退出规则一致。**请求处理段（含硬提交）不 select**——保持"停止接受新工作"与"已开始硬提交完成"的区分，不取消持久化中途的提交任务。

2. **`reserve()` bind 前设 `SO_REUSEADDR`。**
   - 语义：TIME-WAIT 残留时可立即重绑原端口；已有活跃监听者仍被内核拒绝。不用 `SO_REUSEPORT`（允许多监听者，破坏唯一占有），不加 bind 重试（掩盖占用）。

3. **Bootstrap 拓扑规则唯一归属 `scheduler/src/topology.rs`。**
   - 新模块拥有 `BootstrapTopology`（store_id、region_id、start_key/end_key、epoch、peers）、`canonicalize_peers`（按 peer id 排序的规范序）与 `validate`（peers 非空、按 peer id 唯一且有序、peer store 唯一、含 bootstrap store、store/region/peer 三类 id 互异、固定范围 `/registry/`–`/registry0`、epoch (1,1)），及范围/epoch 常量。
   - 分层职责：Service 只做 wire 必填字段、数值/地址解码与发号证明核验（`require_issued`），解码后调用 `canonicalize_peers` + `validate`；Metadata 只做注册状态、claim、bootstrap 竞争决策（`plan_bootstrap` 不再复验形状）；MetaStore 恢复时把 `PersistedBootstrapV2` 还原为 `BootstrapTopology` 后复用同一 `validate`，持久化专属检查（id ≤ issued_end、store 注册关系、地址格式与跨 store 唯一）留在 MetaStore。
   - 请求校验与恢复校验都保留，但规则只定义一次。

4. **`BootstrapInput` 改证明绑定形态。**
   - 结构改为 `{ store_id: StoreId, region_id: IssuedId, start_key, end_key, epoch, peers: Vec<IssuedPeer{id: IssuedId, store_id: StoreId}> }`；证明即身份，不再平行维护两份 id 列表，Metadata 的对应性检查删除；`RegionRecord` 由 Metadata 从证明单一构造（`BootstrapTopology::from_input`）。
   - 心跳侧删除 `same_peers`：解码排序在先、记录构造规范在先，成员比较改为 `Vec<PeerRecord>` 直接相等。

5. **删除无收益状态。**
   - ID allocator：`AllocatorRecord` 只留 `issued_end`（8 字节大端编码；旧 16 字节记录按损坏拒绝，不做迁移），`Allocator`/`Config`/`config.toml` 删 `id_window`。发号协议不变：每批先同步持久化已发前沿，再发布内存状态与号段。
   - 运行态：`RegionRuntime`/`RegionHeartbeat` 删 `watermark/compact_revision/leader_last_log_index/progress`（wire 字段保留、服务端忽略、不再校验数值）；`StoreStats` 类型与 `StoreEntry.heartbeat` 存储删除，`store_heartbeat` 只做 store 存在性校验并照常回 `scheduler_time`。
   - 删 `PersistedBootstrapV1` 结构体（`BOOTSTRAP_LEGACY_KEY` 拒载逻辑保留）；移除 `service.rs` 文件级 `#![allow(dead_code)]`。

## 考虑的替代方案

### 生命周期：为正常关闭另设独立 shutdown watch，流任务双订阅

优点：`FatalState` 命名与语义不用扩展。

拒绝原因：每条流两个 receiver、每个 select 多一臂；"fatal 与正常关闭对流任务等价（都该结束）"这一事实被拆成两处表达，退出规则再次发散——正是本次修复的病根。

### 生命周期：select 覆盖整个请求处理（传播取消到硬提交）

优点：关闭最快。

拒绝原因：违背"已开始硬提交完成"边界——取消 `spawn_blocking` 持久化中途任务会留下已扣号未落盘或半提交状态；审查建议与错误边界裁定均要求保留该区分。

### 生命周期：依赖 tonic graceful shutdown 自身的流排空

优点：零改动。

拒绝原因：即审查证实的现状——graceful 等待既有流结束，而客户端（Store TSO 槽位复用）不关闭流，进程永不退出。

### 端口：`SO_REUSEPORT` 或 bind 重试

优点：REUSEPORT 永不因占用失败；重试实现简单。

拒绝原因：REUSEPORT 允许双活跃监听者进程并存，破坏端口唯一占有语义；重试把确定性占用错误变成时序赌博，且与两阶段启动（先 reserve 后 serve）语义冲突。

### 归属：规则继续由 Service/Metadata/MetaStore 各自维护，仅对齐文案

优点：无新模块、无迁移。

拒绝原因：审查已证实三处重复是分歧源（运行时接受、重启拒绝）；对齐文案不消除多维护点。将规则上移到 proto 或独立 crate 亦被拒：这是 scheduler 内部领域不变量，不是 wire 合同。

### 证明绑定：保留平行列表，仅删 Metadata 的对应性检查

优点：改动更小。

拒绝原因：无双表示才无对应性可查；保留平行列表意味着不变量仍靠约定而非类型维持，未来新增字段又会长出第二份检查。

### 删除：保留 ID 窗口并改发号协议（窗口内免写盘）

优点：与 TSO 对称。

拒绝原因：为证明状态存在价值而改变协议，方向颠倒；ID 每批持久化已是正确且简单的语义，审查结论是删窗口而非用它。同理拒绝为 `watermark/progress` 等新增消费者（调度功能）——无当前用途的数据不应仅靠测试读取维持存在。

### 范围：连同 server 启动编排一并修复（Store 重启闭环）

优点：一次闭环审查的全部 P1/P2。

拒绝原因：用户裁定本轮限定 scheduler；server 侧功能性更改已实施又撤销，遗留缺口与修复边界登记于 Spec §7，供后续批次直接采用。

## 后果

- scheduler 正常关闭在秒级完成（活跃长流下 3 秒内 `serve` 返回且两条流结束，回归 `test_shutdown_completes_with_open_streams`）；Scheduler 原端口可在 TIME-WAIT 下立即重开（`test_reserve_rebinds_over_time_wait_sockets`，经变异验证：去掉 `set_reuseaddr` 即失败）。
- `FatalState::subscribe()` 的接收者语义从"fatal"变为"已终止"；新增订阅者必须按此理解，`ensure_serving`/`error()` 仍仅反映 fatal。
- bootstrap 拓扑规则、`BootstrapTopology` 构造与恢复校验只存在于 `topology.rs` 一处；修改合法拓扑只需改一个函数并同步其单测。
- 持久化不兼容：旧 scheduler 数据目录的 16 字节 allocator 记录重开按损坏拒绝（beta 约定，无迁移路径）。
- wire 契约不变：proto 字段、信封错误编码、gRPC 状态映射保持；`watermark/progress` 等字段服务端忽略后，客户端仍可照常发送。
- 遗留：Store 保留目录重启的 `AddressOccupied` 砖死（审查 P1#2）与 reviewer 两项 server 侧发现（恢复分派需区分引导阶段、动态 peer 端点漂移致 membership 失配）不在本轮；`invariants.md` 的重启恢复要求在 server 侧尚未满足，`overview/request-flow` 相关表述与不变量的冲突随之遗留。
- 目标行为、文件级变更、验收与证据见 [Spec](../../spec/scheduler-lifecycle-and-domain-cleanup.md)。
