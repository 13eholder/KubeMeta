# Spec：Scheduler 生命周期终止、拓扑规则归属与无收益状态删除

**版本**：1
**日期**：2026-10-21
**状态**：已实施并通过验收（实施由用户指令授权 agent 执行；证据为本轮真实运行结果）。

上游决定见 [ADR-060](../docs/adr/ADR-060-scheduler-lifecycle-termination-and-domain-ownership.md)。

## 1. 目标、用户与完成定义

Scheduler 的正常关闭与 fatal 经单一终止信号收束全部长流；bootstrap 拓扑合法性规则收敛到唯一归属并由请求与恢复两条路径复用；删除已证实无收益的窗口与无消费者运行态。三项都只动 `scheduler/`，不改 wire 协议与错误信封语义。

用户：scheduler/server 维护者、后续修复 Store 重启闭环（Spec §7 遗留）的实施者、reviewer。

完成定义：AC01～AC07 全部有本次真实证据；`cargo build/test --locked --workspace` 全绿且 scheduler 零告警；关键回归经变异验证（去掉修复即失败）。

## 2. 前提与范围

固定前提：

- beta 重构阶段，允许破坏持久化兼容（旧 16 字节 allocator 记录按损坏拒绝，无迁移）。
- wire 协议（proto）不动；被删运行态对应的 wire 字段保留但服务端忽略。
- 代码不新增注释；错误信封编码与"业务拒绝进信封、实例 fatal 走传输层不可用"的边界不变。
- 范围裁定（用户，2026-10-21）：本轮限定 `scheduler/`；`server/src`、`server/tests` 仅允许 `scheduler::Config::new` 签名变化的参数接线。

| 纳入 | 排除 |
|---|---|
| 长流（TSO/RegionHeartbeat）终止信号与关闭收束 | Store 重启闭环（审查 P1#2，修复点在 server 启动编排）|
| Scheduler `reserve()` 与 bind 的地址复用 | server 侧 `bind_*_socket` 的任何改动 |
| `topology.rs` 拓扑规则唯一归属与证明绑定 `BootstrapInput` | store 地址规则搬入 topology（现状仅持久化层一处维护，非重复）|
| ID 窗口、无消费者运行态、`PersistedBootstrapV1`、文件级 `allow(dead_code)` 删除 | 为被删采集数据新增调度消费者；发号协议变更 |
| `request-flow.md` Scheduler 段落同步 | Store 重启恢复相关文档表述（保持基线，随遗留缺口处理）|

## 3. 目标接口与行为

### 3.1 终止信号（`scheduler/src/error.rs`、`server.rs`、`service.rs`）

`FatalState` 新增：

```rust
pub(crate) fn close(&self) {
    self.signal.send_replace(true);
}
```

- `close()` 只触发 watch：不置 `poisoned`、不写 `error`；`ensure_serving()`/`error()` 仍仅反映 fatal。
- `subscribe()` 返回的接收者语义为"已终止"（fatal 或正常关闭任一）。
- `Server::serve`：shutdown future 与 fatal watch 任一完成后、tonic 收束前调用 `close()`；`serve` 返回前仍按既有优先级检查 `fatal.error()`。

两条长流任务的循环形状（`service.rs`）：

- 输入等待：`select! { terminated.wait_for(|stopped| *stopped) => break, input.next() => … }`。
- 输出等待：`select! { terminated.wait_for(...) => 丢弃未发送响应并 break, tx.send(Ok(response)) => … }`；RegionHeartbeat 原裸 `send().await` 一并纳入，与 TSO 分支规则一致。
- 请求处理段（`tso_response`/`region_heartbeat_response` 的 await，含 `spawn_blocking` 硬提交）不参与 select：已开始的提交完成，不被关闭取消。
- `send_tso_status` 同样 select 终止信号（关闭后跳过状态发送）。

### 3.2 端点复用（`scheduler/src/server.rs`）

```rust
fn reserve(address: SocketAddr) -> Result<TcpSocket, StartupError> {
    let socket = match address { …new_v4/new_v6… };
    socket.set_reuseaddr(true)?;
    socket.bind(address)?;
    Ok(socket)
}
```

- 语义：TIME-WAIT 残留可立即重绑；活跃监听者仍被拒绝（回归断言）；不用 `SO_REUSEPORT`、不加 bind 重试。

### 3.3 拓扑规则唯一归属（`scheduler/src/topology.rs`，新增）

```rust
pub(crate) struct BootstrapTopology {
    pub(crate) store_id: StoreId,
    pub(crate) region_id: RegionId,
    pub(crate) start_key: Bytes,
    pub(crate) end_key: Bytes,
    pub(crate) epoch: RegionEpoch,
    pub(crate) peers: Vec<PeerRecord>,
}
impl BootstrapTopology {
    pub(crate) fn from_input(input: &BootstrapInput) -> Self;
    pub(crate) fn into_region_record(self) -> RegionRecord;
}
pub(crate) fn canonicalize_peers(peers: &mut [PeerRecord]);
pub(crate) fn validate(topology: &BootstrapTopology) -> Result<(), RequestError>;
```

`validate` 规则（`RequestError::InvalidArgument` 的 field → reason）：

| 规则 | field | reason |
|---|---|---|
| peers 非空 | `region.peers` | bootstrap region requires at least one peer |
| 按 peer id 唯一且有序（`windows(2)` 递增） | `region.peers` | bootstrap peers must be unique and sorted by peer id |
| peer store 唯一 | `region.peers` | bootstrap peer stores must be unique |
| 含 bootstrap store | `region.peers` | peer stores must include the bootstrapped store |
| 固定范围 `/registry/`..`/registry0`（常量在本模块） | `region` | bootstrap region must cover the fixed range |
| epoch (1,1) | `region.epoch` | bootstrap region epoch must be (1, 1) |
| store/region/peer 三类 id 互异（meta_id 比较） | `region_id` | store, region and peer ids must differ |

消费路径：

- **Service**（`decode_bootstrap`）：wire 必填与数值解码 → 构建 `Vec<PeerRecord>` → `canonicalize_peers` → 构造 `BootstrapTopology` 字面量 → `validate` → `allocator.require_issued`（store/region/各 peer）→ 绑定证明产出 `BootstrapInput`。形状拒绝前置到解码层。
- **Metadata**（`plan_bootstrap`）：`BootstrapTopology::from_input` 后只做决策——bootstrap store 与全部 peer store 已注册、既有 winner 比较（Unchanged/AlreadyBootstrapped）、region/peer id claim 空闲；`RegionRecord` 由 `into_region_record` 单一构造；不再复验形状、不再排序。
- **MetaStore**（`verify_hard_state`）：`PersistedBootstrapV2` 还原为 `BootstrapTopology` 后调用同一 `validate`（错误转 `CorruptState`）；持久化专属检查保留在本层——`issued_end >= 1`、各 id < issued_end、bootstrap/peer store 已注册、store 地址可解析且 canonical、双角色不同址、跨 store 不共址。

### 3.4 证明绑定（`scheduler/src/model.rs`）

```rust
pub(crate) struct IssuedPeer {
    pub(crate) id: IssuedId,
    pub(crate) store_id: StoreId,
}
pub(crate) struct BootstrapInput {
    pub(crate) store_id: StoreId,
    pub(crate) region_id: IssuedId,
    pub(crate) start_key: Bytes,
    pub(crate) end_key: Bytes,
    pub(crate) epoch: RegionEpoch,
    pub(crate) peers: Vec<IssuedPeer>,
}
```

- `IssuedId` 补 `Eq/PartialEq`；证明即身份，无平行 id 列表；原对应性检查（region.id vs region_id、peers vs peer_ids）随表示一起删除。
- 心跳成员比较：`metadata.rs` 删除 `same_peers`，改 `heartbeat.region.peers != record.peers` 直接相等；两侧规范序分别由解码排序与 bootstrap 构造保证。

### 3.5 删除清单

| 项 | 变更 |
|---|---|
| `AllocatorRecord` | 只留 `issued_end: u64`；`encode_allocator -> [u8; 8]`；`decode_allocator` 拒绝非 8 字节（"not one big-endian u64"） |
| `Allocator` | 删 `window` 字段与 `AllocatorState.reserved_end`；`new(metadata, persisted)` 两参；`allocate_committed` 语义不变（先 `persist_allocator` 再发布） |
| `Config` | 删 `id_window`（字段、`Config::new` 第 5 参、`RawConfig` 字段与默认值、`ConfigError::InvalidIdWindow`）；`config.toml` 删该行，`deny_unknown_fields` 下旧配置显式拒绝 |
| `RegionHeartbeat`/`RegionRuntime` | 删 `watermark/compact_revision/leader_last_log_index/progress` 与 `PeerProgressRecord`；解码忽略对应 wire 字段且不再校验数值；`region_heartbeat` 校验收敛为 region 匹配（直接相等）、leader 属于 peers、leader store 已注册、term 正、epoch 单调 |
| `StoreStats`/`StoreEntry.heartbeat` | 类型与存储删除；`store_heartbeat(id)` 只校验 store 存在；响应仍带 `scheduler_time_unix_ms` 与 `StoreState::Up` |
| `PersistedBootstrapV1` | 结构体删除；`BOOTSTRAP_LEGACY_KEY`（0x03）拒载逻辑保留 |
| `#![allow(dead_code)]` | 从 `service.rs` 移除；scheduler 编译零告警 |

`Config::new` 新签名：`(cluster_id: u64, listen_address: SocketAddr, advertise_address: &str, data_dir: PathBuf)`。下游接线仅 3 处实参删除：`server/src/node.rs`、`server/tests/unit/scheduler/test_support.rs`、`server/tests/server.rs`。

## 4. 验收（全部已执行）

### AC01：关闭收束长流（通过）

- `scheduler/tests/scheduler.rs::test_shutdown_completes_with_open_streams`：活跃 TSO 流（先完成一次 peek）+ 心跳流同时存在时发送 shutdown，`serve` 3 秒内完成且返回 Ok；两条流的响应侧随后都收到结束（`message() == Ok(None)`）。
- 修复前等价五步复现记录：SIGINT 后 3 秒不退出、原流 peek 仍成功、客户端关闭后才退出（见 ADR-060 上下文）。

### AC02：终止信号不伪装 fatal（通过）

- 单测 `error::tests`（既有 fatal 语义）全部保持；正常关闭后 `ensure_serving()` 仍为 Ok、`error()` 为 None（由 AC01 中 `serve` 返回 Ok 间接覆盖，`test_serve_exit` 亦通过）。

### AC03：TIME-WAIT 重绑与活跃监听拒绝（通过）

- `tests/unit/server.rs::test_reserve_rebinds_over_time_wait_sockets`：裸 socket 构造服务端先关的 TIME-WAIT（以无选项 `tokio::net::TcpSocket::bind` 探针确认 AddrInUse 存在后），`reserve()` 必须成功；**变异验证**：去掉 `set_reuseaddr` 该测试失败。
- `test_start_reserves_before_serve` 探针改为无选项 `TcpSocket`（std/tokio Listener 自带 reuseaddr，不能作证）；`test_serve_listen` 增活跃监听拒绝断言。

### AC04：拓扑规则唯一归属（通过）

- `topology.rs` 为唯一规则定义点；`decode_bootstrap` 含 `canonicalize_peers`+`validate`；`plan_bootstrap` 无形状复验与排序；`verify_hard_state` 复用同一 `validate`。
- 恢复侧错误信息随规则前置而变化并已同步断言：bootstrap 记录内 id 冲突 → "must differ"；bootstrap store 未注册（用例改为纯未注册形态 `&[(5, 3)]`）→ "not registered"。
- 请求侧形状拒绝（重复 peer/store、不含 bootstrap store、范围、epoch、三类 id 相同、未发号）由 `tests/unit/service.rs::test_decode_bootstrap` 覆盖，字段断言与上表一致。

### AC05：证明绑定与直接相等（通过）

- `tests/unit/metadata.rs`：`BootstrapInput` 新形态贯穿全部用例；原"对应性不匹配"与"排序归一化"用例随表示删除（归一化职责移至解码层，由 AC04 的 service 用例覆盖）；n3 心跳用例改为规范序输入 + 直接相等拒绝重复/未知成员。

### AC06：删除后行为与兼容边界（通过）

- allocator：`tests/unit/allocator.rs` 重写为无窗口语义（重开从 `issued_end` 续、每批持久化、u64 上界耗尽 `IdExhausted`、`issued_end: 0` 拒载）；`meta_store` 15/16 字节 allocator 记录拒载用例保持。
- 心跳/统计：`watermark/progress` 未知 peer 等输入现被忽略并成功；`available > capacity` 不再拒绝（`test_store_heartbeat` 与集成测试同步）。
- 编译告警：scheduler 零告警（原 `never read`/`never constructed` 告警消失）。

### AC07：全量验证（通过）

- `cargo build --locked --workspace`：零错误；仅剩 `server/src/scheduler.rs::get_store` 未使用告警（属用户进行中的本轮清理范围，非本 Spec 产物）。
- `cargo test --locked --workspace` 全绿：scheduler 151 unit + 18 集成；server 168 unit + 11 集成（server 回基线）；其余 crate 通过。
- reviewer 对审两轮：终审在收缩后范围达成一致（A/C/D/E-scheduler 认可，无新增发现）。

## 5. 任务分解（已按序完成）

- **S1 生命周期**：`error.rs` `close()` → `server.rs` 触发与 `set_reuseaddr` → `service.rs` 两条长流 select 化 → 集成/单元回归（AC01–AC03）。
- **S2 领域归属与删除（scheduler 内联动）**：`model.rs` 结构 → `topology.rs` → `service.rs` 解码 → `metadata.rs` 决策化与 `same_peers` 删除 → `meta_store.rs`/`allocator.rs`/`config.rs`/`config.toml` 删除 → 单测/集成测试同步（AC04–AC06）。
- **S3 文档与验证**：`request-flow.md` Scheduler 段落（SO_REUSEADDR、无 id_window、终止信号、topology 统一裁定）→ workspace 全量验证（AC07）。

## 6. 依赖与并行

- S1 与 S2 无文件级写冲突（除 `service.rs` 尾部相邻），本轮顺序执行；S3 依赖 S1/S2 定稿。
- `server/` 仅 3 处实参接线依赖 `Config::new` 定稿，随 S2 尾部一次完成。

## 7. 已知残留

- **Store 重启闭环（审查 P1#2）**：Store 保留目录重启仍无条件 `alloc_id → PutStore`，原地址遭 `AddressOccupied` 砖死；`invariants.md` 的重启恢复要求在 server 侧未满足，`overview/request-flow` 相关表述与不变量的冲突随之遗留。scheduler 侧前提（同 ID 同地址 `Unchanged`、地址归属 `AddressOccupied`）已在本轮验证正确，后续修复可直接依赖。
- **reviewer 两项 server 侧发现**（与上项同根）：恢复分派需区分"仅获身份／拓扑已提交未完成引导／已成形恢复"三阶段（identity 落盘早于 PutStore 的窗口、Scheduler bootstrap 已提交但本地 Raft 未初始化的窗口都会在纯 Join 分派下超时）；配置 peer 端口为 0 时重启端点漂移，与本地 Raft membership 持久化地址失配导致成员等待超时。曾实现的 server 侧方案（`store_identity` 持久化 + 拓扑来源/存储探测启动模式 + 端点复用）已按范围裁定撤销，JJ 操作日志可恢复。
- `server/src/scheduler.rs::get_store` 未使用告警属用户主刀清理范围。
