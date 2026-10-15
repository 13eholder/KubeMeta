# 实现计划：Scheduler 真实接入

**状态**：已批准依据（ADR-052 已接受、Spec 修订3 已批准）；代码任务分派待用户明确指令。

## 概述

在现有原生 proto 上接通单 Store、单 voter、固定 Region 的真实 Go Client → Scheduler → Rust Server Range/CAS 链路：权威文档迁移先行，随后配置、动态身份、参数迁移、Client 运行时并行，再收敛启动编排、冷启动入口与集成测试，最后主模型统一端到端验收。

## 适用架构决策

- [ADR-052](../docs/adr/ADR-052-cold-start-scheduler-integration.md) D1～D5 → 决定任务拆分（Server 配置/身份/启动编排分离、Client 运行时独立切片、权威文档迁移为首个任务）。
- [Spec 修订3](../spec/integration.md)（已批准）→ 冻结签名、数值预算、验收 AC-01～AC-13；本计划不新增架构选择。

## 共享冻结语义（并行前冻结，各 Contract 引用，不重复维护）

- S1（TASK-002 产出）：`Config::new(client_listen_address: SocketAddr, client_url: String, peer_url: String, scheduler_endpoint: String, data_dir: PathBuf, snap_dir: PathBuf) -> Self`；`Config::with_heartbeat_intervals(store: Duration, region: Duration) -> Self`；`SchedulerConfig { endpoint: String, store_heartbeat_interval_ms: u64, region_heartbeat_interval_ms: u64 }`（serde 默认 10000/60000，`deny_unknown_fields`）。
- S2（TASK-003 产出）：`RegionMeta { key_range, epoch, peer_id }`；`RegionMeta::interval(start: Bytes, end: Bytes, peer_id: u64) -> Self`；`create_raft(peer_id: u64, region_id: u64, storage: &SharedStorage)`；`NodeStorage::create_peer/add_peer` 签名不变。
- S3（TASK-003 产出）：`HeartbeatSnapshot { region_id: u64, peer_id: u64, epoch: RegionEpoch, leader_id: Option<u64>, leader_term: u64, watermark: i64, leader_last_log_index: Option<u64> }`；`pub(crate) fn NodeStorage::heartbeat_snapshot(&self, region_id: u64) -> HeartbeatSnapshot`。
- S4（TASK-006 产出，client/go 内部）：compat 两阶段 `NormalizeRangeRequest/NormalizeTxnRequest`（不依赖身份，返回参数与路由 key）与 `BindRangeRequest/BindTxnRequest`（绑定 header/RegionContext）。
- 两阶段 socket 机制：`tokio::net::TcpSocket::bind` 只 bind 不 listen，参照 `scheduler/src/server.rs::reserve`（:70）；serve 前才 `listen`。

## 任务列表

### 阶段 0：权威文档（门禁）

- [x] TASK-001：权威文档迁移（invariants/module-boundaries/request-flow/api-subset/overview）

### 检查点：阶段 0

- [x] 五份架构文档迁移点落地且互相一致；链接与索引检查通过；主模型对照 Spec 迁移清单逐项核对

### 阶段 1：并行切片（共享语义 S1～S4 已冻结）

- [x] TASK-002：Server 配置重构（依赖 TASK-001）
- [x] TASK-003：动态身份装配与 HeartbeatSnapshot（依赖 TASK-001）
- [x] TASK-005：服务端业务参数校验迁移（依赖 TASK-001）
- [x] TASK-006：Go Client 运行时与 compat 两阶段（依赖 TASK-001）

### 阶段 2：启动编排

- [x] TASK-004：scheduler 模块与 Server 启动编排（依赖 TASK-002、TASK-003）

### 阶段 3：入口与测试迁移

- [x] TASK-007：冷启动入口 devstart 与 server/tests/server.rs 迁移（依赖 TASK-004、TASK-005）

### 检查点：阶段 1～3

- [x] 各 Contract 证据齐全；reviewer 对抗审查实现；cargo 全绿、go test 全绿

### 阶段 4：端到端验收（主模型，无 Contract）

- [x] TASK-008：冷启动真实链路验收 AC-01～AC-13、验证命令批与证据入档（依赖 TASK-005、TASK-006、TASK-007）

## 风险与缓解措施

| 风险 | 影响 | 缓解措施 |
|------|--------|------------|
| 中间波次仓库暂不编译（Config::new 签名、start 行为变化先于调用方迁移） | 中 | 子任务不并发构建测试；主模型在每波次合并后统一验证；TASK-007 收口 server/tests |
| scheduler crate 被 TASK-007 触及（仅测试依赖经 server/Cargo.toml 引入，归 TASK-004） | 低 | scheduler crate 生产文件零改动；TASK-007 不修改 scheduler/src |
| devstart 端口被占用 | 低 | 入口报错退出并清理，操作者释放端口后重跑；不做占用式分配 |

## 待解决问题

无。
