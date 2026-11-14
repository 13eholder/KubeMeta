# Scheduler Client / Worker 设计审查记录

**日期**：2026-11-05
**审查者**：reviewer sub agent
**审查对象**：ADR-074、ADR-075、`spec/scheduler-client-workers.md`、Stage 024 索引、相关活文档
**结论**：**AGREE**（第三轮，置信度 0.97）

## 第一轮：BLOCK

| 编号 | 问题 | 修正 |
|---|---|---|
| P1.1 | 共享 Region 流没有在途请求的绝对超时，空闲期无法区分 | FIFO 项增加 `deadline`；有在途请求只按队首绝对期限等待，空闲不设限；任务到达不续期 |
| P1.2 | Scheduler worker 退出监督只覆盖服务循环，`node.start` 等待期失败无人消费 | 启动 select 与服务循环都消费 `next_scheduler_exit()`，失败取消启动并等待资源交接 |
| P1.3 | `NodeStorage::stop` 内提前 `resume_unwind` 会跳过收尾 | panic payload 交回 Server，并入 `StopOutcome.panic`，完整收尾后重抛 |
| P1.4 | 新归属与最高优先级不变量冲突 | 同步 `invariants.md`、`module-boundaries.md`、`request-flow.md` 的 Client/worker 所属、readiness 与心跳失败边界 |
| P2.5 | ADR-074 把 TSO/地址/拓扑外层期限概括为 Client 超时 panic | 区分 10s 通信超时 panic 与调用方期限 typed failure |
| P2.6 | StoreNotFound 重试分支未定义 put_store 失败与 attempt 关系 | 明确 attempt 内容、1s 退避、最终 source |
| P2.7 | 删除 `HeartbeatConfig` 但未裁决配置字段 | 明确删除两个配置字段、默认值、校验与 `with_heartbeat_intervals`，改用常量 |
| P2.8 | `PeerAddressFailure` 集合遗漏 `Closed` | 补回 `Closed` |

## 第二轮：BLOCK

| 编号 | 问题 | 修正 |
|---|---|---|
| P1.1 | `NodeStorage::stop` 改为只返回 `SchedulerStop` 会丢失 `DataTasks`/`GroupFatal` 出口 | 保留 `NodeStorage::stop -> Result<(), NodeRuntimeError>`；新增 `stop_scheduler_workers() -> SchedulerStop`，由 `finalize_stop` 分别合并 |
| P2.2 | 仍有“任何超时 panic”的概括 | SPEC/ADR-074/Stage 实然限定为 10s 通信超时；TSO/地址/拓扑外层期限返回 typed failure |
| P2.3 | 活文档启动图顺序与 SPEC 不一致 | 改为 peer listen → NodeStorage 启动 Scheduler workers → stage/start Raft → client listen；Node observer 仍由 Server 管理 |

## 第三轮：AGREE

reviewer 结论：剩余阻断项已关闭，文档可作为实现依据。未验证风险：

- 新 worker 设计尚未实现；取消安全、reply 结清、错误合并与延迟重抛需实现后测试证明。
- 单流吞吐、队头阻塞、丢样率与大规模 Region 期限压力没有基准数据。
- 删除心跳间隔配置会拒绝仍携带旧字段的配置；固定周期延长部分测试等待。
- 删除 readiness 后短暂 no-leader/NotLeader 是已记录的行为变化。
- reviewer 未执行构建/测试/clippy；403 passed 与无新增告警来自实现方记录，reviewer 只做静态数量与差异核对。

## 实现后复核

- 已按 ADR-075/SPEC 完成 Client、四 worker、Region 单流、NodeStorage 监督、readiness 删除与配置字段删除。
- `cargo test --workspace`：406 passed / 0 failed（scheduler 单测 146、server 单测 228、e2e 18 + 12、rocksdb 2）。
- `cargo clippy -p server --all-targets`：8 项既有告警，无新增。
- 取消安全由 TSO cancel 用例、Region FIFO/期限/失败计数用例、worker stop/drain 用例覆盖；单流吞吐仍未做规模基准。
- 验收 grep：无 `ControlPlaneReadiness`/`ObservationIdentity`/`HeartbeatAck`/`ClientPolicy`/`HeartbeatConfig`/旧心跳配置字段；`SchedulerClient<Channel>` 仅 `scheduler.rs`；`Client::run` 不存在。
