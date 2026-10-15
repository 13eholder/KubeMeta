# Stage 012：Server 与 Client 接入 Scheduler

**类型**：feat
**日期**：2026-10-16 — 2026-10-17
**状态**：done
**决策者**：项目用户

**执行授权**：ADR-052 已接受、Spec 修订3 已批准（含三项注释例外增补）。2026-10-16 用户指令按 Plan 波次分派（TASK-001～007 合并一次对抗审查）；七份 Contract 全部 COMPLETED，TASK-008 端到端验收通过。2026-10-17 用户确认封版。

## MISSION（本轮目标）

- 目标：在整套部署冷启动前提下接通真实 Go Client → Scheduler → Rust Server 的 Range/CAS 路径，落实三类动态 ID，并将业务命令参数校验集中到客户端。
- 用户：原型部署操作者与 Kubernetes 存储适配开发者。
- 成功标准：真实进程发现与读写、CAS 失败回读、分页、参数拒绝、路由门禁、取消与关闭、再次整套冷启动均有本次证据。
- 约束：单 Store、单 voter、固定有限 Region；peer_url 仅注册；使用真实 Scheduler/RocksDB；代码不新增注释。
- 不做：Peer transport、跨进程续跑、身份/pending 恢复、TSO、Split、补副本及 Watch/Compact/Lease/Status 业务实现。

## 应然文档（我们计划怎么做）

| 文档 | 来源技能 | 说明 |
|---|---|---|
| [接入规格](./spec/integration.md) | spec-driven-development / api-and-interface-design | 当前用户裁定、运行边界、ownership 和验收 |

## ADR（实现前决策）

| ADR | 状态 | 决策内容 | 适用任务 |
|---|---|---|---|
| [ADR-052](./docs/adr/ADR-052-cold-start-scheduler-integration.md) | 已接受 | 注册未使用 peer_url、整套冷启动、动态身份、Scheduler endpoint、参数与执行校验分离 | TASK-001～007 |

## 实现计划

| 文档 | 来源技能 | 说明 |
|---|---|---|
| [Plan](./tasks/plan.md) | planning-and-task-breakdown | 切片、依赖与共享冻结语义 S1～S4 |
| [Task](./tasks/todo.md) | planning-and-task-breakdown | 稳定验收编号 TASK-001～008 |

## Task Contracts（委派执行边界）

| Task | Contract | 状态 | Deviation / Evidence |
|---|---|---|---|
| TASK-001 | [TASK-001](./task-contract/TASK-001.md) | COMPLETED | 五份文档迁移落地；V1～V4 通过，deviation none |
| TASK-002 | [TASK-002](./task-contract/TASK-002.md) | COMPLETED | S1 落地（六参 new/builder/serde 默认/deny_unknown_fields）；V1 grep 零残留，cargo 归集成波次，deviation none |
| TASK-003 | [TASK-003](./task-contract/TASK-003.md) | COMPLETED | S2/S3 落地，三阶段身份门禁与快照出口就位；注释例外申报一条（见差异表），cargo 归集成波次 |
| TASK-004 | [TASK-004](./task-contract/TASK-004.md) | COMPLETED | scheduler 模块/两阶段启动/心跳监督落地；5 项申报偏离见契约验收记录（容量 0 值与 module-boundaries 导出清单转收口）；lib 86 测试×6 全绿、fmt/clippy 干净 |
| TASK-005 | [TASK-005](./task-contract/TASK-005.md) | COMPLETED | RangeError 收窄、wire 拒绝保留、失效测试移除；Contract 所列 tests/unit/command/ 不存在（见差异表），cargo 归集成波次 |
| TASK-006 | [TASK-006](./task-contract/TASK-006.md) | COMPLETED | Go 运行时与 S4 两阶段落地，go test/-race/gofmt 全绿；normalize.go 包注释与 client-bridge.svg 待用户裁决（见差异表） |
| TASK-007 | [TASK-007](./task-contract/TASK-007.md) | COMPLETED | devstart 生命周期与占用拒绝实跑通过；server.rs 12 测试动态 ID 全绿；5 项申报偏离见契约（[node] 补齐、doc comment 改写见差异表） |

TASK-008 为主模型端到端验收，无 Contract。

## 实然文档（我们实际做成了什么样）

本轮已交付：五份架构活文档迁移为 Scheduler 装配权威表述；server 配置面 S1（六参 `Config::new`、`SchedulerConfig`、`with_heartbeat_intervals`）；RegionMeta.peer_id 贯穿 OpenRaft NodeId/唯一 voter，构造、start 成功、登记前三阶段三方一致性 fail-fast，node 根只读 `HeartbeatSnapshot`；服务端校验收窄为 wire 拒绝 + 数值可表示性 + `UnrepresentableRange`；`server::scheduler` 模块（tonic 客户端、类型化错误、10s/2s/50ms 预算重试、心跳 DTO）与 bootstrap 两阶段启动（bind 不 listen → GetMembers → AllocId → PutStore → AllocId → Bootstrap → 装配）、AlreadyBootstrapped panic!；Server 心跳监督（JoinSet、5s ACK、1s 退避、5 连败 panic 经 serve 传播）与首次 RegionHeartbeat ACK 后 listen；Go clientv3 真实运行时（S4 两阶段、路由缓存、读 3 次尝试 50ms 退避、写不重放、cluster 不匹配 sticky、Close 幂等）；devstart 整套冷启动入口；server/tests/server.rs 迁移到动态 ID（12 测试）。docs/client.md 与 docs/api.md 按真实行为更新；verify/ 保存端到端证据脚本与日志。

## 应然 vs 实然差异

| 差异类型 | 原始基线 | 实际结果 | 原因 | 批准依据 | 后续事项 |
|---|---|---|---|---|---|
| 规范变更（讨论稿） | 双 URL 均须真实 handler；部署方保证 Store 空目录；参数在 Rust 转换层检查 | 拟改为只注册 peer_url、整套冷启动、Client 独占业务形状校验；尚未实施 | 聚焦真实单节点接入 | 本次用户讨论意见及交互选择；ADR-052 讨论稿 | 继续讨论，等待明确实施授权 |
| 计划偏离 | Contract TASK-005 C3 列 `server/tests/unit/command/` | 该目录在仓库不存在，命令层行为经 `tests/unit/service/kv/convert.rs` 与 service 用例覆盖 | Contract 起草时 scout 路径失准 | TASK-005 Contract 验收记录 | 无 |
| 临时例外（注释） | Spec 注释例外枚举 server 文件 +「等被动态 ID 与两阶段 socket 作废的 Rust 注释」 | TASK-003 将 `test_support::configs` 注释中被 S1 作废的「非零身份」表述删除 | 该注释被本轮 S1 签名直接作废，属「等」条款字面范围 | Spec 修订3「技术与代码约定」 | 无 |
| 规范变更（例外增补） | Spec 注释例外清单不含 normalize.go 包注释与 docs/assets/client-bridge.svg | normalize.go 包注释改写为真实行为（TASK-006 执行者）；client-bridge.svg 适配层标签更新为两阶段函数命名（主模型） | 两者均被 TASK-006 真实实现作废或失准，超出冻结写集 | 用户裁决（2026-10-16，两项均授权）；Spec 修订3 例外增补已登记 | 无 |
| 临时例外（数据来源缺失） | Spec：StoreHeartbeat 容量类数据来自 Server 与配置层面，S1 无容量配置字段 | Store 心跳上报 capacity=available=0、replica_count=Region 描述数；Scheduler 仅校验 available≤capacity | Config 与 kubemeta_rocksdb 均无容量来源，无可用真实值 | TASK-004 Contract 验收记录 | 技术债登记：容量配置项 |
| 临时例外（注释） | Spec 注释例外未枚举 test_server_shape_rejections 的 doc comment | TASK-007 将其从旧形状拒绝描述改写为 TASK-005 后的真实职责 | 旧描述被本轮校验职责迁移直接作废 | Spec 修订3「技术与代码约定」总则（被真实实现直接作废）；TASK-007 Contract 验收记录 | 无 |
| 计划偏离（审查修复） | TASK-003 已封口写集不含后续修改 | 合并审查 I3 修复在 global_ctx.rs 新增 RegionMeta::interval_bounds 只读出口 | 消除 server→command 白名单外依赖边，采纳「经 node 根出口消费」既有原则 | reviewer 报告 I3 + 主模型裁定；TASK-003/004 契约修复记录 | 无 |
| 临时例外（注释） | Spec 注释例外未逐条枚举全部改写实例 | 除已单独登记的 3 例外，合并审查 M11 核出以下改写/随删：tests/server.rs「region 0/9」「跨资源区间」两处旧断言注释改写、convert.rs 删除「负数 limit/revision 拒绝」注释、normalize.go 两阶段重构随分支移除两条内联注释 | 均属总则「被真实实现直接作废」或「随被删除函数/分支移除」 | Spec 修订3「技术与代码约定」总则；合并审查 M11 | 无 |

## 验证结果

实现与验证全部于 2026-10-16 完成，证据如下。

| 检查项 | 状态 | 证据 |
|--------|------|------|
| Spec AC-01 整套冷启动新会话/旧数据不可见 | 通过 | verify/e2e.log 阶段A/B：cluster_id 两次会话不同（3843881482922738847→6563285230590513782 等），fresh 读旧 key count=0 |
| Spec AC-02 三类动态 ID 一致、region_id≠1 | 通过 | e2e.log `ids` 输出：region=2、store=1、peer=3、leader=peer、term=1、epoch (1,1)；服务端单测 test_peer_start_initializes_voter_with_peer_id |
| Spec AC-03 Go New/Get/Txn 真实链路与 CAS 语义 | 通过 | e2e.log kv 场景 21 项：创建/更新/失败回读/删除、固定 revision 历史读 |
| Spec AC-04 资源根/分页/投影与 Client 参数拒绝 | 通过 | e2e.log：前缀 count_only=4、分页 2+2、keys_only、空 key/负 revision/跨资源由 Client 拒绝 |
| Spec AC-05 服务端执行门禁与无写副作用 | 通过 | e2e.log raw 场景：错误 cluster/region/epoch、越界 key 均信封拒绝，revision 不变 |
| Spec AC-06 写不重放/读有界/Close 幂等/DialOptions 拒绝 | 通过 | e2e.log kv 场景 + 单测 kv_test/txn_test（transport 失败单次发送计数断言） |
| Spec AC-07 首心跳路由、流响应消费、无遗留循环 | 通过 | e2e.log 阶段A（kv/raw 可服务）+ 清理检查（无遗留进程/端口/目录） |
| Spec AC-08 Bootstrap 同请求重试单条硬记录 | 通过 | tests/unit/scheduler.rs::test_bootstrap_retries_with_the_identical_request（真实 Scheduler + 丢响应代理，3 请求逐字段相等） |
| Spec AC-09 已有 Bootstrap panic! | 通过 | e2e.log 阶段C：退出码 101，panic 文案含 already holds a bootstrap record |
| Spec AC-10 ACK 前 client 端口未 listen | 通过 | tests/unit/server.rs::test_client_endpoint_waits_for_the_first_region_heartbeat_ack |
| Spec AC-11 心跳 5 连败进程终止 | 通过 | e2e.log 阶段D：scheduler 被 SIGKILL 后整套退出、无进程残留 + 单测 panic 传播用例 |
| Spec AC-12 整套重启旧 Client 持续不匹配 | 通过 | e2e.log 阶段B：oldclient 3/3 次 ErrClusterIDMismatch |
| Spec AC-13 端口占用不误启 Server | 通过 | e2e.log 阶段E：退出码 1、无 server 进程、目录清理 |
| cargo fmt --all -- --check | 通过 | 修复轮后主模型复跑 exit 0 |
| cargo test --workspace | 通过 | 86（server lib）+132（scheduler）+17+12（server 集成）+2 全过 |
| cargo clippy --workspace --all-targets -- -D warnings | 通过 | 零告警 |
| gofmt（仅修改文件）/ go test ./... / -race | 通过 | client/v3 与 internal/compat ok，gofmt 无输出 |
| 合并对抗审查（TASK-001～007，单次） | 通过 | B1/I1/I2/I3/M8/M10 修复并复验（契约修复记录）；M1/M2/M3/M9/M11 收口或技术债；主链路无阻断级缺陷 |
| 无回归 | 通过 | 全套件本轮多次运行（含 lib 连续 5 次、E2E 全量 2 次） |
| 链接与索引检查（提交前本次执行） | 通过 | 活文档与 docs/ 相对链接零失效（修复 domain/openraft.md 一处路径漂移）；INDEX 补登遗漏的 006 行并同步 012 行；历史 Stage 24 条存量断链与 openraft.md stages/ 引用问题登记技术债 |

2026-10-16 实施前设计审查记录：reviewer 五轮（11/8/5/1/0 findings 全闭合）；契约审查三轮（13/12/3 findings 全闭合，终检 overall correct）。

## 学习摘要

- 下次这样做：注释例外在 Spec 批准时就落成可 grep 的白名单文件，实现者与审查者共用同一清单核对，避免逐条口头裁定与事后补登。
- 下次别这样做：契约引用的路径（如不存在的 `server/tests/unit/command/`）在落盘前必须实际解析一次文件系统，scout 符号清单不能只核对符号不核对路径。

## 关联

- 上一轮：[011：Scheduler 元数据](../011-scheduler-metadata/STAGE.md)。
- 本轮封版：2026-10-17 经用户确认；封版门禁（七份 Contract 全 COMPLETED、无取消残留、偏离与证据同步、验证全绿）核对通过。
