# Stage 011 实现计划：Scheduler 集群元数据管理与项目布局优化

## 概述

Stage 011 为 `in-progress`。TASK-006～010 已完成；Scheduler 业务实现与共享存储纠偏拆为 TASK-011～019，`SchedulerContractReviewer` 多轮复审最终 AGREE。B1（TASK-011／012／019）、B2（TASK-013）已验收且 R1 AGREE；B3（TASK-014）、B4（TASK-015∥016）已验收 COMPLETED；TASK-017～018 按依赖推进。

## 适用架构决策

- 现行约束：[系统不变量](../../../architecture/invariants.md)、[模块边界](../../../architecture/module-boundaries.md)。
- [ADR-050](../docs/adr/ADR-050-scheduler-runtime-identity-and-persistence.md)、[Scheduler Spec](../spec/scheduler-metadata.md)、[ADR-051](../docs/adr/ADR-051-shared-crates-and-server-bootstrap.md)与[共享 crates／bootstrap Spec](../spec/shared-crates-and-server-bootstrap.md)均为已接受合同。

## 执行顺序

1. TASK-001～010：设计、共享基础设施与规则收敛历史；均已完成。
2. TASK-011／012／019：协议迁移、Scheduler 基础模块和共享 Db 纠偏，编辑范围互斥，均已 READY，可并行实施。
3. TASK-013：在 TASK-012／019 后实现 MetaStore 初始化、提交与恢复。
4. TASK-014：在 TASK-013 后实现 Metadata 硬状态与 poison。
5. TASK-015／016：在 TASK-014 后分别实现 Allocator 和心跳／查询；文件 ownership 互斥，可并行。
6. TASK-017：在 TASK-011、015、016 后实现 tonic service。
7. TASK-018：最后实现两阶段 TcpSocket 运行时、二进制、真实 gRPC 集成与活文档。

并行只适用于互斥生产文件的实施；同一批 TASK-011／012／019 或 TASK-015／016 全部落盘后，由主验收者串行执行 Cargo、Go 生成、测试、fmt、lint 和 workspace 检查，sub agent 不并发运行这些命令。

## 评审合并安排

TASK-011～019 分六批实施，reviewer 对抗审查合并为三次；每批仍由主模型按 Contract 逐批验收（Change Targets／Allowed 对照、Required Evidence、串行 Cargo／Go 生成／测试／fmt／lint），合并的只是对抗审查本身：

- R1（合并批次 1–2）：TASK-011／012／019／013。协议迁移、Scheduler 基础、共享 Db 纠偏与 MetaStore 地基在业务层开工前收敛。
- R2（合并批次 3–5）：TASK-014／015／016／017。Metadata 硬状态、Allocator、心跳／查询与 tonic 适配。
- R3（批次 6）：TASK-018。运行时、端到端与活文档，兼作封版前全局审查。

reviewer 输入为区间内全部 Contract 的 Required Evidence、实际 diff 与 Stage 差异表；发现 blocker 只回滚到对应 Task 修复并重新验收，不扩大到未涉及批次。

## 检查点：实现前

- [x] 当前 Spec 已成为有效实现规范，ADR-049 不再作为编码合同。
- [x] ADR-050 已接受并整体取代 ADR-049。
- [x] 用户已裁定统一 Region ID，系统不变量已写明两种互斥装配形态。
- [x] ADR-051／共享 crates 与 bootstrap Spec 已由用户于 2026-10-15 明确接受。

## 实施结果

- [x] TASK-006：根 `protos/`、`kubemeta-proto`、Rust/Go 消费者与活文档迁移完成。
- [x] TASK-007：`kubemeta-rocksdb` 与 Server 适配完成；业务 schema 未下沉，default descriptor 机制按锁定源码修正。
- [x] TASK-008：顶层 bootstrap、唯一错误、client endpoint 与已监听 Server 完成；Peer transport 保持未实现。
- [x] TASK-009：完成具名 CF／全 CF 无压缩的规范裁定和当时验收；后续源码审查发现 `DB::open_cf` 未落实显式 None descriptor，生产纠偏由未完成的 TASK-019 接管。
- [x] TASK-010：删除独立注释规范，项目级硬规则收敛到 `AGENTS.md`。

## Scheduler 实现状态

- [x] TASK-011：协议与消费者单版本迁移。
- [x] TASK-012：配置、模型、错误和 FatalState。
- [x] TASK-013：MetaStore 持久化与恢复。
- [x] TASK-014：Metadata 硬状态提交。
- [x] TASK-015：统一 ID Allocator。
- [x] TASK-016：心跳软状态与 Region 查询。
- [ ] TASK-017：tonic Service 与流背压。
- [ ] TASK-018：TcpSocket 两阶段运行时与端到端服务。
- [x] TASK-019：纠正共享 Db 全 CF 无压缩 descriptor 打开与重开。

Spec AC 映射：AC-01 → TASK-013/014/018；AC-02 → TASK-015/017/018；AC-03 → TASK-012/014/017/018；AC-04 → TASK-014/017/018；AC-05 → TASK-014/016/017/018；AC-06/07 → TASK-016/017/018；AC-08 → TASK-017/018；AC-09 → TASK-013/014/017/018；AC-10 → TASK-011/018；AC-11 → TASK-013/014/016/018。TASK-019 是 TASK-013 的共享存储前置，不新增 Scheduler 产品 AC。

## 风险与处理

| 风险 | 影响 | 处理 |
|------|------|------|
| 错把 ADR-049 当作实施合同 | 身份、地址和发号实现倒退 | ADR-050 明确整体取代，Stage／Plan／Task 只索引当前 Spec |
| standalone Region 1 与 Scheduler ID 混用 | 数据面装配错误或路由身份被改写 | 系统不变量规定两种装配形态互斥，后续接入必须消费 Scheduler 描述 |
| 地址更新的持久化与双索引分离 | 并发注册产生重复 URL 所有权 | Metadata commit 串行化条件写，持久化后同锁发布记录和双索引 |
| 未按 Contract 状态和依赖顺序编码 | workspace 中间态不可构建或边界漂移 | 实际按 TASK-006 → 007 → 008 串行实施，每步验收后才启用下一 Contract |
| client listener 早于持久 bootstrap 开始 listen | 启动期间 TCP 可进入 backlog | 不把 listen 当 readiness；真实 handler 可构造后才允许发布 URL |
| 先实现空 peer listener | Scheduler 记录假 peer_url | Peer transport 合同未接受前不引入 peer 端点配置、不绑定 peer listener |
| Scheduler Spec 精确接口跨多个水平模块 | 任一智能体擅自补定类型或把业务条件放错层 | TASK-012 冻结基础接口；后续 Contract 只消费已完成前序，发现缺口立即 Stop |
| 协议迁移与业务实现同时发生 | 编译错误掩盖 wire 语义错误 | TASK-011 独立完成生成与全部现有消费者，再由 TASK-017 消费新 trait |
| Scheduler TcpSocket 两阶段与 Server 单阶段混淆 | 错误类型、启动副作用和可观察端口状态漂移 | ADR-050 D9 固定 start 仅 bind、serve listen、Listen 独立错误 |

## 完成检查点

TASK-011～019 的 Task、Contract、依赖和 Spec AC 映射已建立并通过 reviewer 最终审查。TASK-011／012／019 已过 READY 门禁；其余在前序完成后重新核验输入。当前未运行生产构建或测试，不把设计／审查结果记为实现通过。
