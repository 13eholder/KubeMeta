# Scheduler 设计交接

## 交接状态

本交接任务已完成。最新设计已写入 [ADR-050](./adr/ADR-050-scheduler-runtime-identity-and-persistence.md) 和[当前 Spec](../spec/scheduler-metadata.md)，并由 `SchedulerDesignReviewer2` 对设计草案和落盘文档多轮审查后最终 AGREE。本文件保留讨论脉络和已解决问题，不再作为实施合同。

- Stage：[`011-scheduler-metadata`](../STAGE.md)，状态 `draft`。
- [`ADR-049`](./adr/ADR-049-scheduler-metadata-authority-and-layout.md) 已被 ADR-050 取代。
- 当前 Spec 已精确到结构体字段、函数、锁域、持久化、RPC 和消费者迁移。
- 源码、proto、生成物尚未修改；后续实现仍须先执行 [`TASK-003`](../tasks/todo.md) 并通过计划／Contract 门禁。
- 最新 reviewer 结论：AGREE，无剩余设计阻断。
- 当前任务和下一入口见 [`tasks/todo.md`](../tasks/todo.md)。

## 讨论历程

### 1. Stage 立项与既有基线

用户要求新建 Stage，以实现 scheduler 的完整集群元数据管理能力，同时优化项目布局和实现。随后创建了 Stage 011 骨架、Plan 与 Task 列表。

首先阅读了 [`multiple-raft-scheduler-v2.md`](../../../design/multiple-raft-scheduler-v2.md)。其中已裁定的阶段边界包括：当前阶段实现元数据管理；Tso handler、Server 身份／启动编排、Go 客户端接入分别后置；保留 fresh-start，不承诺本轮 Store 数据恢复。阶段计划明确包含 Bootstrap、Store 注册与 Region 路由视图。

### 2. 第一轮交互设计与 ADR-049

早期讨论曾按 Scheduler 默认 cluster_id=1、Store 配置 store_id、Store 上报 Region、Scheduler 分配 peer_id 的方向展开。之后逐项收敛了此前一轮方案：StoreHeartbeat 不上报 Region／Peer 清单，RegionHeartbeat 单独负责 Region 描述与 Peer 归属；AskSplit 在当时的本轮范围外，只说明未来 Region ID 来源。

用户曾要求只保存最终 ADR／Spec，不保存中间稿。按照当时达成的合同落盘了 ADR-049 和第一版 Spec，reviewer 对**当时内容**给出 AGREE；ADR-049 现已被取代，同路径 Spec 已整体更新为当前实施合同。

### 3. 审查 `scheduler-design-v2.md`

用户要求评估 [`scheduler-design-v2.md`](../../../design/scheduler-design-v2.md)。总体判断是：组件与运维流程描述较完整，但不能整篇替换当时的 Spec。该稿大幅增加 RemoveStore、Split、补副本、生命周期与重启恢复等能力，并改变身份、分配器、地址更新和 Region 范围。

两位 reviewer 对候选设计进行了协议／持久化与 Raft 路径审查：

- 协议／持久化审查发现候选稿的 Bootstrap 幂等只比较三个 ID、硬状态写错误后继续服务但未定义结果未知、Bootstrap 与 RegionView 发布边界未定、发号预留上界与已消费水位混淆，以及 proto 编号与现行合同不一致等问题。
- Raft 审查发现 Split 未定义子 Region 初始业务状态 seed、在父 Region apply 中创建新 Raft 组、未知 Region 的入站 Raft 消息没有可用创建身份依据、learner“追上”判据未定义等问题。joint 角色并集和 pending 指令竞态经分析不构成问题。

这些是针对候选稿的审查结果，不表示相应能力已批准进入 Stage 011。

### 4. 用户重新裁定身份与地址方案

用户明确要求 `StoreId`、`ClusterId`、`Allocator` 与地址变更按新计划设定，并吸收其中值得借鉴的内容。随后在对话中提出的新版方向是：

- StoreId 不再由 Store 配置；Store 首次入集群从 Scheduler AllocId 申请，并持久化身份。
- Scheduler 的 cluster_id 来自必填配置，首次启动持久化；后续启动须与配置一致。Store 首次通过 GetMembers 发现集群身份并保存，本地已有身份则核对；是否还允许 Store 提供额外 cluster_id 配置、身份文件与数据目录的精确合同，尚待完整 Spec 固化。
- Allocator 使用 Store／Region／Peer 共用的 ID 序列，批量请求、窗口预留和已消费水位须明确定义。候选稿建议 count=0 按 1、上限 10000；需要 reviewer 对精确范围／溢出／持久化前沿合同审查。
- PutStore 允许同一 StoreId 更新 peer_url／client_url；更新前检查规范化后的 URL 与其他 Store 冲突，持久化后原子更新记录及 URL 索引。地址解析、规范化器／依赖及错误响应仍待定稿。

这个方向隐含初始 Region ID 来自统一 Allocator，不再必然等于 1；这和当前[系统不变量](../../../architecture/invariants.md)“生产固定 Region 1”冲突。新 ADR／Spec 必须先明确 Region ID／旧不变量的裁定与数据面集成后果，不能静默更改活文档或凭上一轮助手推断解除不变量。

### 5. 组件讨论与最新架构提议

用户询问是否可以调整组件。对话中给出的提议是：

- `Scheduler` 是薄协议入口、本身实现 tonic service trait。
- `Metadata` 统一拥有硬状态提交、内存发布和业务索引；原 `StoreState`／`RegionView` 降为其内部模型／索引。
- `Allocator` 独立拥有统一 ID 序列，预留窗口时只调用 Metadata 的持久化边界，不绕过 Metadata 写库。
- `MetaStore` 是 Metadata 私有的 RocksDB 机制，而非此阶段即可任意替换的通用接口。
- Config 是启动输入，不是额外的并列运行时业务组件。
- 结构方向为 `Scheduler { metadata, allocator }`；Metadata 需要包括集群身份、StoreRegistry、Bootstrap／RegionView 及持久化后端。
- 借鉴 URL 规范化比较、hard-state write 顺序、双索引和锁不跨 `.await`；不提前引入完整调度层、通用存储 trait、后台 Region 刷写和多个预留抽象。

该组件方向现已由 ADR-050／当前 Spec 冻结为精确字段、锁类型、错误类型和函数签名。

### 6. 最终任务结果

用户要求按最新决定重新设计 Scheduler，ADR／Spec 精确到结构体字段和函数，并与 reviewer sub agent 达成一致。最终结果：

- 用户裁定统一 Store／Region／Peer 序列、Store 无 cluster_id 配置、持久化 issued_end、count 严格范围、严格 URL 规范化、硬写失败停服、Scheduler 硬状态重启和 member_id=1。
- ADR-050 整体取代 ADR-049；当前 Spec 单篇更新，不保留中间实现合同。
- `SchedulerDesignReviewer2` 首轮提出 URL 默认端口、Allocator 取消安全、缺失类型、消费者清单和活文档防腐五项阻断；草案修正后 AGREE。落盘验收又发现 overview 与新不变量冲突，完成同步后最终 AGREE。
- 系统不变量已区分 standalone Region 1 与 Scheduler 元数据装配，两种形态禁止混用。
- 生产源码、proto 和生成物未修改；下一入口为 TASK-003。

## 已解决的关键决策

1. **RegionId**：初始 Region 使用统一 Allocator，不固定为 1；权威不变量改为两种互斥装配形态。
2. **Store cluster_id**：Store 不配置 cluster_id；首次从 GetMembers 获取，已有身份只做核对。
3. **Allocator**：持久化排他 `issued_end` 与 `reserved_end`；每批同步推进 issued_end，count 只接受 1..=10000。
4. **URL**：新增 `url = "2"`，从原始 authority 验证显式端口，规范为 `scheme://host:port`；同身份原子更新，跨角色判重。
5. **持久化失败**：实例 poison 并关闭服务；失败 RPC 结果未知，不发布内存状态。
6. **重启范围**：恢复 Scheduler cluster、Allocator、Store 和 Bootstrap；不扩大为 Store/Raft/MVCC 恢复。

## 已执行的定稿顺序

1. 定义 Config、Scheduler、Metadata、StoreRegistry、RegionView、Allocator、MetaStore、错误和持久化编码。
2. 标注状态 owner、持久性、锁域、发布顺序和 Metadata 唯一提交边界。
3. 冻结构造、加载、业务函数、RPC 适配、线性化点和失败后服务行为。
4. 列出 12 个元数据 RPC、批量 AllocId、PutStore 返回记录及消费者迁移。
5. reviewer 对设计草案两轮对抗审查并关闭阻断，写入 ADR-050／Spec 后继续验收落盘文档，修正 overview 冲突后最终 AGREE。
6. 同步 Stage／Plan／Task／系统不变量；链接和索引检查结果登记在 Stage。

## 相关产物与优先级

- [当前 Stage 011](../STAGE.md)：Stage 状态与历史索引。
- [ADR-049](./adr/ADR-049-scheduler-metadata-authority-and-layout.md)：已被 ADR-050 取代的历史设计。
- [当前 Spec](../spec/scheduler-metadata.md)：现行精确实施合同。
- [ADR-050](./adr/ADR-050-scheduler-runtime-identity-and-persistence.md)：当前已接受架构决定。
- [较早完整设计](../../../design/multiple-raft-scheduler-v2.md)：保留阶段边界与经核实的历史裁定，逐条核对适用范围。
- [候选设计 v2](../../../design/scheduler-design-v2.md)：讨论依据和被审查的候选，不是当前已批准合同。
- [系统不变量](../../../architecture/invariants.md)：发生冲突时先取得裁定并更新权威正本。
