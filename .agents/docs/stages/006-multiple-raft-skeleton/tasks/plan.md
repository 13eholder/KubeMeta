# 实现计划：Multiple-Raft 骨架

**修订**：r6。**状态**：已批准；用户撤销本轮新增的全量故障注入（主 Spec r6），TASK-006 移除专用注入机制、依赖测试与文档现行要求，不改变真实错误收尾与既有正常行为验证。r5 执行授权与 ADR-035 资源级收束继续有效；代码串行修改，完成后等待用户审阅再提交。

## 依据与执行门禁

[ADR-031](../docs/adr/ADR-031-store-meta-and-region-ownership.md)、[ADR-033](../docs/adr/ADR-033-construction-and-resource-registration.md)、[ADR-034](../docs/adr/ADR-034-single-config-in-global-context.md) r1 与 [ADR-032](../docs/adr/ADR-032-bootstrap-routing-and-shutdown.md) r4 均已接受。主 Spec/Plan/Task/Contracts r4、[Config Spec](../spec/shared-config.md) r1 已获本次用户批准；仍需逐项核验 READY，代码严格串行修改。

生命周期增量：[ADR-035](../docs/adr/ADR-035-resource-level-shutdown.md) r1、主 Spec/Task r5、Config Spec r2 已依据用户选择生效。TASK-001 历史证据不改；TASK-002 仍按已冻结 r4 阶段接口完成；TASK-003 增加第五文件和生命周期通知参数后，后续任务消费最终接口。TASK-006 增量：用户 2026-09-22 直接授权移除本轮故障注入；主 Spec r6 撤销注入验收，旧注入测试结果不冒充当前证据。

## 顺序

1. TASK-001：StoreMeta 空构造/add_region/只读查询及 GlobalCtx 注入、响应身份迁移；描述不变量由 add_region 一次建立。
2. TASK-002：一次迁移 GlobalCtx.config、Router/Peer 按需消费配置、空 NodeStorage 与分步管理 API、Server/Kv 测试全部调用方；删除 RouterConfig/容量透传并启用范围约束。涉及六个代码文件和一篇模块权限文档，是同一上下文/构造接口原子切换，不保留 shim；不另建与本任务交叉写入的 Config 契约。
3. 检查点：单组真实写读可用，越界拒绝不落入 Raft；审阅接口与模块出口。
4. TASK-003 前置调查与独立审阅已完成，库限制记录于 domain/openraft.md K10/K11；用户选择资源级收束。TASK-002 完成后核验 TASK-003 r5 的新增第五文件、receiver 接口、错误观察及输入指纹再 READY。
5. TASK-004：真实双组隔离、自定义配置实例隔离与 gRPC smoke；最终集中执行 formatter 检查、lint 与 server 全测试。
6. TASK-005：实现验证通过后更新活文档和验收证据；提醒用户封版，不自行标 done。
7. TASK-006：移除本轮新增故障注入的专用机制、专用测试与文档现行要求（主 Spec r6）；保留真实错误收尾、资源级关闭与既有正常行为验证，验证由 Main 统一执行。

各任务目标与 AC 见 [Task](todo.md)，精确文件/符号/接口及验证命令只在对应 Contract 维护。允许同文件由后续任务顺序接管；不存在并发写权限。

TASK-001 是元数据/身份中间态，尚无 Config 字段；TASK-002 原子加入并消费 Config，替换全部构造调用方并即时更新配置数据依赖许可。就绪与失败收尾由 TASK-003 完成。任何中间态不得视为 Stage 完成或发布。

TASK-004 若发现生产缺陷，由主模型记录问题并新增稳定 ID 的修复 Task/Contract，引用原任务证据；已 COMPLETED/CANCELLED 的历史契约不得重开或覆盖。修复契约验收完成后重新运行受影响验证，TASK-004 才可完成。

## 风险与处置

| 风险 | 处置 |
|------|------|
| 与既有 KeyRange 重复建模 | 复用 command 出口；不新建同名范围结构 |
| 范围校验收紧既有特殊 key | ADR-032 明确 compact_rev_key 的影响，批准前不下发 |
| 关闭把 RPC 取消误当 Raft 完成 | 使用已有完成任务语义；TASK-003 核实并验证任务收束 |
| 两组测试变成生产动态建组功能 | 只使用 crate 内装配入口；不新增配置/RPC |
| 共享上下文演变成服务定位器或配置副本 | GlobalCtx 仅共享 Config/StoreMeta；按字段权限读取，不放 Router/mailbox，不缓存配置值 |
| 创建成功但登记失败，Router 无法枚举该实例 | add_peer 借用 Peer，调用方保留句柄并显式关闭；已登记同实例的重复添加不得关闭旧 core |
| 编排重新变成批量构造器 | Server 共享前添加固定描述，bootstrap 消费上下文；new 不接收被管理集合，测试逐项调用公开 API |

## 批准与交付边界

2026-09-22 用户批准本轮完整设计并授权 task agent 执行、reviewer agent 审阅。主模型核验依赖与证据后推进各任务；全部完成后等待用户审阅，不提交、不自动封版。
