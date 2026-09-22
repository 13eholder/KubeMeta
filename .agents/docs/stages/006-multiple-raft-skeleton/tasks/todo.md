# Task：Multiple-Raft 骨架

**修订**：r5。**状态**：已批准；用户选择 ADR-035 资源级收束，仅细化 TASK-003 生命周期 AC，既有编号不变。TASK-001 已完成的 r4 证据保留；TASK-002 按原 r4 阶段接口执行；后续逐份核验 READY。

## TASK-001：共享元数据与响应身份

- [x] 任务交付完成

- [x] AC-01：StoreMeta 先构造空描述集合，再经 add_region 拒绝重复/非法/重叠描述且失败不覆盖；完成后唯一实例通过 GlobalCtx 共享，不保留单 Region 节点身份或计数器。
- [x] AC-02：Range/Txn 及嵌套响应头使用实际执行 Region 与节点身份，原读写行为保持。

**依赖**：无；上游已批准并完成验收，证据见 Contract。

**Task Contract / 验证**：[TASK-001](../task-contract/TASK-001.md) 的 Acceptance Mapping、Change Targets 与 Verification；精确文件及命令不在此重复维护。

## TASK-002：集合装配与范围约束

- [x] 任务交付完成

- [x] AC-01：启动编排消费已验证描述，逐项创建并显式登记 Peer；Router 重复登记不覆盖或关闭旧实例；生产仍仅一个组。
- [x] AC-02：组内合法读写正常，越界读写在 admission 前拒绝，错误映射正确且没有写入副作用。
- [x] AC-03：NodeStorage 与 Router 构造不创建或登记 Peer；create_peer 后请求仍未命中，只有 add_peer 后可真实读写；生产与测试调用相同管理 API。
- [x] AC-04：完整 Config 只在入口解析并进入共享 GlobalCtx；Router 按私有方法读取超时、不保存副本，Peer 按配置自建 semaphore；默认值/schema 不变，配置消费权限与全部构造调用方同步迁移。

**依赖**：TASK-001。

**Task Contract / 验证**：[TASK-002](../task-contract/TASK-002.md) 的 Acceptance Mapping、Change Targets 与 Verification；精确文件及命令不在此重复维护。

## TASK-003：启动收尾与整体关闭

- [x] 任务交付完成

- [x] AC-01：创建、初始化、就绪、登记或 listen 失败时按归属收回项目资源；成功创建组等待 core/tick 与状态机释放；new 失败只声明内部 tick 已取消、不冒充 join；保留端口先预留。
- [x] AC-02：正常/错误服务退出均完成资源级关闭；重复/并发及等待者取消不丢收束能力，完成任务/permit 语义保持；状态机释放通知和可观察 core 停止原因已验证，不宣称捕获全部内部错误。

**依赖**：TASK-002。

**Task Contract / 验证**：[TASK-003](../task-contract/TASK-003.md) 的 Acceptance Mapping、Change Targets 与 Verification；精确文件及命令不在此重复维护。

## TASK-004：多组隔离与端到端验证

- [x] 任务交付完成

- [x] AC-01：测试通过空构造、逐项描述添加、Peer 创建和登记装配两个不重叠组，验证路由、revision、数据隔离与响应身份；不开放生产多组配置。
- [x] AC-02：单组真实 gRPC smoke、范围错误及关闭行为通过；全量 server 测试和静态检查无回归。
- [x] AC-03：不同实例的自定义超时、容量和存储/监听配置经真实行为证明生效且相互隔离；取消后 permit 语义保持，无重复解析、全局配置或配置缓存。

**依赖**：TASK-003。

**Task Contract / 验证**：[TASK-004](../task-contract/TASK-004.md) 的 Acceptance Mapping、Change Targets 与 Verification；精确文件及命令不在此重复维护。

## TASK-005：活文档回沉淀与验收归档

- [x] 任务交付完成

- [x] AC-01：活文档反映元数据、构造/添加分离、共享 Config 的消费权限与无缓存规则、范围及生命周期；保留 fresh-start 和未实现能力限制。
- [x] AC-02：逐项归档 AC/Contract 证据并完成相对链接和 Stage 索引检查；不自动封版。

**依赖**：TASK-004。

**Task Contract / 验证**：[TASK-005](../task-contract/TASK-005.md) 的 Acceptance Mapping、Change Targets 与 Verification；精确文件及命令不在此重复维护。


## TASK-006：移除本轮新增故障注入

- [x] 任务交付完成
- [x] AC-01：删除本轮创建/状态机/服务故障计划、专用开关及依赖测试，保留真实错误收尾与正常行为。
- [x] AC-02：删除相关现行文档要求和注入细节，明确旧验证范围已撤销；当前代码与文档检查通过。

**依据**：用户直接授权移除；主 Spec r6。前序终态为历史，不重开。
**Task Contract / 验证**：[TASK-006](../task-contract/TASK-006.md)。
