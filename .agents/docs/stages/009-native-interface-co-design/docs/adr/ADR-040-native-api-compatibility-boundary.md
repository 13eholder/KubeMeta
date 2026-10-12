# ADR-040：Go 精简兼容入口与 KubeMeta 原生服务协议分离

## 状态

已接受（2026-10-11 用户明确选择 B，并要求复制必要 etcd 客户端/proto、定义原生错误、由客户端转换、修改 Rust 服务端；随后授权创建 Stage 009，协同设计 Server、Client、Scheduler）。

接受范围仅限下文已明确的架构方向，不代批 D01–D40 中的方法签名、字段、错误封装、重试规则或首批完整交付边界。

## 日期

2026-10-11。

## 上下文与问题

现行 Rust Service 使用 etcd proto 接收请求、裁剪完整 etcd 消息中的不支持形状，并构造 etcd 响应。Multiple-Raft 设计虽然已经分配了客户端访问 Scheduler/Store 的路由责任，具体数据面方案仍在扩展 etcd RequestHeader。

唯一上层应用是 Kubernetes，且接入依赖自制 Go 客户端。Go 调用面使用必要的 etcd 派生结果与错误，不要求内部 Server/Scheduler 复制 etcd 的 wire 协议。把两者混为同一契约，会让 Server 为协议中不需要的字段保留检查，并把原生 Region/epoch 等概念加入兼容消息。

用户选择方案 B：精简参数接口，返回必要的 etcd 兼容结果与 error；原生错误由 KubeMeta 定义，再由 Go 客户端转换。

## 决策

1. **分离三种契约**：Go 兼容调用面、KubeMeta 原生 RPC、内部领域 Command。共享概念不要求共享消息类型。
2. **Go 入口采用 B**：只暴露调用者必须的方法与精简参数，返回必须的兼容结果与可识别错误；不以实现完整 `clientv3.Client`、通用 Txn builder 或所有 etcd options 为目标。
3. **复制必要的上游代码**：以 etcd v3.6.5 为来源，将必要客户端与 proto 代码纳入当前项目，保留来源与许可证。确切文件、生成物、类型身份和依赖闭包在 D01–D08 裁定，不先复制完整客户端再长期保留死代码。
4. **原生协议归入 `kubemetapb`**：统一组织对外原生服务、Store/Peer/Region 等元数据以及 Scheduler 协议；Go 与 Rust 消费同一份原生 schema。物理目录、package、字段及生成方式尚未冻结。
5. **原生错误由客户端适配**：Rust 服务端定义并返回原生请求错误及必要详情；Go 客户端负责原生分类、路由处理和兼容错误转换。内部不变量/运行失败的性质继续受高优先级规则约束，不把全部 Rust 错误强行改成一个公共大枚举。
6. **Rust 服务端切换原生入口**：Go 的结果兼容不等于 Server 的 etcd wire 兼容；最终迁移所有受影响调用者和测试，移除被替代的旧服务路径，不默认新增独立 etcd 网关、双协议兜底或默认 Region 1 路径。
7. **三方共同确定接口**：方法、请求/结果形状、错误、元数据、路由与重试必须共同审阅；不能先冻结其中一方，再以假字段或额外兼容分支弥补其他两方。

## 未由本 ADR 批准的事项

- D01–D40 中列明的未决细节，以[完整清单](../../../../design/kubemeta-client-server-scheduler-discussion.md)为唯一议题来源。
- 响应头错误与 gRPC details 的具体选择、enum/oneof 形态、公开错误识别方式。
- Go 本地派生类型是否要求上游类型身份、原生 namespace 的具体名称。
- Scheduler 启动/分配/查询/心跳/TSO 的本轮实现范围，纯内存与持久化/恢复阶段的衔接。
- 尚未回写的 C1–C7 对应活文档变更、额外模块依赖或恢复承诺。
- Watch、Compact、LeaseGrant、Status 的业务实现，不因复制消息或创建 Stage 自动进入本轮。

## 考虑的替代方案

- A：精简方法集合，但接收完整 etcd 请求消息。仍需在 Go 入口裁剪不支持字段；用户明确选择 B，故不采用。
- 在 Rust Server 保留完整 etcd wire，再通过扩展字段表达 Region/epoch：混淆兼容入口与原生执行协议，不作为本轮方向。
- 原生 proto 内嵌整份 etcd Txn 操作树：无法在消息结构上消除通用形状，不符合精简入口与当前单点能力目标。
- 同时维护原生服务与默认 etcd wire 入口：引入第二条长期调用路径；本轮以完整消费者迁移后的 clean cutover 为目标。
- 成功兜底或填充不存在的业务信息：产生 fake 语义，与用户要求冲突，不采用。

## 后果与验证门禁

- 正面：兼容转换在 Go 边界集中；Server 协议仅表达真实能力；元数据和请求错误可以按 Multiple-Raft/Scheduler 的需求设计。
- 代价：需要迁移 Go 调用者、Rust Service/服务注册、生成入口、错误映射及既有直接 etcd RPC 测试；复制代码形成项目维护的分支，来源记录不能省略。
- 架构门禁：按 D37 冻结本轮范围，补齐相关 ADR、Spec/API 契约、Plan/Task；涉及 C1–C7 的条款先同步高优先级活文档，才可编码。此 ADR 不单独产生 READY Contract。
- 行为验证：最终以 Go→Scheduler/原生 Rust RPC 的实际调用、Range/单点 CAS 的业务结果、原生错误转换、路由与写结果确定性为证据；不得只用字段复制、文本匹配或 mock echo 证明兼容。
- 当前仅完成方向记录，尚未执行上述运行验证；不做注入/冒烟测试，不增加生产测试埋点。

## 实施结果（Stage 009，2026-10-12 补记）

方向已落地：kubemetapb 四 schema 为唯一类型源；client/go 以固定工具链从唯一源生成兼容 DTO 并提供必要 Go ABI/包装（源码级，7C 运行延后）；Rust 服务端原子切换为原生 kubemeta.v1.Kv（Range/CompareAndMutate），旧 etcd wire 删除；跨语言真实 RPC（历史 R=1/H=2、失败 CAS 无副作用）与消费者 ABI 编译见证通过。证据见 Stage 009 [STAGE 验证结果](../../STAGE.md)与[实现审查记录](../../verify/implementation-review-log.md)。
