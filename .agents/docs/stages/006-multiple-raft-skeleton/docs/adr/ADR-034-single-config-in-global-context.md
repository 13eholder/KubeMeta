# ADR-034：单次解析、共享 Config 与按需读取

## 状态

已接受，修订 r1。依据是用户允许将单次解析的 Config 注入 GlobalCtx，并明确要求组件不缓存配置字段，通过私有方法从 Config 获取；本次要求将讨论整理为文档并经 reviewer 审阅。接受范围是以下配置原则，不代替 ADR-032 的其他设计批准，也不构成实现许可。

## 日期

2026-09-22。

## 上下文

生产入口 server/src/bin/server.rs::main 已经只调用一次 Config::load。复杂性来自解析后的字段搬运：Server 拆开 Config，NodeStorage 接收 NodeConfig/StorageConfig，再构造 RouterConfig，Router 保存 command_timeout；Peer 的 Semaphore 由节点构造后传入。r3 文档继续保留了这些中转参数。

## 决定

1. GlobalCtx 持有 Config 与唯一 StoreMeta，各组件共享同一个 Arc<GlobalCtx>。Config 不单独套 Arc，不加锁，不建立全局静态配置。
2. 生产仅入口解析配置；Config 移入上下文后不可变。配置文件修改不影响运行中节点，不做热更新或组件内重新加载。
3. 组件按职责通过私有方法按需读取配置，不复制保存配置字段或子配置。删除 RouterConfig 与 Router.command_timeout；Router::command_timeout 从 ctx.config 即时构造 Duration，不缓存。
4. 配置派生的运行资源不是配置副本：Peer 保留 Semaphore，但不额外保存容量；创建 Peer 时从共享 Config 取得容量。数据库句柄、请求 deadline、关闭状态等仍正常持有。
5. 默认值与 TOML schema 留在 config；组件不重复设置默认值、不增加 clamp/兜底或重新验证部署方保证的输入。Config::new 测试/库构造入口与现有配置键保留。
6. Config 是启动输入，StoreMeta 是运行身份与本地 Region 描述。仅构造 StoreMeta 时读取配置身份，之后响应与 Raft 本地 ID 统一消费 StoreMeta；不是两个可独立修改的权威。
7. 不把 GlobalCtx 传入 MVCC/Command，不将副本本地配置变成确定性状态机输入。SharedStorage::open(path) 和 OpenRaft Config 保持底层接口，由 node 消费存储目录与库级必要参数，不让 raft 反向依赖 node。
8. Router 增加对 node::GlobalCtx 的只读数据依赖，与 Peer 的既有数据依赖同类；二者只允许读取职责相关项，不调用节点装配或把上下文当服务定位器。此许可随本次实现更新模块白名单，不视作现有代码已经符合。
9. 与 ADR-033 一致：上下文属于构造依赖，允许注入；NodeStorage/Router 仍先空构造，Peer 创建和登记继续分离。

## 考虑的替代方案

- 拆分并缓存每组件配置：字段搬运与多份表示没有独立语义，拒绝。
- 首次读取后缓存 Duration：用户明确要求单一配置来源；毫秒转换不分配，无需缓存。
- 全局静态或可变配置：破坏实例隔离，引入同步/热更新语义，拒绝。
- 删除所有派生状态：Semaphore 和数据库是运行资源而非配置副本，不采用。

## 后果

替代 ADR-032 r3 中 GlobalCtx 仅含 StoreMeta、RouterConfig/容量透传的提议；不改变配置文件格式、默认值、错误类别、目录前提或数据格式。共享 Config 扩大字段可见范围，因此消费权限必须在模块白名单与契约中限定。

具体行为及接口见 [Config Spec](../../spec/shared-config.md)；整体骨架见 [主 Spec](../../spec/multiple-raft-skeleton.md)。
