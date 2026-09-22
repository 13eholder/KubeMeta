# Spec：GlobalCtx 中的唯一 Config

**修订**：r2，2026-09-22。**状态**：已批准。配置 CFG-01—09 不变；仅同步 Peer 生命周期参数。TASK-002 仍消费 [r1 基线](../verify/baseline-config-r1.txt)，TASK-003 迁移新增参数。

依据：[ADR-034 r1](../docs/adr/ADR-034-single-config-in-global-context.md) 的已接受配置原则与 [ADR-033](../docs/adr/ADR-033-construction-and-resource-registration.md) 的构造/添加分离。本文管理配置细节；主 Spec 引用本文，不建立第二套规则。部署格式与默认值不变。

## 目标与边界

CFG-01：生产 server/src/bin/server.rs::main 仅一次 Config::load，再将 Config 所有权传给 Server::bind；其他组件不解析或重新加载文件。Server::bind(Config) 继续供库调用者/测试提供配置，不强制这些调用方访问固定文件。

CFG-02：GlobalCtx 在 node 根定义为下列形状，所有组件共享一个 Arc<GlobalCtx>。Config/StoreMeta 发布后不可变，不给 Config 单独套 Arc/Mutex，不存储第二份 Config 或 NodeConfig/StorageConfig 克隆。

```rust
pub(crate) struct GlobalCtx {
    pub(crate) config: Config,
    pub(crate) store_meta: StoreMeta,
}
```

CFG-03：组件不缓存配置值。Router 删除 RouterConfig 与 command_timeout 字段，持 ctx: Arc<GlobalCtx>；私有方法 fn command_timeout(&self) -> Duration 每次由 ctx.config.node.command_timeout_ms 转换。txn/range 在既有 resolve 成功后生成请求 deadline，使用方法而非字段。Duration 转换不分配，无缓存、无 reload、无局部默认值；请求 deadline 是运行状态，不是配置副本。

CFG-04：Peer::new 删除 permits 参数，根据 ctx.config.node.admission_permits 创建本组 Arc<Semaphore>；不另存容量字段。Peer clone 共享本组 semaphore，不同组独立。请求取消与完成任务持 permit 至终结的语义不变，不新增可覆盖配置的生产 constructor。测试通过上下文配置控制容量，不手工注入第二份配置。

CFG-05：node::bootstrap 从 ctx.config.storage 借用目录参数，创建目录并打开 SharedStorage；不克隆 StorageConfig、PathBuf 作为长期字段。SharedStorage::open(&Path) 仍保留，具体数据库持有的资源句柄不算配置副本。OpenRaft Config 是第三方库输入，继续在 build_raft 创建；不向 raft/MVCC/Command 注入 GlobalCtx。

CFG-06：Server::bind 从传入 Config 的身份字段建立 StoreMeta，显式 add_region 添加固定描述后，将两个值移入 GlobalCtx；再从 ctx.config.network.listen_address 预留端口，成功后调用 node::bootstrap(ctx)，最后 listen。构造上下文无目录/数据库副作用；保留端口冲突不消耗 fresh 目录的行为。生产 Region 集合由 Server 的启动编排固定；测试在共享前自己逐项 add_region，不新增自定义 Region 配置。

CFG-07：仅 StoreMeta 初始化读 config.node.cluster_id/member_id；运行请求响应和 Raft ID 使用 StoreMeta.cluster_id/store_id。TOML member_id 与 wire member_id 不改名。Config 与 StoreMeta 创建自同一启动输入，调用方不得故意构造身份不一致的上下文；不在组件内重复校验。

CFG-08：配置的 schema、default、deny_unknown_fields 与可信部署前提保持；不添加额外校验、隐式 fallback、clamp、文件监视或热更新。每个测试实例持有自己的上下文；一个实例配置不能影响另一个实例。

## 接口与消费权限

下列为本次最终目标，均不改变 Server/Config 的 crate 公共入口。

| 文件 / 符号 | 目标 |
|---|---|
| config.rs / Config::load、new、from_toml | 保持签名、schema、默认值与错误；无需修改生产解析逻辑 |
| bin/server.rs / main | 保持一次 load，再 Server::bind；不新增解析点 |
| server.rs / Server::bind | 保持 async fn bind(config: Config) -> anyhow::Result<Self>；共享前准备 StoreMeta，然后建立唯一上下文 |
| node.rs / NodeStorage::new | fn new(ctx: Arc<GlobalCtx>, storage: SharedStorage) -> Self；内部 Router::new(ctx.clone())，不接收配置副本、容量或 Region 列表 |
| node.rs / bootstrap | async fn bootstrap(ctx: Arc<GlobalCtx>) -> anyhow::Result<NodeStorage>；只从 ctx 读存储配置，消费已添加完的 Region 描述，逐项 create_peer/add_peer |
| router.rs / Router::new | fn new(ctx: Arc<GlobalCtx>) -> Self；创建空注册表 |
| router.rs / Router::command_timeout（拟新增私有方法） | fn command_timeout(&self) -> Duration；按需读 Config |
| peer.rs / Peer::new | 最终 fn new(region_id: u64, ctx: Arc<GlobalCtx>, raft: Raft, view_reader: ViewReader, sm_released: tokio::sync::oneshot::Receiver<()>) -> Self；独立 semaphore 仍由 Config 创建，释放通知是运行依赖而非配置；TASK-002 中间态先保留四参 |
| node.rs / test_support::configs | 现有返回 (NodeConfig, StorageConfig) 改为 Config，供同 crate 测试共享完整配置；不是新增配置解析路径 |

CFG-09：模块出口许可精确限定如下，TASK-002 直接更新 module-boundaries 活文档许可，不能等待 TASK-005 再补授权：

- router → node::GlobalCtx：仅读取 config.node.command_timeout_ms，不调用 node 装配；删除 RouterConfig 出口。
- peer → node::GlobalCtx：读取本 Region 描述及 config.node.admission_permits；禁止反向调用节点装配。
- server → node/config：构造 StoreMeta/GlobalCtx，读取监听地址，调用 bootstrap；不扩大到 peer/router/raft。
- node → config/router/peer/raft：上下文、目录及资源装配；运行身份从 StoreMeta 消费。
- 其他白名单不变。读取嵌套配置字段属于已授权数据出口消费，不允许调用方依赖 config 内部子模块或新增配置解析。

## 文件与迁移

TASK-002 负责生产变更：server/src/node.rs、router.rs、peer.rs、server.rs、service.rs（原范围错误职责）、service/kv.rs 的测试装配；并更新 .agents/docs/architecture/module-boundaries.md 的配置数据许可。service 生产层不直接消费 Config，响应身份仍由 StoreMeta 提供。

迁移所有 RouterConfig/旧 Peer::new/旧 NodeStorage 构造调用；删除过时字段、参数和测试手工 semaphore 注入，不保留别名。TASK-001 只交付元数据中间态，不预先新增无消费的 Config 字段；TASK-002 原子加入字段并迁移全部初始化点。

## 验证与验收

- CFG-01/02/08：主模型检查 main 是唯一生产 load 调用方、无组件内文件访问/配置全局变量、无持久配置克隆；配合独立上下文行为测试。不得用字段值/Arc 地址/源码文本断言代替运行行为测试。
- CFG-03：先等待两个真实组就绪，配置 A=500ms、B=20000ms，各自第一笔请求附独立 gate。记录各自 Router 请求起点，并确认 Admitted/AtDelivery；gate 不释放时，A 必须在自己起点后 2s 内返回 OutcomeUnknown，B 到自己起点后 2s 仍未返回，随后释放 B gate 验证成功。观察界不是收到 gate 事件后重新计时；未及时 admission/AtDelivery 或返回 admission 前 Unavailable 都不能算通过。这个宽容区分能使硬编码默认 3000ms 或同一超时失败，不断言精确毫秒。看门狗只防死锁、明显晚于观察界，所有分支都释放 gate 并收束工作；不依赖固定 sleep 推断先后，不新增时间控制依赖。
- CFG-04/08：两个独立上下文容量分别为 1、2，各自真实组仅挂起第一笔请求的首次结果交付。第二笔在容量 1 实例等待 permit 并最终 Unavailable，在容量 2 实例可 admission 并成功；取消第一笔调用方仍不能提前释放其 permit。现有 TestGate 是一次性交付闸门，不宣称可挂住任意 N 笔。结束释放两个 gate、收束实例；不添加全局配置或生产故障开关。
- CFG-05/06：沿用 bind 冲突的目录无副作用验证；独立配置目录/端口的真实 Server CAS/Range smoke 证明启动参数生效。
- 结构审阅：Router 没有超时配置字段；NodeStorage 不保存容量/子配置；Peer 仅保存运行 semaphore；必要接口与模块依赖符合表格。该审阅与行为证据同时满足才可验收。

[任务表](../tasks/todo.md) 的 TASK-002/AC-04 与 TASK-004/AC-03 为配置验收入口，TASK-005/AC-01 回沉淀最终文档；具体权限与命令分别见 Contract。生产变更只在 ADR/Spec/Task 批准并通过 READY 后开始。

## 命令、风格与非目标

技术栈不变：Rust 2024、Tokio、OpenRaft =0.9.25、tonic；不新增依赖。私有读取方法放在各消费结构 impl；测试命名遵循 test_<场景>_<行为>，只测试可观察契约。

聚焦检查：cargo check -p server；cargo test -p server --lib router::；cargo test -p server --lib peer::；cargo test -p server --test server test_bind_conflict。最终由主模型执行 cargo test -p server、cargo fmt --all -- --check、cargo clippy -p server --all-targets -- -D warnings。

不做：配置热更新、环境变量/CLI 覆盖、Config 重设计、任意配置校验扩张、全局单例、状态机消费本地配置。配置结构可见不意味着各组件可以读取无关字段或扩大自身职责。
