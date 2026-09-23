# ADR-036：按操作语义划分错误边界与系统不变量

## 状态

已接受（2026-09-23 用户整体接受），实现于 Stage 007 四任务并逐项验收；文档修订 r4。裁定历程：用户先逐项裁定描述先行的 Peer 创建模式、库导出错误保留实际可达来源、按底层类型最小透明分支，后整体接受本篇；权威系统不变量以[活文档](../../../../architecture/invariants.md)为准，冲突时先停止并回到用户裁定。

## 日期

2026-09-23。

## 上下文与问题

当前 `server/src/node.rs` 的 `StoreMeta::add_region`、`region_bounds`、`create_peer`、`bootstrap`、`build_raft`、`ready` 在内部大量返回 `anyhow::Result`：既把重复/非法 Region 等装配错误变成可继续处理的返回值，也提早擦除目录、DB、Raft 运行失败的类型。`server/src/router.rs::Router::register` 对重复 Peer 返回 `RegisterError` 并允许旧实例继续服务；该行为及测试、历史请求路径与用户确认的 Store 不变量冲突。`SharedStorage::open` 先将 RocksDB 错误擦除为 `anyhow`，而 `RaftLogStore` 局部已采用具名 `LogStoreError`。`append` 的失败回调用字符串包装，函数返回值用另一次 `StorageError` 转换，诊断分类分裂。

错误分类直接影响调用方行动：请求未路由需要返回错误；admission 后丢回执不能声称未提交；内部描述/登记矛盾不能伪装为可恢复 I/O；实际 DB/编码失败不能 panic。现有 `PeerError` 到 `tonic::Status` 的显式转换提供可保持的协议边界。

## 已裁定的原则与约束

1. **最高优先级**：[系统不变量](../../../../architecture/invariants.md)高于旧实现、历史 Stage 及其他冲突文档。一个 Store 对同一 Region 至多一个描述和一个已登记 Peer；ID 不能为 0 或 `u64::MAX`；描述为非空有限区间且组间不重叠，发布后描述不可变。重复/非法/重叠的内部装配与登记必须 fail-fast，不通过可恢复的 `Result` 继续服务；fail-fast 不另定义所有构建模式下的进程退出方式。
2. **请求错误保留出口**：未注册 Region（含缺失/0）经 Router 精确匹配失败，当前返回 `Unavailable`；Peer 发现 route 与自身 Region 不一致返回可捕获 `RegionMismatch`，当前映射 `Internal`，不得改成 panic。非法业务形状由 service 拒绝；Region 范围门禁在 admission 前拒绝，无写入副作用。
3. **真实运行失败保留原因**：目录、RocksDB、Raft 初始化/就绪、存储 I/O/编解码属于运行失败。错误类型按上层操作需要采取的行动区分；内部不预先 `anyhow` 擦除；`std::error::Error::source` 或对应具名上下文保留可用原因。仅在不再按类别决策、只需报告与退出的边界可转 `anyhow`；gRPC 仍显式映射为 `tonic::Status`。不对每条文字创建一层无意义的包装类型。
4. **写路径按阶段区分**：permit/admission 尚未成功、成功入队后等待回执、业务成功是不同阶段。当前单 voter、无入站 Raft 复制、普通 Txn 的回执内层错误预期仅是追加前 Leader 拒绝，可映射 `Unavailable`；外层丢失及 admission 后等待超时是 `OutcomeUnknown`，当前映射 `DeadlineExceeded`。不得从上游 `ForwardToLeader` 变体名推广为所有部署形态下都未追加或可安全重试；路径证据见[OpenRaft K1–K3](../../../../domain/openraft.md)。保留 admission 后 permit 与 receiver 的无 await 转交规则，不因错误重构提前释放容量。
5. **读屏障与状态机**：屏障失败/超时返回可捕获错误；屏障成功后同组完整 `AppliedView.last_applied` 落后于 `read_log_id` 则 fail-fast，不能只比较 index、也不能返回陈旧读。Blank/Membership/无 keyspace change 的应用进度仍须发布。Txn compare 失败和空删除保持业务结果；单 key 在 Command 转换确定，不在 MVCC 重复校验写事务形状；本轮不处理 revision 上限。
6. **日志错误双出口**：`RaftLogStore` 内保持 `LogStoreError`，在 OpenRaft trait 边界转换为其 `StorageError`。`append` 成功回调只可在同步落盘完成后调用，回调恰好一次；实际失败返回错误而非 panic。失败分支可先构造 `StorageError`，克隆体作为 `io::Error::other` 交回调，原体返回，以同一 `Logs/Write` 分类替代字符串复制。OpenRaft 的 `AnyError` 会保存可序列化的类型名/文本等诊断，**并非保留可 downcast 的原始 RocksDB 错误对象**；见[OpenRaft K5](../../../../domain/openraft.md)。
7. **受信前提**：当前生产固定 Region 1、单节点单 voter、启动前空目录由部署方保证；不因为错误重构添加空目录检测、快照/恢复、故障注入、关闭检测或多节点兼容层。
8. **描述先行，不新增发布流程**：沿用现有顺序，在未共享的 `StoreMeta` 中建立描述并移入 `GlobalCtx`，`NodeStorage::create_peer(region_id)` 仅创建该 `region_id` 已在 `region_meta` 中描述的 Peer，然后 `add_peer` 登记；不拆分为新的创建/描述发布协议。传入未描述 ID 是内部前提违反，须 fail-fast；真实 Raft 构造/就绪失败仍是可返回的运行错误。不得因这项裁定把外部未注册 Region 请求改成 panic。
9. **库导出错误薄包装**：`Config::load` 和 `Server::bind` 返回可分类的具名错误。最小分支按实际可达的底层错误类型透明包装，并保留它真实提供的 `source`；同为 `std::io::Error` 的目录与套接字失败不因阶段不同而自动分成两个公开变体。只有调用方确有不同处理动作时才增加阶段信息；不得从文本/布尔标记派生错误类别，也不以 `Box<dyn Error>`/`anyhow` 迫使调用方 downcast 才能识别常见错误。直接 `SharedStorage::open` 的 DB 打开失败可保留原始 RocksDB 对象；经 OpenRaft storage trait 的失败只得到其 `StorageError`/`AnyError` 分类与类型名、文本等快照，不能恢复原始 DB 对象。避免每个转发函数创建同义错误类型；公开类型由模块根导出，`Server::serve` 不在此次签名变更内。

## 模块责任与拟议转换点

- `config`：`Config::load` 的公开类型只需分别透明包装文件读取 `std::io::Error` 与解析 `toml::de::Error`；解析函数可直接返回原生解析错误。
- `raft`：RocksDB/open 与日志编解码保持原始或局部具名错误；OpenRaft trait 实现的出口服从 `StorageError`/`io::Error` 签名，不引入 `anyhow`。
- `node`：描述/登记与 `create_peer` 未描述 ID 走 fail-fast；保留描述先建立、共享后仅创建已描述 Peer 的现有装配模式。目录与直接 DB 打开失败保留原始来源；Raft 创建/就绪失败保留 OpenRaft 实际返回的分类及可得诊断，供 `Server::bind` 的薄包装公开；不重做发布边界。
- `router/peer`：请求派发与请求级状态返回 `PeerError`；未注册 Region 与 `RegionMismatch` 始终可捕获；入队前后按结果确定性区分。
- `service/server`：请求层保持现有穷举 `PeerError → tonic::Status`，无文本猜码或 Raft 错误泄漏；`Server::bind` 按实际可达类型透明包装 I/O、直接 DB 打开错误与 OpenRaft 原生返回错误（包括 storage trait 的 `StorageError` 快照），不自动区分相同 I/O 类型的套接字/目录操作。不可把 OpenRaft `AnyError` 描述成可 downcast 的原始 RocksDB source；`bin/server.rs` 在启动失败时立即终止并打印可得来源链，不必在每个库函数 panic；不对 `Server::serve` 扩大签名改动。

## 裁定范围与待审事项

用户本次明确**维持现有模式，不新增拆分**：描述先加入 `StoreMeta`，只允许为已描述 Region 创建 Peer，创建后再登记到 Router；不设计额外发布协议。旧 r1 将这项接口列为架构阻断的文字已被本修订取代；历史讨论保留在上下文中，不作为当前实现要求。

用户已同意 `Config::load` 和 `Server::bind` 更改为可分类的导出错误，偏好原始错误的薄包装；随后明确暂按实际可达底层类型的最小透明分支处理，不为目录与套接字等同源 `io::Error` 派生阶段类别。库函数返回真实启动失败后，进程入口立即终止启动并输出来源链；内部不变量仍在发生处 fail-fast。OpenRaft storage trait 本身将适配器底层错误转为诊断快照，薄包装只能保留其返回的错误，不能反向恢复底层对象。尚待审阅的是本篇其余提议、Spec 中的具体原生类型与调用方迁移、Plan/Task；未把未确认的 OpenRaft 类型或 `Server::serve` API 变化当作既定决策。

## 考虑的替代方案

- 全层统一 `anyhow::Result`：少写类型，却无法穷举判断不变量、请求级重试与真实运行故障，拒绝。
- 先创建 Peer 后发布描述、可变共享描述表或额外原子发布机制：当前明确维持描述先行，不引入新协议。
- `Config::load`/`Server::bind` 继续返回不可分类的 `anyhow::Error`、`Box<dyn Error>`，或用文本/布尔标记派生新错误族：无法以最小类型化分支直达原始 source，拒绝。
- 仅因发生阶段不同就把同一种 `std::io::Error` 拆成公开 `Socket`/`BootstrapDirectory` 分支：当前调用方没有分阶段处置需求，暂不引入；未来有真实行动差异再另行裁定。
- 各模块均自建一层透传错误或一个全局大枚举：重复包装，耦合无关模块；按调用方动作定义必要错误，拒绝无语义包装。
- 重复 Region 返回错误并继续服务：违背最高优先级 Store 不变量，拒绝。
- 所有 OpenRaft 内层错误一律结果未知，或一律保证安全重试：前者过度擦除当前已核实的入队前拒绝路径，后者超出适用拓扑；按产生路径和阶段区分。
- 回调先格式化为字符串：抹去 `StorageError` 的 `Logs/Write` 分类并重复分配错误文本，改为同一错误值克隆。
- 借错误处理机会重做 Peer 发布、MVCC 容量边界或恢复：均未裁定或明确排除，拒绝。

## 后果与验证门禁

受影响的函数签名、调用方、旧测试（尤其重复注册后继续服务）及活文档必须在实施时同步迁移；不修改历史已封版 Stage。验证至少覆盖装配矛盾 fail-fast、未注册与 RegionMismatch 的可捕获行为、正常读写及超时分类、真实启动失败的可诊断来源、OpenRaft append 回调分类和真实 server 路径。不为原型加入故障注入设施；无法以既有测试稳定制造的真实错误用临时 smoke/直接场景证明，避免无行为价值的永久测试。

**门禁**：描述顺序、导出薄包装及最小底层类型分支先经用户逐项裁定，后整体接受；合同输入版本经 Main 核验后逐份 READY、串行实施，2026-09-23 四任务全部验收。本节为流程记录。
