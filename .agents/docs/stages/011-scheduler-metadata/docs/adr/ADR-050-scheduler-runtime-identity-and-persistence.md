# ADR-050：Scheduler 身份、运行时组件与持久化边界

## 状态

已接受。2026-10-15 用户逐项裁定统一 ID 序列、Store 身份来源、URL 更新、同步已发前沿、硬写失败停服、Scheduler 重启及单成员身份；`SchedulerDesignReviewer2` 对设计草案和最终落盘文档完成多轮对抗审查，最终结论为 AGREE，无剩余阻断。

本 ADR 整体取代 [ADR-049](./ADR-049-scheduler-metadata-authority-and-layout.md)。完整结构、函数与 RPC 行为以当前 [Spec](../../spec/scheduler-metadata.md) 为实施合同。

## 上下文

ADR-049 将 `cluster_id` 和 `store_id` 视为 Store/Scheduler 各自配置，把 AllocId 缩为单次 Peer 发号，并禁止同一 Store 更新地址。后续决定改为：Scheduler 持久化集群身份，Store 通过发现取得身份，Store／Region／Peer 共用一个 ID 序列，同一 Store 可原子更新双 URL。

现行数据面仍有 standalone Server 固定 Region 1 的真实路径；Scheduler 元数据尚未接入 Server。新设计必须同时满足：

- Scheduler 侧不把初始 Region ID 固定为 1；
- 当前 standalone 实然路径不被文档误写成已迁移；
- 硬状态同步写与内存发布不因请求取消、并发或 RocksDB 返回错误而分叉；
- 本阶段不吸收 RemoveStore、Split、补副本、TSO、Server 启动接入或 Go 网络客户端接入。

## 决定

### D1：集群和成员身份

- Scheduler 的 `cluster_id` 是必填非零配置。首次打开空 Scheduler 数据目录时，与 Allocator 初始记录在同一同步批次持久化；以后启动必须与持久化值严格一致。
- Store 不配置 `cluster_id`。新 Store 从 `GetMembers` 获取并持久化 `{cluster_id, store_id}`；已有身份只与 `GetMembers` 返回值核对。身份文件的耐久写入和 Server 启动编排属于后续接入工作。
- 单节点 `SchedulerMember.id` 和 `leader_member_id` 固定为 1；通告 URL 来自当前配置，不作为硬状态，允许重启时改变。
- Store／Region／Peer 使用统一序列，数值在三个语义域中也全局唯一。类型层仍以 `StoreId`、`RegionId`、`PeerId` 区分，禁止混用。

### D2：组件与依赖方向

运行时业务结构固定为：

```text
Scheduler { metadata, allocator }
    ├── Metadata { cluster/member, MetaStore, commit, published, fatal }
    │     ├── PublishedMetadata { stores, bootstrap, regions, claims }
    │     └── MetaStore（私有业务 schema，消费共享同步 RocksDB 机制）
    └── Allocator { metadata, window, state, issued_end }
```

- `Scheduler` 本体实现 tonic 生成的 service trait，只负责协议校验、转换、错误编码和调用 Metadata／Allocator。
- `Metadata` 是唯一硬状态提交和内存发布协调者；`StoreRegistry`、`RegionView`、Bootstrap 和 ID claims 是其内部状态，不是并列顶层组件。
- `Allocator` 独立拥有序列状态，但只能调用 `Metadata::persist_allocator`，不得绕过 Metadata 直接写 RocksDB。
- `MetaStore` 不定义可替换 trait；其 key layout、编码、提交顺序和 poison 语义归 Metadata，底层使用 ADR-051 接受的 `Arc<kubemeta_rocksdb::Db>`。Config 是启动输入，不是运行时业务组件。

### D3：Allocator 的两个持久化前沿

Allocator 保存排他边界：

- `issued_end`：`[1, issued_end)` 已由成功的 AllocId 同步消费；
- `reserved_end`：窗口排他上界，满足 `issued_end <= reserved_end <= u64::MAX`。

每次合法 AllocId 都同步持久化新的 `issued_end`；扩窗时同一 WriteBatch 也推进 `reserved_end`。因此重启从 `issued_end` 继续，尚未消费的预留尾部可安全复用。窗口不再被描述为实际发号证明。

`count` 只接受 `1..=10000`；零值和超上限为 `InvalidRequest.argument(field="count")`。ID 0 与 `u64::MAX` 永不发放；耗尽返回类型化 `IdExhausted`，不回绕。

分配由不可随请求取消的内部 commit task 执行。该任务持有 Allocator state lock 贯穿计算、持久化和内存／AtomicU64 发布；外层请求取消只丢响应并留下合法空洞，不能导致重复发号。

### D4：硬状态提交、发布和失败

所有硬变更遵循：

```text
不可取消的 commit task
→ 获取 Metadata.commit
→ 重查实例未 poisoned
→ 在 published 读锁下完成条件检查并释放
→ RocksDB 单 WriteBatch + sync=true
→ published 写锁内完整发布
→ 返回成功
```

- Bootstrap 记录与初始 RegionView 同一次发布；PutStore 记录与两个 URL 索引同一次发布。
- `published` 使用短同步 `RwLock`，绝不跨 `.await`；不使用整个视图的 ArcSwap copy-on-write，避免心跳复制全部索引。
- RocksDB 同步写返回错误时，是否落盘未知。首个错误进入 `FatalState`，实例永久 poisoned，失败请求不发布内存状态，所有元数据 RPC 停止业务处理，流终止，服务关闭。
- 失败 RPC 的结果为未知。相同 Bootstrap／PutStore 可在重启后按完整请求幂等重试；AllocId 重试是新分配，不承诺返回原范围，允许空洞。不得把错误描述成确定未生效。

### D5：Store 注册与 URL 更新

- Store 记录为 `store_id + client_url + peer_url`；不在本阶段引入 OFFLINE/TOMBSTONE、RemoveStore、租约或进程 fencing。
- URL 通过新增 workspace `url = "2"` 解析。仅允许 http/https、显式 host 和显式端口；禁止用户信息、query、fragment、非根 path。规范形式固定为 `scheme://host:port`。
- 显式端口从原始 authority 解析，不能仅依赖会消隐默认端口的 `Url::port()`；host 使用 url crate 的小写／IDNA／IP 解析结果，规范串手工拼装。IPv6 zone-id 拒绝。
- client_url 与 peer_url 规范化后必须不同。所有已注册 Store 的两类 URL 组成一个唯一集合；无释放路径。
- 同一 Store、同一规范记录幂等且不写 DB；同一 Store 的地址变化允许，冲突检查时排除自己的旧记录，持久化后原子替换记录与双索引。其他 Store 占用任一角色 URL 返回 `AddressOccupied`。
- 持久化 URL 启动时重新规范化并要求逐字节相等。url 主版本升级可能改变规范结果，升级依赖前必须验证或迁移现有记录。

### D6：Bootstrap、RegionView 和心跳

- Store 先注册，再为初始 Region/Peer 申请 ID。Bootstrap 的 Region ID 不固定为 1，范围仍为 `[/registry/, /registry0)`，epoch `(1,1)`，恰一个属于提交 Store 的 Peer。
- Store、Region、Peer ID 都必须低于已发布 `issued_end`，且通过 Metadata claims 全局唯一。claims 不单独落盘：Store 记录和唯一 Bootstrap 记录是完整持久化来源，启动时重建并核验。
- Bootstrap 幂等比较完整 StoreId 和完整 Region 描述，不能只比较三个 ID。不同完整记录返回 `AlreadyBootstrapped`，不覆盖获胜记录。
- RegionView 由 Bootstrap 发布静态描述，RegionHeartbeat 只更新内存 leader、term 和观察统计；不落盘 Region 缓存，不增加后台刷写。
- StoreHeartbeat 只更新 Store 统计；RegionHeartbeat 是 Region/Peer/leader 观察的唯一入口。未知 Region 不创建新 Region，响应不携带调度指令。

### D7：协议、布局与运行出口

- 保留现有 13 个 Scheduler RPC schema；实现其中 12 个元数据 RPC，`Tso` 返回 `UNIMPLEMENTED`。
- `Store.address=2` 更名为 `client_url=2`，新增 `peer_url=3`；有限区间类型统一为 `Interval`。
- `BootstrapRequest.store=2` 删除并 reserved，新增 `store_id=4`；AllocId 保留批量 count；PutStoreResponse 新增持久化后的 Store。
- 新增 `StoreNotFound=13`、`IdExhausted=14`；业务错误继续放 `ResponseHeader.error` 且 gRPC OK。只有 transport/codec、Tso 未实现和 poisoned runtime 使用 `tonic::Status`。
- `RegionRange` 迁移为有限 `Interval` 时，用户批准删除原“字段缺失表示无界限”这一条失效 proto 注释且不补写替代注释；脚本生成物随 schema 产生的注释变化不属于手工新增代码注释。
- 库导出 `Config`、`start`、`Server` 和具名启动／服务错误。`Server::serve` 区分正常外部关闭、tonic transport 失败和 hard-state fatal；二进制 main 负责最终报告来源链。

### D8：Scheduler 重启和阶段边界

Scheduler 重启恢复 cluster_id、AllocatorRecord、Store records 和 Bootstrap。RegionView 只从 Bootstrap 静态描述重建；leader、term、心跳统计等软状态等待新心跳。

这项恢复合同只覆盖 Scheduler 自身元数据目录。Store/Raft/MVCC 数据恢复、快照、备份、非空 Store 数据目录、Server 身份文件和启动接入均不由本阶段承诺。

生产装配允许两个互斥的受信形态：当前 standalone Server 固定 Region 1；经 Scheduler 元数据装配时使用发布的任意有效 Region ID。两种形态不得在同一部署混用。

### D9：Scheduler 网络生命周期

- `start` 按监听地址族创建 `TcpSocket` 并完成 bind，但不调用 listen；绑定成功后才打开 Metadata，保证 bind 失败不产生新的 Scheduler 持久状态。`start` 不接收 shutdown，不定义启动期间的 shutdown 取消。
- `Server` 持有 bound `TcpSocket` 和绑定后的 `local_addr`；`start` 成功只表示地址已预留，不表示端口已监听或服务 ready。
- `Server::serve` 调用 `TcpSocket::listen`。listen I/O 失败返回 `ServeError::Listen`，tonic 失败返回 `ServeError::Serve`，硬状态 poison 触发关闭后返回 `ServeError::Fatal`。serve 收束时若多个原因同时存在，固定优先级为 Fatal → Serve → 外部 shutdown；只有前两者均不存在时，外部 shutdown 返回 `Ok(())`。
- 这是 Scheduler 用户明确选择的两阶段生命周期；不套用 Server client endpoint 已接受的 bind+listen 单阶段合同。

## 考虑的替代方案

### 保留 Region 1 或将 Region 排除在统一序列外

拒绝。用户选择 Store／Region／Peer 的单一序列；固定 Region 1 会继续把数据面常量泄漏到控制面合同。

### 只持久化预留上界

拒绝。重启后无法区分已成功消费和仅预留的 ID；把预留上界称作实际发号证据会接纳未消费 ID。每批同步推进 `issued_end` 以换取精确恢复。

### 为每批发号保存独立凭证

拒绝。可以证明客户端批次，但需要额外记录和协议令牌；当前唯一性由持久化前沿和对象 claims 已能保证。

### PutStore 拒绝地址变化

拒绝。会让无 RemoveStore 的注册记录永久锁死旧地址。采用同身份条件更新和跨角色唯一索引。

### 通用 MetaStore trait 与内存故障实现

拒绝。当前只有 RocksDB 生产机制；提前抽象会扩大 API 和测试替身面。存储失败用真实错误路径与生命周期审查验证。

### DB 错误后继续服务

拒绝。RocksDB 返回错误时提交结果可能未知；继续服务可能让磁盘与内存权威分叉。采用 poison、停服和重启重载。

## 后果

- Store/Server 后续接入必须持久化 Scheduler 分配的身份，不能再把 Region ID 或 cluster_id 从本地配置固定出来。
- 每个 AllocId 都有一次同步硬写；窗口仅保留预留边界，不提供省略 issued_end 写入的性能优化。
- URL 更新是线性化硬写；当前没有删除 Store，注册过的 Store 仍永久占有其当前地址。
- Scheduler 可以从自身非空数据目录恢复，但路由 leader 在新心跳前为空。
- proto 改动要求单版本全量再生成和消费者迁移；不保留旧字段别名或兼容 shim。
- `url` 规范化行为成为持久化兼容条件，依赖升级需显式核验。

## 依据与验证

- 最高优先级约束：[系统不变量](../../../../architecture/invariants.md)。
- 错误边界：[错误处理原则与模式](../../../../conventions/error-handling.md)。
- 依赖行为与来源：[Scheduler 运行时依赖事实](../../../../domain/scheduler-runtime-dependencies.md)。
- 精确结构、函数、RPC 与验收：[Scheduler Spec](../../spec/scheduler-metadata.md)。
- 最终对抗审查结论：`SchedulerDesignReviewer2` AGREE；已关闭默认端口消隐、Allocator 持锁取消安全、缺失类型、消费者清单、活文档防腐及 overview 不变量冲突。