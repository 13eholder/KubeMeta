# ADR-017：先建立 OpenRaft trait 骨架

## 状态
已接受。用户授权先形成可编译骨架，再逐结构讨论实现；完成后不提交，待用户审阅。本决策不表示真实 Raft 已接入。
2026-09-15 补记：本文 D/R 类型选择已被 [ADR-019](./ADR-019-openraft-identity-command-reuse.md) 取代，目标改为 PeerCommand/PeerOutcome，Range 仍不追加日志；"不开启 serde"条款已被 [ADR-024](./ADR-024-serde-bincode-log-encoding.md) 取代（log 存储轮开启 serde 并以 bincode 编码 value）；其余骨架约束保持。下文保留原始骨架决策，不表示后续切换已随骨架实现。


## 日期
2026-09-15

## 上下文
当前请求仍由 Peer 直接执行 MVCC。先实现完整持久化会过早冻结字段和存储布局；只讨论目录又无法验证 OpenRaft 0.9.25 的真实类型约束。

## 决定
- 使用 `raft.rs` 统一声明类型和导出，内部为 rocksdb、wal、snapshot、state_machine、net 五个模块。
- OpenRaft 精确固定 `=0.9.25` 并开启 `storage-v2`；保留现有 `rust-rocksdb = 0.25` 依赖。不开启 serde、generic-snapshot-data、singlethreaded，不借骨架确定磁盘编码。
- 结构体无字段；必需 trait 方法使用带语义提示的 `unimplemented!()`。包括 save_committed/read_committed，不能继承其空成功默认实现。
- 类型配置真实使用 TxnCommand，响应使用 Option<TxnOutcome>：Some 对应事务结果，None 为 Blank/Membership 控制日志预留，不表示错误或丢弃响应。Range 不进入复制载荷。
- NodeId=u64，Node=openraft::BasicNode；SnapshotData=tokio::fs::File，避免预定整份快照驻留内存；AsyncRuntime=TokioRuntime，Responder 使用上游默认 OneshotResponder。
- Wal 同时实现日志存储和 reader；SnapshotBuilder 与 StateMachine 分离；NetworkFactory 与 Network 分离。
- 仅声明模块参与编译，禁止在 Node/Router/Peer/Service 启动或调用骨架。现有运行路径不变。
- 允许仅在 raft 模块范围声明 dead_code、unused_imports，原因是显式授权的未装配骨架；不得扩大为全项目告警屏蔽。

## 模块职责
rocksdb 预留共享 DB 薄封装；wal 负责 Raft 日志与 vote/committed 元数据，不是重做 RocksDB 自身 WAL；snapshot 负责快照制品与 builder；state_machine 负责 Raft 应用和状态安装适配，不复制 MVCC 算法；net 负责 OpenRaft 网络 trait，不绕过 ADR-016 的 Router 管道。共享资源和 Peer 生命周期仍遵循 ADR-014/016。

## 考虑的替代方案
- 立即完整接入：拒绝，本轮只需要接口审阅载体。
- D/R 全设为 ()：拒绝，无法验证实际业务载荷边界。
- 返回 Ok/None/空日志伪装实现：拒绝，容易误接入并产生虚假成功。
- 实现旧 RaftStorage：拒绝，使用 storage-v2 的分离接口。

## 后果
骨架可编译但不可调用，运行会明确 panic；不新增 trivial 占位测试。字段、持久布局、编码、快照发布协议和网络传输在后续规格讨论，不在本轮擅自实现。

## 来源
已核对本机 Cargo registry 中 0.9.25 的对应源码：
- https://github.com/databendlabs/openraft/blob/v0.9.25/openraft/src/storage/v2.rs
- https://github.com/databendlabs/openraft/blob/v0.9.25/openraft/src/storage/mod.rs
- https://github.com/databendlabs/openraft/blob/v0.9.25/openraft/src/network/network.rs
- https://github.com/databendlabs/openraft/blob/v0.9.25/openraft/src/network/factory.rs
- https://github.com/databendlabs/openraft/blob/v0.9.25/openraft/src/type_config.rs
