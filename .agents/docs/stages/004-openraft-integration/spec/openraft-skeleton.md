# 规格：OpenRaft 可编译骨架

## 授权与目标
用户明确要求空结构体和 unimplemented! trait 方法，并授权先记录 ADR、细化 spec 后执行；不提交，完成后用户审阅。以 ADR-017 为准，本轮交付仅为编译期接口骨架，不声称共识、持久化或恢复已经工作。

## 冻结类型与目录
- `server/src/raft.rs`：私有子模块 rocksdb/wal/snapshot/state_machine/net；pub(crate) 导出 RocksDb、Wal、SnapshotBuilder、StateMachine、NetworkFactory、Network。
- `TypeConfig`：使用 declare_raft_types! 声明 pub(crate)；D=crate::command::TxnCommand，R=Option<crate::command::TxnOutcome>，NodeId=u64，Node=openraft::BasicNode，Entry=openraft::Entry<TypeConfig>，SnapshotData=tokio::fs::File，AsyncRuntime=openraft::TokioRuntime，Responder 使用宏默认。
- 只提供实际使用的类型别名，至少 `Raft = openraft::Raft<TypeConfig>`。trait 实现可直接引用 TypeConfig 和上游具体类型，避免批量生成未使用的别名。
- `rocksdb.rs`：pub(crate) struct RocksDb; 不增加 getter、构造器或猜测的 DB API。
- `wal.rs`：pub(crate) struct Wal; 实现 RaftLogReader<TypeConfig>、RaftLogStorage<TypeConfig>，关联 LogReader=Self。
- `snapshot.rs`：pub(crate) struct SnapshotBuilder; 实现 RaftSnapshotBuilder<TypeConfig>。
- `state_machine.rs`：pub(crate) struct StateMachine; 实现 RaftStateMachine<TypeConfig>，关联 SnapshotBuilder=super::snapshot::SnapshotBuilder。
- `net.rs`：pub(crate) struct NetworkFactory; pub(crate) struct Network; 分别实现 RaftNetworkFactory<TypeConfig>、RaftNetwork<TypeConfig>，关联 Network=Network。

## 方法清单
- reader：try_get_log_entries，保留上游 limited_get_log_entries 委托默认实现。
- wal：get_log_state/get_log_reader/save_vote/read_vote/save_committed/read_committed/append/truncate/purge。
- snapshot：build_snapshot。
- state_machine：applied_state/apply/get_snapshot_builder/begin_receiving_snapshot/install_snapshot/get_current_snapshot。
- network factory：new_client。
- network：append_entries/vote/install_snapshot；保留上游 full_snapshot 分块委托与 backoff 默认实现，不启用 generic-snapshot-data。
所有显式实现的方法体都只使用 `unimplemented!("中文模块与操作说明")`；未使用参数用下划线前缀。不得返回假成功，get_log_reader/new_client 等也不返回空实例。

## 依赖与代码风格
根 Cargo.toml 将 openraft 改为精确 =0.9.25 并开启 storage-v2，Tokio 加 fs feature；保留 rust-rocksdb 0.25 及 server 的 workspace 继承。没有磁盘/网络编码需求，因此不加 serde feature、不改现有 command 类型。Rust 使用项目 rustfmt，原生 async fn，实现方法签名和 OptionalSend 泛型约束取自本地 0.9.25 源码。
`lib.rs` 仅增加私有 mod raft；不新增公开 server API。raft.rs 文档注释明确骨架不可调用，并将 dead_code/unused_imports 允许范围限制于本模块，以支持尚无生产消费者的显式导出。

## 不变约束与非目标
NodeStorage 仍持有全局共享能力，Router 仍拥有 Peer 生命周期；不接入 Raft::new，不打开 DB，不创建文件或监听器，不动 Peer、Router、Node、Service、MVCC、proto、配置及既有测试。不设计数据布局、持久化格式、Region 网络协议。不新增空测试或 panic 测试。

## 实现顺序与所有权
1. 主代理冻结 ADR/spec 和契约。
2. 类型与网络切片：Cargo.toml、lib.rs、raft.rs、raft/rocksdb.rs、raft/net.rs。
3. 存储切片：raft/wal.rs、raft/snapshot.rs、raft/state_machine.rs。与步骤2依据上述冻结接口并行，不运行验证。
4. 主代理统一审阅、格式化、构建、回归和 Clippy，记录 verify、更新 Stage 与契约状态。

## 验收命令
- cargo fmt --all -- --check（先按项目配置格式化）
- cargo check --workspace --all-targets
- cargo test --workspace
- cargo clippy --workspace --all-targets -- -D warnings
本轮无行为接入，不启动空 Raft；现有真实 gRPC 集成测试验证原请求路径仍可运行。

## 完成条件
六个目标 trait 的必需方法全部存在且编译通过；committed 的默认空实现被显式覆盖；结构体无字段；复制类型不是 ()；运行装配路径未改变；现有回归通过；新增 ADR/spec/verify 和 Stage 索引一致；无提交。未实现业务明确记为后续工作，不计入本次骨架完成声明。
