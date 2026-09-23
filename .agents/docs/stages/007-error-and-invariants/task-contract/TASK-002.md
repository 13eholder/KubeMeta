# Task Contract：启动错误可达来源与薄包装

## Status

COMPLETED（2026-09-23）。Main 集成验证通过：cargo fmt --check 干净、cargo check --all-targets 干净、--lib 49 过、--test server 6 过（含迁移后 `test_bind_conflict` 直接匹配 `BindError::Io` 断言 `ErrorKind::AddrInUse`）；CLI smoke 两条真实路径（缺失配置→`ConfigLoadError::Io` source 链、非法 TOML→`ConfigLoadError::Toml` 含 toml 诊断）均输出步骤标签+caused-by 链并 exit(1)。改动恰为 C1–C3 冻结清单 7 文件；deviation none，两点实施选择（BindError 置 crate 根、CLI eprintln+exit）均属合同允许范围。

## Task

ID：TASK-002；来源：[Task](../tasks/todo.md) TASK-002。目标：运行失败保留来源，装配不暴露假就绪。

## Authority Sources

[ADR-036 r4](../docs/adr/ADR-036-error-boundaries-and-invariants.md)、[Spec r4](../spec/error-handling.md)、[系统不变量](../../../architecture/invariants.md)、[错误处理约定](../../../conventions/error-handling.md)、[OpenRaft 0.9.25 K5/K6](../../../domain/openraft.md)与用户逐项裁定。实现前须获整体批准并核实实际底层错误类型；OpenRaft storage trait 的 `AnyError` 仅有诊断快照，不能假定原始 RocksDB 对象仍可 downcast。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-002/AC-01 | C1、C2 / P1 | V1 |
| TASK-002/AC-02 | C1 / P2 | V2 |
| TASK-002/AC-03 | C2、C3 / P3 | V1、V2 |

## Change Targets

- C1：`server/src/node.rs::{create_peer,bootstrap,build_raft,ready}`：维持描述先行、创建后登记；未描述 ID fail-fast（assert，其测试 `node.create_peer(2).await.is_err()` 同步改为 catch_unwind 断言）；真实 I/O/Raft 创建失败按冻结类型返回错误。经 OpenRaft storage trait 的 `StorageError` 只保留它实际提供的分类与诊断快照。四个函数共同返回 `BindError`（经 `From`/显式映射），不建 ReadyError/BuildRaftError/BootstrapError 同义层。
- C2：`server/src/config.rs::{Config::load,from_toml}`、`server/src/raft/rocksdb.rs::SharedStorage::open`：`from_toml -> Result<Self, toml::de::Error>`；`SharedStorage::open -> Result<Self, rust_rocksdb::Error>`（不经 anyhow）；`Config::load -> Result<Config, ConfigLoadError::{Io(std::io::Error), Toml(toml::de::Error)}>`。
- C3：`server/src/server.rs::Server::bind`（固定描述调用尾端已由 TASK-001 迁移，不再触碰）、`server/src/lib.rs`、`server/src/bin/server.rs`、`server/src/server.rs:107` 单测、`server/tests/server.rs:102,132-145`：公开 `BindError::{Io(std::io::Error), RocksDb(rust_rocksdb::Error), OpenRaftConfig(openraft::ConfigError), RaftNew(openraft::error::Fatal<u64>), RaftInitialize(RaftError<u64, InitializeError<u64, BasicNode>>), LeaderWait(openraft::metrics::WaitError), EnsureLinearizable(RaftError<u64, CheckIsLeaderError<u64, BasicNode>>)}`；同源 `io::Error` 共用 `Io`，不拆阶段变体；`OpenRaftConfig` 保留（`validate()?` 类型可达即透明保留，删除将迫使擦除）。`lib.rs` 导出 `ConfigLoadError`/`BindError`。CLI `bin/server.rs:14-17` 由 `panic!("{error:#}")` 改为立即终止并显式输出可得 source 链；集成测试 `test_bind_conflict`（tests/server.rs:132-140）由 `anyhow downcast_ref::<io::Error>` 查 `AddrInUse` 改为直接匹配 `BindError::Io(source)`。`Server::serve` 签名保持不变。

## Preconditions / Postconditions

- 前置：TASK-001 已将 `Server::bind` 固定描述调用尾端迁移且其余所有权已移交；仍须 ADR/Spec/Task 整体批准，核对可用 LSP references、所有消费者、实际 OpenRaft 返回类型及仅在必要时的组合层，冻结后方可 READY。
- P1：真实目录/DB/解析/Raft/监听失败按实际可达的底层类型可匹配。直接 `SharedStorage::open` 的 DB 打开失败保留原始 `rust_rocksdb::Error`；OpenRaft storage trait 转换后的 DB 故障只保留其 `StorageError`/`AnyError` 类型名与文本等诊断，不承诺恢复原始 DB 对象；`source()` 对实际持有的错误可达，不派生阶段类别或伪装为不变量 panic。
- P2：Region 描述先于 Peer 创建并在共享后不可变；未描述创建调用 fail-fast，Raft 创建失败返回错误，装配失败不进入 listen；已持有句柄按现有 drop 释放，不承诺删除持久文件或等待 OpenRaft `Raft::new` 失败路径内部 task 实际退出。
- P3：`Config::load`/`Server::bind` 调用方按底层实际可达类型处理；CLI 启动失败立即终止并报告可得来源链，`Server::serve` 签名不变，端口预留与 listen 顺序不变。

## Owns / Does Not Own

仅拥有 C1–C3 的错误处理；不拥有 `Server::bind` 固定 Region 描述调用尾端（TASK-001）、Router/Peer 请求行为、日志回调、多节点、恢复、额外部署校验或任何新 Region 发布流程。只读可见 `server/src/{peer,router,service,command}.rs`、`server/src/raft/`、`server/tests/` 与 Stage 006 相关文档；只读不代表可修改。

## Invariants / Interfaces

单 Store 唯一描述/Peer、合法范围、共享描述不可变；`create_peer` 签名不变且只消费已描述 Region。冻结签名：`Config::load -> Result<Config, ConfigLoadError>`、`Server::bind -> Result<Server, BindError>`、`SharedStorage::open -> Result<Self, rust_rocksdb::Error>`、`bootstrap/build_raft/ready/create_peer -> Result<_, BindError>`。`BindError` 不 derive `Clone`（`ConfigError`/`WaitError` 无 Clone），实现 `std::error::Error` 且 `source()` 指向所持有错误；不可承诺从 OpenRaft `AnyError` 恢复原始 DB source。

## Allowed / Ask First / Forbidden

仅 C1–C3 可写；类型与组合层已于 2026-09-23 冻结（local://TASK-002-type-freeze.md），不得增删变体或改用 `Box<dyn Error>`/文本分类；其它文件、公开类型或依赖范围变化先报告。禁止借错误处理改变 Region 发布可见性、添加空目录检查/恢复、按阶段派生同源 `io::Error` 公开类别、提前擦除/伪造原始错误或改变已有资源收尾顺序。代码串行；执行者跳过格式、lint、构建、测试；Main 集成验证。不提交/封版。

## Verification / Required Evidence

V1：Main 验证通过：`test_bind_conflict`（`BindError::Io` + `AddrInUse`）、CLI 缺失配置/非法 TOML smoke（真实输出：`load config ... failed` + `caused by: No such file or directory (os error 2)` / TOML parse error 逐行诊断，exit=1）；`SharedStorage::open` 直返类型与 OpenRaft 快照边界经冻结报告源码核验，代码未声称 AnyError 可 downcast。V2：Main 以 git diff 核对仅 C1–C3 文件、`Server::serve` 签名与 listen 顺序不变、无同义错误层/阶段变体；grep 无 downcast_ref/Box<dyn Error> 分类残留。RocksDb/RaftNew 等失败路径无法无故障注入稳定触发，未做运行时触发，以冻结类型+编译+集成断言为证据。Deviation：none；诊断变化（原 with_context 路径文本移除，由步骤标签+source 链替代）系冻结裁定「同源 io 不带阶段信息」的直接结果，已记录于 Stage 差异。

## Stop Conditions

实际代码不能保持已描述 Region 前提、原始 source 类型不能支撑拟议薄包装，或必须修改未授权模块/`Server::serve` 签名时停止，报告最小差异；不得创建新发布协议或派生错误族。
