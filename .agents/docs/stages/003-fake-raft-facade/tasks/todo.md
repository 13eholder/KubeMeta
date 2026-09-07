# Stage 003 原子任务：Server、Router、Peer 最小门面

**日期**：2026-09-07
**状态**：已完成，用户已批准提交
**规格**：[Server、Router、Peer 最小门面规格](../spec/minimal-facade.md)
**计划**：[Stage 003 实现计划](./plan.md)
**架构决策**：[ADR-008](../docs/adr/ADR-008-minimal-server-router-peer-facade.md)

> 严格按依赖顺序执行。每个任务完成验收和聚焦验证后才进入下一任务。本轮不使用 sub-agent。

## 任务 1：原子迁移跨层结果类型

**描述**：把 `KeyValue`、`TxnResult`、`RangeResult` 迁移到 `command/result.rs`，新增绑定 revision 的 `TxnOutcome`、`RangeOutcome`，一次性更新全部引用。该任务是纯类型所有权迁移，因不能留下临时 re-export、alias 或 `command → mvcc` 反向依赖，作为唯一的多文件原子迁移例外。

**验收条件：**

- [x] `command/result.rs` 是五种结果类型的唯一声明位置；
- [x] `MvccStateMachine::apply_txn` 返回 `TxnOutcome`；
- [x] `MvccSnapshot::range` 返回 `RangeOutcome`；
- [x] compare failed和空删除不推进 revision；
- [x] State、Backend和三种 Backend行为不变；
- [x] 不存在旧类型路径、兼容别名或循环依赖。

**验证：**

- [x] `cargo test -p server mvcc::state_machine`
- [x] `cargo test -p server mvcc::state`
- [x] LSP references确认三种类型只有新声明和新路径引用。

**依赖项**：无

**可能涉及的文件：**

- `server/src/command/result.rs`
- `server/src/command.rs`
- `server/src/mvcc/state.rs`
- `server/src/mvcc/state_machine.rs`
- `server/src/mvcc/backend.rs`
- `server/src/mvcc/backend/etcd.rs`
- `server/src/mvcc/backend/prefix.rs`
- `server/src/mvcc/backend/triple_map.rs`
- `server/src/mvcc/revision_value.rs`
- `server/src/mvcc.rs`

**估算范围**：L；原子迁移例外，业务逻辑不扩展。

## 任务 2：实现 Peer 唯一 owner

**描述**：新增具体 `Peer`，通过有界 Tokio mpsc队列把 Txn送到独占 `MvccStateMachine` 的 owner task；Range从一次已发布快照读取；提供确定的 shutdown和join。

**验收条件：**

- [x] Peer创建时同时获得状态机与 reader；
- [x] 所有 Txn只能经 owner队列调用 `apply_txn`；
- [x] channel满时发送方等待，不使用无界队列；
- [x] Range结果与一次快照 revision绑定；
- [x] shutdown停止接收新请求，完成已接收请求并等待owner退出；
- [x] owner异常关闭返回 `PeerError::Unavailable`，不panic。

**验证：**

- [x] `cargo test -p server peer`
- [x] 并发Txn测试证明revision唯一且严格递增；
- [x] shutdown测试证明已接收请求完成、新请求失败、owner已join。

**依赖项**：任务 1

**可能涉及的文件：**

- `server/src/peer.rs`
- `server/src/lib.rs`
- `server/src/mvcc.rs`
- `server/src/command.rs`

**估算范围**：M，4个文件。

## 任务 3：实现唯一 Peer Router

**描述**：新增具体 `Router`，只持有一个 Peer并转发 Txn、Range和shutdown。Router不解析key、不维护映射、不生成任何ID。

**验收条件：**

- [x] Router只包含唯一 Peer；
- [x] Router公开的crate内方法仅覆盖Txn、Range、shutdown；
- [x] 转发不改变command、outcome或错误；
- [x] 不存在Region、route table、Fake类型或通用facade trait；
- [x] 后续Service无需导入Peer。

**验证：**

- [x] `cargo test -p server router`
- [x] Router行为测试覆盖Txn、Range与关闭后错误；
- [x] 源码检查确认Router无key分支和ID字段。

**依赖项**：任务 2

**可能涉及的文件：**

- `server/src/router.rs`
- `server/src/lib.rs`
- `server/src/peer.rs`

**估算范围**：M，3个文件。

## 检查点一：领域与门面

- [x] `cargo test -p server mvcc`
- [x] `cargo test -p server peer`
- [x] `cargo test -p server router`
- [x] 依赖方向为 `router → peer → mvcc → command`；
- [x] 没有Fake、Region、Raft或storage占位类型。

## 任务 4：建立可失败的 Range 边界

**描述**：把客户端可触发的 Range形态错误转换为领域错误，使非法范围在进入 Backend断言前被拒绝。使用唯一的范围校验/正规化逻辑，不在Service与Backend复制两套判定。

**验收条件：**

- [x] 空key、逆序/空区间、跨资源范围和不支持的全keyspace形态返回类型化错误；
- [x] 合法单点、资源LIST、namespace范围和续页形态保持现有行为；
- [x] FutureRev由Peer持有的同一快照水位判定；
- [x] 客户端输入不能触发 `NormalizedRange`、`split_key` 或 Backend panic；
- [x] Service仍只依赖Router，不导入MVCC内部类型。

**验证：**

- [x] `cargo test -p server range`
- [x] 三Backend合法范围差分测试继续通过；
- [x] 每类非法范围均有错误断言，不使用 `should_panic` 表达客户端错误。

**依赖项**：任务 3

**可能涉及的文件：**

- `server/src/command/kv.rs`
- `server/src/mvcc/backend.rs`
- `server/src/mvcc/state.rs`
- `server/src/mvcc/state_machine.rs`
- `server/src/peer.rs`

**估算范围**：M，5个文件。

## 任务 5：打通 KV Txn 与 Range

**描述**：让 `KvStore` 持有 `Arc<Router>`，实现Txn和Range handler、领域结果到etcd proto响应的转换及错误映射。

**验收条件：**

- [x] Range返回正确kvs、count、more和header；
- [x] Txn返回正确succeeded和success/failure `ResponseOp`；
- [x] Txn外层与所有嵌套响应使用同一个outcome revision；
- [x] `cluster_id`、`member_id`、`raft_term` 为0；
- [x] FutureRev返回 `OutOfRange` 和 `etcdserver: mvcc: required revision is a future revision`；
- [x] KvStore不导入Peer、MvccStateMachine、MvccReader、MvccSnapshot或Backend。

**验证：**

- [x] `cargo test -p server service::kv`
- [x] create/update/delete/compare-failed响应测试通过；
- [x] Range point/prefix/limit/count-only/keys-only响应测试通过；
- [x] FutureRev code和消息逐字断言通过。

**依赖项**：任务 4

**可能涉及的文件：**

- `server/src/service/kv.rs`
- `server/src/service.rs`
- `server/src/router.rs`
- `server/src/command/result.rs`

**估算范围**：M，4个文件。

## 任务 6：安全化全部未实现 RPC

**描述**：注册服务前先移除全部 `unimplemented!()`；KV未支持方法及Watch、Lease、Maintenance所有方法统一返回明确的 `Status::unimplemented`。

**验收条件：**

- [x] KV Put/DeleteRange/Compact返回 `Unimplemented`；
- [x] Watch、Lease、Maintenance所有方法返回 `Unimplemented`；
- [x] 未实现调用不终止请求task或进程；
- [x] 保留仍符合规格的请求转换测试；
- [x] `server/src` 中不存在 `unimplemented!()`；
- [x] `service.rs` 提供Server组装所需的crate内Service类型入口。

**验证：**

- [x] `cargo test -p server service`
- [x] 四类Service至少各有一个 `Code::Unimplemented` 断言；
- [x] 搜索 `server/src` 确认无 `unimplemented!()`。

**依赖项**：任务 5

**可能涉及的文件：**

- `server/src/service/kv.rs`
- `server/src/service/watch.rs`
- `server/src/service/lease.rs`
- `server/src/service/maintenance.rs`
- `server/src/service.rs`

**估算范围**：M，5个文件。

## 检查点二：Service 契约

- [x] `cargo test -p server service`
- [x] 合法Txn/Range无panic；
- [x] 非法输入返回 `InvalidArgument`；
- [x] FutureRev返回精确etcd错误；
- [x] 所有未实现方法返回 `Unimplemented`。

## 任务 7：实现 Server 与 binary

**描述**：加入已批准的clap和Tokio feature，实现library `Server` 的bind/serve/shutdown，并增加标准Cargo binary入口。

**验收条件：**

- [x] workspace使用clap 4 derive，Tokio启用net和signal；
- [x] `ServerConfig` 只包含 `listen_address: SocketAddr`；
- [x] `Server::bind` 在返回前完成socket bind；
- [x] `local_addr()` 对端口0返回真实监听地址；
- [x] `serve` 注册KV、Watch、Lease、Maintenance；
- [x] shutdown先停止tonic，再关闭Router/Peer并join owner；
- [x] binary只解析参数、创建Ctrl-C future并调用Server；
- [x] `lib.rs` 对外只公开Server、ServerConfig和ServerError。

**验证：**

- [x] `cargo build -p server --bin server`
- [x] `cargo run -p server --bin server -- --help`
- [x] help输出包含 `--listen-address` 和默认值 `127.0.0.1:2379`；
- [x] bind失败通过 `Result` 返回。

**依赖项**：任务 6

**可能涉及的文件：**

- `Cargo.toml`
- `server/Cargo.toml`
- `server/src/lib.rs`
- `server/src/server.rs`
- `server/src/bin/server.rs`

**估算范围**：M，5个文件。

## 任务 8：验证真实 TCP 端到端路径

**描述**：增加黑盒集成测试，以端口0启动真实Server，通过proto生成的tonic client完成Txn/Range与错误路径，并验证确定关闭。

**验收条件：**

- [x] create Txn成功并由后续Range读回；
- [x] compare-failed Txn不推进revision；
- [x] Txn外层、嵌套响应和Range header revision符合规格；
- [x] FutureRev返回精确code和消息；
- [x] 至少一个未实现RPC返回 `Unimplemented`；
- [x] 测试触发shutdown并等待Server及Peer owner结束；
- [x] 不使用固定端口、sleep轮询或真实时间作为同步机制。

**验证：**

- [x] `cargo test -p server --test server`
- [x] 连续执行集成测试无端口冲突或遗留task。

**依赖项**：任务 7

**可能涉及的文件：**

- `server/tests/server.rs`

**估算范围**：S，1个文件。

## 检查点三：真实服务

- [x] binary可以启动并接受TCP连接；
- [x] 四类Service均已注册；
- [x] KV create→Range端到端成立；
- [x] 错误和shutdown路径通过真实transport验证。

## 任务 9：执行最终门禁并记录证据

**描述**：运行全部构建、测试和静态检查，真实启动binary完成CLI smoke，并把本切片的实然结果和证据写回Stage；Stage整体仍保留当前生命周期状态，不因Watch/Lease/Compact尚未实现而封版。

**验收条件：**

- [x] 所有最终命令成功；
- [x] 实际启动binary并观察监听成功与Ctrl-C干净退出；
- [x] 验证记录逐项对应规格成功标准；
- [x] STAGE记录本切片实然文档、验证证据及与原计划的差异；
- [x] 不把Stage 003标记为done，除非其余Stage目标另行处理并满足封版条件；
- [x] 本任务清单全部完成且状态同步。

**验证：**

- [x] `cargo build -p server --bin server`
- [x] `cargo test -p server`
- [x] `cargo test -p server --test server`
- [x] `cargo fmt --all -- --check`
- [x] `cargo clippy -p server --all-targets -- -D warnings`
- [x] `cargo run -p server --bin server -- --help`
- [x] 实际进程smoke：`cargo run -p server --bin server -- --listen-address 127.0.0.1:2379`

**依赖项**：任务 8

**可能涉及的文件：**

- `.agents/docs/stages/003-fake-raft-facade/STAGE.md`
- `.agents/docs/stages/003-fake-raft-facade/tasks/todo.md`
- `.agents/docs/stages/003-fake-raft-facade/verify/minimal-facade.md`

**估算范围**：M，3个文件。

## 明确排除

- Watch事件流；
- Lease Grant、关联和到期；
- Compact逻辑水位和物理裁剪；
- Region、真实multi-Raft与全局revision；
- Log/Snapshot storage；
- TLS、认证、metrics和动态配置。

新增上述任何范围前必须先修改规格并重新完成人工审查。

## 用户审阅增量（2026-09-07）

- [x] 使用workspace thiserror简化RangeError、PeerError、ServerError；
- [x] revision非负只在gRPC→Command边界校验；
- [x] limit在边界转换为usize，下游不重复校验；
- [x] 空key只在gRPC→Command边界校验；
- [x] 聚焦测试、70项全量测试、fmt、clippy和LSP diagnostics通过。
