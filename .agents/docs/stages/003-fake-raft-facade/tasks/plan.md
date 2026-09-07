# Stage 003 实现计划：Server、Router、Peer 最小门面

**日期**：2026-09-07
**状态**：已批准
**所属 Stage**：[003-fake-raft-facade](../STAGE.md)
**规格**：[Server、Router、Peer 最小门面规格](../spec/minimal-facade.md)
**架构决策**：[ADR-008：当前阶段采用 Server、Router、Peer 最小门面](../docs/adr/ADR-008-minimal-server-router-peer-facade.md)

## 概述

本计划只实现已批准规格中的最小纵向切片：真实 binary 启动 library `Server`，Server 注册四类 etcd tonic Service，KV `Txn`/`Range` 经唯一 `Router` 和 `Peer` 调用现有 MVCC；其他 RPC 安全返回 `UNIMPLEMENTED`。

Watch、Lease、Compact、Region、Raft、Log/Snapshot storage 和全局 revision 不属于本计划。后续能力必须重新经过规格与计划门禁，不在本轮预建占位类型。

## 架构决策

- 运行时调用链固定为 `Server → Router → Peer → MvccStateMachine`；
- 使用具体类型，不增加 facade trait、Fake 类型、Region 元数据或路由表；
- Service 只依赖 `Arc<Router>`，不直接访问 Peer/MVCC/Backend；
- Peer 内部有界 owner 队列是唯一写入入口，Range 使用一次 ArcSwap 快照；
- revision 继续由单 Peer 状态机分配，Txn/Range 结果与同一 apply/快照点绑定；
- revision/limit等原始标量只在Service→Command边界校验；limit转换为usize，下游信任领域命令不重复判断；
- RangeError、PeerError、ServerError统一使用workspace现有thiserror派生Display/Error/source；
- Server 注册 KV、Watch、Lease、Maintenance；未实现方法返回 `Status::unimplemented`；
- binary 使用 clap，只解析真实生效的 `--listen-address`；
- binary 持有 OS signal，library Server 接受 shutdown future；
- 本计划不使用 sub-agent：各步骤共享结果契约、构造函数和生命周期，依赖链强于可并行收益。

## 依赖关系

```text
领域结果类型与 revision 契约
        │
        ▼
MvccStateMachine / MvccSnapshot 返回同点 outcome
        │
        ▼
Peer owner 生命周期
        │
        ▼
唯一 Peer Router
        │
        ├──────────────┐
        ▼              ▼
KV Txn/Range       未实现 RPC 安全化
        │              │
        └──────┬───────┘
               ▼
        Server + binary
               │
               ▼
        真实 TCP smoke
```

结果类型是所有后续工作的硬前置。Server 依赖已确定的 Service 构造函数和 Router 生命周期。真实 TCP smoke 必须最后执行。

## 执行阶段

### 阶段一：领域结果与 MVCC revision 契约

1. 将跨层使用的 `KeyValue`、`TxnResult`、`RangeResult` 迁移到 `command/result.rs`；
2. 定义 `TxnOutcome { revision, result }` 和 `RangeOutcome { revision, result }`；
3. 更新 Backend、State、RevisionValueStore 和三个 Backend 实现的导入；
4. 让 `MvccStateMachine::apply_txn` 返回准确 apply 点的 `TxnOutcome`；
5. 让 `MvccSnapshot::range` 返回数据与快照 revision绑定的 `RangeOutcome`；
6. 保持 compare failed、空删除不推进 revision。

该类型迁移会触及多个 MVCC 文件，但必须原子完成；使用临时 re-export 会形成第二条类型路径，因此不以兼容别名拆分。迁移后的依赖方向必须为 `mvcc/service/router/peer → command`，不存在 `command → mvcc`。

#### 检查点

- 现有三 Backend 契约和差分测试通过；
- 状态机 create/update/delete/compare/snapshot 测试通过；
- 没有旧 `mvcc::state::KeyValue`、`mvcc::state::RangeResult` 或 `mvcc::state_machine::TxnResult` 引用；
- compare failed 与空删除 outcome revision 等于操作前 revision。

### 阶段二：Peer owner 与 Router

1. 新增具体 `Peer`，启动有界 Tokio mpsc owner；
2. owner 独占 `MvccStateMachine`，Txn 使用 oneshot 返回结果；
3. Peer Range 加载一次 `MvccSnapshot`，在读取前判定 FutureRev；
4. owner 关闭后返回 `PeerError::Unavailable`，不 panic；
5. Peer shutdown 停止接收新请求、完成已接收请求并 join owner；
6. 新增只持有唯一 Peer 的具体 Router，原样转发 Txn、Range、shutdown。

#### 检查点

- 并发 Txn 被唯一 owner 串行 apply；
- 已返回写对后续 Range 可见；
- Range future revision 返回领域错误和快照 current revision；
- shutdown 后 owner 已退出且新请求失败；
- Router 中不存在 Region ID、route table 或 key 路由分支。

### 阶段三：KV Txn/Range 垂直路径

1. `KvStore` 构造函数接收 `Arc<Router>`；
2. 实现 Range command执行和 `RangeResponse` 转换；
3. 实现 Txn command执行、success/failure 分支与嵌套 `ResponseOp`；
4. 所有 KV header 使用 outcome revision；cluster/member/term 保持零值；
5. FutureRev 映射为 etcd v3.6.5 的 `OutOfRange` 和精确消息；
6. Service校验原始proto字段；Peer调用唯一fallible MVCC normalizer校验range/key形态并在Backend访问前返回领域错误，禁止复制两套算法。

#### 检查点

- create/update/delete/compare-failed 的 Txn response 分支正确；
- Txn 外层与嵌套 response revision完全相同；
- Range kvs/count/more/header 正确；
- 非法范围返回 `InvalidArgument` 而非 panic；
- FutureRev code和消息逐字匹配规格。

### 阶段四：全部未实现 RPC 安全化

1. KV `Put`、`DeleteRange`、`Compact` 返回 `Status::unimplemented`；
2. Watch、Lease、Maintenance 全部方法返回 `Status::unimplemented`；
3. 保留已存在且仍符合规格的请求转换测试；
4. 删除 `server/src` 中全部 `unimplemented!()`。

#### 检查点

- 每类 Service 至少一个方法验证 `Code::Unimplemented`；
- 调用未实现方法不会终止请求任务或服务进程；
- `server/src` 不包含 `unimplemented!()`。

### 阶段五：Server 与 binary

1. workspace 加入 clap 4 derive，Tokio 增加 `net`、`signal` feature；
2. server crate 引用已批准依赖；
3. library 新增 `ServerConfig`、`Server::bind`、`local_addr`、`serve`；
4. Server 创建 Peer、Router与四类 Service并注册到 tonic；
5. `serve` 接收 shutdown future；停止 tonic 后关闭 Router/Peer并等待 owner；
6. 新增 `server/src/bin/server.rs`，解析 `--listen-address`，默认 `127.0.0.1:2379`，捕获 Ctrl-C；
7. `lib.rs` 只公开 `Server`、`ServerConfig` 和公共方法签名所需的 `ServerError`。

#### 检查点

- binary 构建成功，`--help` 包含参数和默认值；
- `Server::bind` 在返回前完成监听，端口 0 可由 `local_addr` 查询；
- 四类 tonic Service 均已注册；
- bind失败和 tonic运行错误经 `Result` 传播；
- shutdown 完成后 tonic 与 Peer owner 均退出。

### 阶段六：真实 TCP smoke 与最终门禁

1. 新增 `server/tests/server.rs`；
2. 端口 0 启动 Server并使用生成的 tonic client连接；
3. 执行 create Txn、Range、compare-failed、FutureRev；
4. 调用至少一个未实现 RPC并验证 `UNIMPLEMENTED`；
5. 触发 shutdown并等待 Server结束；
6. 运行完整 test、fmt、clippy和 binary启动 smoke。

#### 检查点

- 真实 TCP create→Range 写后读成立；
- compare failed不推进 revision；
- FutureRev和未实现 RPC错误契约正确；
- 集成测试无固定端口和 sleep轮询；
- 所有最终命令通过。

## 并行化与 sub-agent 决策

不使用 sub-agent。

| 工作 | 是否可并行 | 原因 |
|---|---|---|
| 结果类型与 MVCC | 否 | 后续所有接口的硬前置，且类型迁移跨多个现有文件 |
| Peer 与 Router | 否 | Router 依赖 Peer outcome与错误契约 |
| KV Service | 否 | 依赖 Router方法和结果类型 |
| 未实现 RPC 安全化 | 理论可并行 | 文件独立，但规模小；并行委派和 Contract成本高于收益 |
| Server/binary | 否 | 依赖全部 Service构造函数和 Router关闭契约 |
| TCP smoke | 否 | 必须消费最终公开 Server API |

如果实现中范围扩大或出现两个真正独立的功能切片，必须先更新规格和本计划，再重新评估委派；不得临时把共享接口拆给多个 agent。

## 风险与缓解

| 风险 | 影响 | 缓解措施 |
|---|---|---|
| 结果类型迁移形成循环依赖或双路径 | 高 | 原子迁移所有引用，不保留 re-export/alias；迁移后运行 LSP引用检查 |
| Txn响应事后读取最新 revision | 高 | Peer在 apply时构造 outcome；Service只消费 outcome |
| Range校验遗漏导致 Backend assertion | 高 | 在 Service构造领域命令时完成范围正规化校验；增加真实错误测试 |
| owner shutdown丢弃已接收请求 | 高 | shutdown消息排在请求队列中；owner处理到 shutdown后退出并由 Server join |
| tonic先关闭导致 Peer生命周期泄漏 | 中 | Server拥有完整关闭顺序，serve结束后显式调用 Router shutdown |
| 端口测试发生竞争 | 中 | Server先 bind并公开 `local_addr`，测试使用端口 0 |
| 未实现 handler残留 panic | 高 | 源码搜索门禁 + 四类 Service错误测试 |
| 过早加入未来抽象 | 中 | 只允许规格列出的文件和具体类型；新增依赖/抽象先询问 |

## 验证命令

阶段聚焦测试名称在任务文档中确定。最终必须运行：

```bash
cargo build -p server --bin server
cargo test -p server
cargo test -p server --test server
cargo fmt --all -- --check
cargo clippy -p server --all-targets -- -D warnings
cargo run -p server --bin server -- --help
```

真实启动命令：

```bash
cargo run -p server --bin server -- --listen-address 127.0.0.1:2379
```

## 完成定义

- 规格中的每项成功标准都有对应测试或命令证据；
- 六个阶段按顺序完成，每个检查点通过后才进入下一阶段；
- 没有新增未批准范围、占位类型、no-op或兼容别名；
- 所有后台任务在测试和真实进程关闭路径中被 join；
- `tasks/todo.md` 的全部任务及验证项完成。

## 后续但不在本计划

- Watch事件流；
- Lease Grant和到期；
- Compact水位与物理裁剪；
- Region划分、真实multi-Raft、全局revision；
- Log/Snapshot storage和恢复。

这些工作不得继续沿用本计划推断接口；必须在真实需求出现时重新规格化。
