# 架构总览：分层与依赖方向

**来源**：提升自 Stage 002 `MODULE-LAYOUT-DESIGN.md`、Stage 005 冻结契约
**最后核实**：2026-09-22（核对 Stage 005 最新路由裁定与当前模块出口）

## 定位

- 唯一上层应用：Kubernetes v1.35.5。
- 协议与行为对标 etcd v3.6.5，实现范围以 Kubernetes 实际使用的 API 子集为准。
- 不以覆盖 etcd 全部通用能力为目标；未进入子集的能力不创建空模块、不预设结构。

## 分层

```text
service        tonic/proto 适配层：协议级校验、proto ↔ Command 转换、错误映射为 tonic::Status
  │
node           节点装配层：NodeStorage 装配存储/Raft/Peer，持有 StoreIdentity 与 Region 计数器
  │
router         派发层：HashMap<region_id, PeerState> 注册表，精确匹配 region_id 并过滤 closed
  │
peer           Region 执行句柄（可 Clone）：admission permit、写提案转交、读屏障两段分离
  │
raft           共识层：openraft TypeConfig（D=RaftCommand, R=RaftOutcome）、log_store、state_machine
  │
mvcc           确定性内存状态机：MvccStateMachine（唯一 writer）/ MvccView（不可变读取视图）
  │
command        贯穿各层的领域契约：RaftCommand/RaftOutcome、TxnCommand/RangeCommand、TxnResult
```

`config` 与 `server` 为横向模块：config 只做 Serde schema 解析（`deny_unknown_fields`），server 承载进程入口与生命周期。

## 调用方向与模块依赖

业务调用主链为 `service → node → router → peer → raft → mvcc`，不是完整的 Rust import 白名单。

- `command` 定义协议无关领域契约，service/node/router/peer/raft/mvcc 可使用它的公开类型。
- service 经 node 执行请求，并消费 peer 的公开错误类型；不直连 MVCC reader。
- peer 使用 raft 的 `Raft`、`ViewReader`；当前还接收 node 导出的 `GlobalCtx` 共享数据，不反向调用节点装配或路由。
- raft 使用 mvcc 的 `MvccStateMachine`、`MvccView`；mvcc 不感知 openraft、raft_term 或 proto/tonic。
- 装配白名单：server → config/node/service；node → config/router/peer/raft/command。白名单只允许通过对外出口装配资源，不开放内部实现。

顶层业务模块通过模块根声明或 re-export 明确对外出口；内部子模块由所属模块管理。跨顶层模块不得通过内部路径访问实现，`pub(crate)` 本身不等于批准为对外 API。完整依赖许可见[模块边界](module-boundaries.md)。

## 文件布局约定
- 采用 `模块名.rs + 模块名/`，不使用 `mod.rs`。
- `lib.rs` 声明顶层模块并导出 crate 真实外部入口（当前为 `Config`、`CONFIG_FILE`、`Server`）；顶层模块对 crate 内的能力默认使用 `pub(crate)`。
- 尚未实现的领域不创建空业务模块；进入对应 Stage 时再追加文件。

## MVCC 核心不变量

- 每个写事务最多产生一个 keyspace change；revision 使用 `i64`，与 keyspace change 一一对应。
- `State`/`KeyIndex` 完全隐藏在 `mvcc/` 内部；模块根导出 `MvccStateMachine`（独占 writer）、`MvccView`（不可变读取视图）。
- MVCC 无发布职责；raft 层在 apply 批次末无条件经 ArcSwap 发布包含 MVCC 视图、last-applied 与 membership 的完整 `AppliedView`，发布先于 apply 返回。
- revision 仅随 keyspace change 推进；Blank、Membership 或未修改 keyspace 的 Txn 仍需发布应用进度，不能把完整视图发布条件绑定到 revision 变化。

## 当前实现边界

单节点、单 Region、单 voter 的 Txn/Range 闭环已可用（启动/提案/线性读/apply；Raft log store 落 RocksDB）。MVCC 是内存状态，当前无快照恢复和重启恢复语义；启动前数据目录须不存在或为空，由操作者保证，旧目录启动不支持且不承诺友好失败形态。日志落盘不等于已实现 MVCC 持久恢复。

请求由自研原生客户端显式指定非零 Region；当前请求头纯转换，Region 缺失/0/未注册统一精确匹配失败 → `Unavailable`，cluster/member 与嵌套操作头未读即忽略。这里描述当前行为，不扩大长期兼容性承诺。

显式未覆盖：多节点 Raft RPC、日志复制与选举故障处理、成员变更、多 Region 调度、性能优化；Compact、Watch、LeaseGrant、Status 的业务实现。目标调用面与转换器不代表 RPC 已可用，详见 [API 子集及实现状态](api-subset.md)。
