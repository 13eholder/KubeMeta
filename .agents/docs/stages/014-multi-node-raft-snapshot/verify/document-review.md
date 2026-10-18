# Stage/ADR/Spec 文档审查记录

**审查者**：StageSpecReviewer（只读 sub agent）
**审查对象**：STAGE.md、ADR-054、Spec、interfaces、plan、todo、INDEX
**第一轮结论**：不通过（2026-10-18），提出 B1～B9。

## 第一轮阻断与修正

| ID | 问题 | 修正 |
|---|---|---|
| B1 | `initialize(BTreeSet)` 用 `PeerNode::default()` 丢失 bootstrap 自身 store/url | ADR/Spec/TASK-008 改为真实 `BTreeMap<peer_id, PeerNode>`；最终 membership 校验完整映射 |
| B2 | `issued_end` 是排他上界，文档写成包含；`plan_bootstrap` 越权读取 Allocator | 统一为 `id < issued_end`、等值拒绝；运行期 `decode_bootstrap` 用 `require_issued`，`plan_bootstrap` 只消费 proof；恢复路径 `<` |
| B3 | `RaftStartError` 两个 `#[from]` 生成重复 `From`，`MembershipWait` 与 `LeaderWait` 冲突 | 新变体用 `#[source]` + 显式 `map_err`；`MembershipWait` 携带 peer_id/source |
| B4 | `Config::new_cluster`/`PeerNode` 可见性与公开错误签名冲突 | `new_cluster` 改 `pub(crate)`；`PeerNode` 改 `pub` 并从 crate 根 re-export，TASK-005 写集含 `lib.rs` |
| B5 | `HeartbeatSnapshot` 复用 Scheduler DTO，破坏协议无关边界 | node 侧定义 `HeartbeatPeer`/`HeartbeatProgress`，server 负责转换 |
| B6 | Spec 启动顺序先创建 Raft 再 listen，与 ADR/接口矛盾 | 统一为：NodeStorage → listen peer/启动服务 → 创建/登记 Raft → `Peer::start` → Router |
| B7 | TASK-002 要求 `Metadata::open` 但 Plan 声明不改 metadata.rs；检查点错位 | TASK-002/003 划为同一 Scheduler 集成批次；TASK-002 负责 V2 type/restore/plan/publish，TASK-003 负责 service/测试；检查点移到 TASK-003 后 |
| B8 | TASK-005 在 PeerNode 生产者之前消费它 | PeerNode 定义与 `lib.rs` re-export 归 TASK-005；TASK-006 只接 TypeConfig/NetworkFactory |
| B9 | ADR/设计计划错误声称 `openraft::error::Infallible` 无 serde | 改为线格式收窄选择：`Infallible` 可 serde，但 `APIError(Infallible)` 不可构造；保留 Fatal 投影 |

## 第一轮非阻断建议

1. 固定 16 MiB / `max_payload_entries=64` / 1 MiB chunk / 30 s，并计入 prost 信封开销：已写入 Spec AC08 + interfaces S5.2。
2. 入站限额归 TASK-007：已加入 TASK-007 AC-06 与阶段映射。
3. NotLeader 的 Go 调用方：TASK-013 写集加入 `kv.go`/`txn.go`，要求 route sequence 比对。
4. Scheduler 为 13 RPC（11 unary + 2 streaming）：已修正 TASK-003。
5. 领域知识回写：TASK-014 AC-05 加入 `openraft.md`。

## 第二轮结论

StageSpecReviewer 复核 B1～B9 后仍指出两项形式冲突：peer 端口 0 规则与动态通告验收互斥；`PeerNode` re-export 存在相反规定。已修正（双 0 允许并派生；统一由 TASK-005 re-export），第三轮确认：

> 通过，ADR/Spec 可以接受，进入 Task Contract 阶段。

结论：ADR-054 与 Spec 按当前修订接受，可以创建并审查 Task Contract；代码实现仍待用户审阅与实施授权。

