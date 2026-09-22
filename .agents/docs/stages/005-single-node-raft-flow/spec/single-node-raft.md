# 规格：单节点 Raft 调用流程（行为范围与验收）

**日期**：2026-09-16
**状态**：已冻结（2026-09-16 用户指令执行即批准；实现完成，见 [VERIFY](../verify/VERIFY.md)）
**所属 Stage**：[005-single-node-raft-flow](../STAGE.md)
**架构决策**：[ADR-030](../docs/adr/ADR-030-async-flow-shape-and-router-registry.md)（含用户六项裁定与对抗性审查四项阻塞修正）；沿用 ADR-014/023/025/026/027/028 既有边界。
**接口冻结**：[raft-interface-contract](../design/raft-interface-contract.md)（类型与签名以该文档为准，本文只定义行为）。

## 假设

1. 单节点、单 Region、单 voter；pristine `data_dir` 与合法身份由唯一维护者保证（ADR-028 前置条件，本 Stage 不引入恢复）。
2. openraft 0.9.25 语义已核实：`client_write_ff` admission 立即返回 receiver（成功仅表示入 API 队列，不代表 leader 接受）；内部 API 通道无界（无自带背压）且 core 消费不检查 receiver 存活；receiver 外层为接收成败、内层为确定拒绝或成功；`ensure_linearizable` 完成读屏障。
3. 对外 gRPC 契约零变化：wire 格式、错误码映射、`ResponseHeader` 字段与取值语义不变（内部组装来源改为 identity 经 `NodeStorage`、revision/raft_term 经 outcome）。本 Stage 唯一合法的可观察变化是**时延形状**（并发流水线化）。
4. 配置仍由唯一维护者保证正确（ADR-028）；新增/移除字段只做 schema 解析，不做交叉校验。

## 行为规范

### 1. 启动

装配次序不变：`TcpSocket bind → 装配 → listen`。**前置条件**（非门禁）：启动前 `data_dir` 不存在或为空、身份字段合法，由维护者保证；违反时不承诺友好检测，非空目录上的启动可能以 openraft initialize 失败 panic 收场。`region_id` 移出配置：`NodeStorage::new` 内局部计数器（初值 1）先取首号，再以同一号创建 log_store/Raft/Router/identity，计数器随后移入 NodeStorage。新增两个配置字段（见接口契约冻结符号·config.rs）：`command_timeout_ms`（默认 3000）、`admission_permits`（默认 128），缺省按默认解析；`config.toml` 的 `[node]` 移除 `region_id` 后可启动。

### 2. 提案（Txn）流程

```text
gRPC task → Service 转换（不变）→ NodeStorage.txn → Router
  1. 解析 Region（规则见 §5）→ 读锁内 clone Peer、锁外调用；构造 deadline
                                           失败 → Unavailable
  2. Peer.txn(deadline, ..)：
     a. 获取 admission permit（计入同一 deadline）超时 → Unavailable（未进日志）
     b. client_write_ff admission              失败/超时 → Unavailable（未入队）
     c. admission 成功后不得再插入任何 await：立即把 permit 与 receiver 移入
        tokio::spawn 的有界完成任务；请求任务只等待转交结果（同一 deadline）
        - 转交等待超时 / 结果丢失              → OutcomeUnknown（可能已提交）
        - openraft 原生确定拒绝                → Unavailable（确定未提交，可重试）
        - 成功                                 → 裸 TxnOutcome（raft_term 已由 apply 补填）
        客户端取消：仅停止等待；permit 由完成任务持有至回执终结才释放
```

约束：permit 等待、admission、回执等待三段共享同一 deadline；任何串行循环不得 await 回执；MVCC 唯一写者仍是 openraft SM worker，revision 按 apply 序分配（不变）。若 openraft 异常且永不 resolve，permit 不释放，后续命令以 `Unavailable` 表现（fail-stop）。

### 3. 读取（Range）流程

读取经**两段两方**：完成任务在首次 poll 屏障之前即 spawn，内联执行 `ensure_linearizable`（不受请求 deadline 约束）并持有 permit 至屏障终结，随后把 permit 与屏障结果转交请求任务，由请求任务完成 `ViewReader.load()` → revision 校验 → `view.range()` 同步扫描，返回裸 `RangeOutcome`（raft_term 由 `AppliedView` 以 `last_applied` term 补填）。扫描期取消则 permit 随请求释放（扫描无 raft 残留）；转交时请求方已消失则完成任务 drop 即释放。Range 不进 raft 日志，且不出现在 raft D/R 类型面（类型不可表示）。发布视图不滞后于读屏障的断言保持 fail-fast。`FutureRevision` 语义不变。

**ResponseHeader 组装来源**：身份三元组（cluster/member/region）来自 `NodeStorage::identity()`，Service 构造时缓存一次；`revision` 与 `raft_term` 来自本次 outcome（同源，不事后重读；outcome 由 raft 层组装，mvcc 返回不含 term 的版本化结果）；组装点覆盖 Txn 顶层与嵌套响应头。

### 4. 并发形状与有界性

- 后续命令不再被前一命令的等待阻塞 admission；读不再被串行 actor 阻塞（读与写共享 permit 容量，读风暴可使写等待——有界性的代价）。
- admission permit 覆盖 **Txn 与 Range 两类**命令；容量 = `admission_permits`。raft 侧工作（写回执与读屏障）统一由不可取消的完成任务持有 permit 至其终结——**openraft 内部未完成消息（提案与屏障）数 ≤ 容量**（闭合「无界通道 + 取消窗口残留 + 反复提交-取消复用 permit」的漏洞；屏障消息先 send 后 await，消费前取消同样残留）。
- 背压语义：permit 耗尽时新命令排队，排队计入 deadline，超时返回 `Unavailable`（确定未进日志，客户端可安全重试条件写）。

### 5. 路由解析规则

`region_id` 精确匹配已注册 Region，未命中 `Unavailable`。Region 由原生客户端经请求头显式指定；服务端对请求头零校验——`command_meta` 是 take 后纯转换，缺失或 `0` 随精确匹配自然 miss，与未注册 Region 统一 `Unavailable`；cluster/member 与嵌套操作头未读即忽略。closed 置位与校验在注册表锁内互斥；本阶段无关闭调用方，在途命令允许完成。

### 6. 错误面（场景 → PeerError → gRPC）

| 场景 | PeerError | gRPC |
|---|---|---|
| Region 解析失败或已逻辑关闭；permit 等待超时；admission 失败或超时（未入队）；读屏障失败或超时；**openraft 原生确定拒绝** | `Unavailable` | `Unavailable` |
| admission 成功后回执等待超时或转交结果丢失（可能已提交） | `OutcomeUnknown` | `DeadlineExceeded` |
| `at_revision` 超过当前视图 revision | `FutureRevision` | `OutOfRange` |
| 路由解析后的 region 与 Peer 不匹配（内部不变量） | `RegionMismatch` | `Internal` |

### 7. 取消与重启的可观测行为

- **取消**：gRPC 客户端取消 → 请求任务 drop、仅停止等待；Txn 的 permit 由完成任务持有至回执终结，Range 的 permit 持有至屏障终结（转交后扫描期随请求释放）。已 admission 的提案**不撤销**，entry 照常 apply、revision 照常分配（取消后 key 可能仍被写入是合法可观察行为）。
- **重启**：无恢复语义——pristine `data_dir` 是操作前置条件（§1），非空目录启动不被支持且不承诺友好失败形态。

## 命令

```sh
cargo fmt --all -- --check
cargo check --workspace --all-targets
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
# smoke：空目录启动 → TCP 探活 → SIGINT 退出 0（路径与 Stage 004 相同）
```

## 文件清单

见接口契约 §文件清单。

## 测试策略

- 集成：请求头零校验（region 缺失/0/未注册统一 Unavailable / 未读字段不执法 / 业务形状仍是唯一校验点）；`Peer` RegionMismatch；config 新字段默认值。
- 集成（`tests/server.rs` 既有 **3** 个用例：`Config::new` 调用点一行适配 region_id 参数移除，语义断言零变化）新增：
  - `test_concurrent_txn_pipelined`（业务）：16 并发条件写全部成功、revision 唯一；时延比例 `T_并发/T_串行` 作为非门禁观测数据记录。
  - `test_concurrent_mixed_rw_consistent`（业务）：8 写 + 8 读并发全部成功；**先 await 写成功再断言读回一致**（与写重叠的读允许返回旧值）。
- 模块单测（形状门禁，crate 内 cfg(test)、经 test_support 装配真实 Raft）：**受控完成 gate** 确定性证明「A 未完成时 B 已完成 admission」——gate 只阻塞 A 的结果向请求任务交付（不伪造共识）；A 到达 gate 通知测试 → 测试启动 B → 观察到 B 的 admission 事件后释放 A gate → await 两请求真实成功；watchdog 仅作死锁保险不作延迟门槛；gate 必须挡住 A 请求返回而非仅延迟计数（否则无法与串行 actor 区分）。集成测试链不暴露 cfg(test)，形状证明不进 `tests/`。

## 边界

- 始终：模块封装只走公开接口；内部不变量 fail-fast；测试命名 `test_<场景>_<行为>`。
- 先询问：新增依赖；修改 proto。
- 永不：引入多节点路径、snapshot/恢复、watch/lease/compact、key→region 路由、性能调优参数。
- 磁盘日志载荷类型随 D 收敛而变化（`PeerCommand`→`RaftCommand`）；fresh-start 前置条件下无兼容性要求（ADR-024 边界内）。

## 成功标准

1. 单节点启动、提案、读取、状态应用端到端闭环可用，无 `unimplemented!` 位于该路径。
2. 受控完成 gate 的模块单测通过（§测试策略），确定性证明流水线形状成立。
3. 既有全部测试与 smoke 无回归。
4. gRPC 契约（错误码、ResponseHeader）与 Stage 004 终态逐字段一致。

## 待解决问题

无。
