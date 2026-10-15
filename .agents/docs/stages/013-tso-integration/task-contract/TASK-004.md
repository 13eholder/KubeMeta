# Task Contract：显式 revision 与 Region 水位状态机

## 状态（Status）

COMPLETED

静态验收（2026-10-17）+ 统一验证回填：`cargo test -p server --lib` raft/mvcc 套件全绿。证据索引见 [implementation.md](../verify/implementation.md)。

## 父任务（Task）

- ID：TASK-004。
- Source：[任务列表 TASK-004](../tasks/todo.md#task-004)，修订 1。
- Result：Raft 状态机唯一持有 F，MVCC 只消费显式 revision 并按固定目标读取。

## 权威输入（Authority Sources）

阅读顺序：仓库规则 → [ADR-053](../docs/adr/ADR-053-tso-watermark-read-write.md) D04～D06 → [Spec](../spec/tso-integration.md) R03～R05 → [接口输入](../spec/interfaces.md) S3 → C1～C4 及对应测试。

输入版本：ADR-053 已接受 2026-10-17；Spec 修订 4；接口修订 2；Task 修订 1；Plan 修订 2；自包含设计摘要 `e51c6c1ad1db1f1f605aa26c0c332516bbb7e8a75a572b389b4c88053588ca1f`。依赖 TASK-001；调用方冻结接口由 S3 提供。

## 验收映射（Acceptance Mapping）

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-004/AC-01 | C1、C2、C3 / P1 | V1 |
| TASK-004/AC-02 | C1、C3 / P2 | V2 |
| TASK-004/AC-03 | C2、C3、C4 / P3 | V3 |

## 变更对象（Change Targets）

### C1：日志命令与执行结果

- File：`server/src/command.rs`，修改 RaftCommand、RaftOutcome。
- 当前：RaftCommand::Txn(TxnCommand)，RaftOutcome 仅 Txn/None。
- 目标：S3 的带 revision Txn、Advance 与 RevisionReject/Advance 结果；删除旧 Txn 形状。保持 serde 编码能力，不保留旧日志分支。
- Interface：S3.1；消费者为 `server/src/raft/state_machine.rs`、`server/src/peer.rs`、`server/tests/unit/raft/state_machine.rs`。`server/src/raft.rs` 的 TypeConfig 仍引用同名类型，无行为改造。

### C2：MVCC 写入口

- File：`server/src/mvcc/state_machine.rs`，修改 MvccStateMachine::apply_txn、apply_txn_inner、view；删除 MvccApplied 及本地发号状态。
- 当前：apply_txn 内部 revision+1，返回 MvccApplied，只有真实修改消费该号。
- 目标：按 S3.2 消费显式 r，返回 TxnResult；compare 和数据变更逻辑继续由现有 Backend 负责，无变更不生成版本；不持有 F，不自行分配/推进全局号。
- Interface：S3.2；生产唯一直接调用方 C3，测试调用方为镜像 state_machine 测试。

### C3：F、apply 与发布视图

- File：`server/src/raft/state_machine.rs`，修改 StateMachine::{new,publish,apply}、AppliedView::{revision,range}，新增 watermark 出口。
- 当前：AppliedView::revision 转发 MVCC revision，无 F；Normal Txn 直接调用 MVCC。
- 目标：按 S3.3 持有/发布 F；r≤F 先拒绝且不执行 compare；有效 Txn 无论有无数据变更均 F=r；Advance max 幂等；所有日志推进 last_applied，批末完整发布先于 apply 返回。删 AppliedView::revision，读目标/响应 revision 显式传入 range。
- Interface：S3.3；ViewReader::load 签名保持，返回不透明完整视图。Peer 的调用方改造由 TASK-006 拥有。

### C4：MVCC 显式快照扫描

- File：`server/src/mvcc/view.rs`，修改 MvccView::{new,range}，删除 revision 字段/出口和 MvccRead。
- 当前：range 将 0 解析为 MVCC 自有 revision，并附带该 revision 返回。
- 目标：S3.2 显式接收 read_revision，直接返回 RangeResult；0→C 已在 Peer 解析，不在 MVCC 重建 latest 概念。保留负 revision 既有空结果、稀疏历史、墓碑与投影语义。
- Interface：S3.2；生产调用方 C3。`Backend::range` 与 State 的签名和分层无变化。

## 接口（Interfaces）

S3 是精确目标签名唯一输入，契约不维护另一份类型定义。`TxnCommand`、`RangeCommand`、`RangeOutcome`、`TxnOutcome` 及 service wire 签名保持；只有 S3 枚举与内部 MVCC/AppliedView 出口改变。

LSP 已核对：RaftCommand 消费者在 raft.rs/peer.rs/raft state_machine 与镜像测试；apply_txn 消费者为 Raft 和 MVCC 镜像测试；AppliedView::range/revision 消费者为 Peer 与 Raft 镜像测试。执行前重新查询引用，新增超出写集的调用方交给集成负责人，不直接越界。

## 前置与后置（Preconditions / Postconditions）

- 前置：TASK-001 已建立新规则；S3 输入已冻结。MVCC 收到的 r 已由 Raft 检查，不能重复客户端业务形状校验。
- P1：C1～C3 的写结果与拒绝无副作用合同闭合。
- P2：C3 发布的 F、MVCC、LogId、membership 同源，控制/拒绝/空操作均更新应用进度。
- P3：C4 扫描显式目标，不因本地最后变更较小而拒绝稀疏 revision，不泄漏晚于目标的版本。

## 职责（Owns / Does Not Own）

Owns：C1～C4、`server/tests/unit/mvcc/state_machine.rs`、`server/tests/unit/raft/state_machine.rs` 的行为迁移及新增边界场景。
Does Not Own：Peer、网络客户端、Node 装配、service、Backend 内部算法、proto、Go、日志恢复和快照。`server/src/mvcc.rs`、`server/src/raft.rs`、Backend 和 command/result 只读。

## 不变量（Invariants）

遵守 ADR D04～D06；F 只由日志应用推进。MVCC 无发布职责、无 Raft/网络依赖；不复制键空间，不为响应 revision 重新扫描。Range 头 revision 与 KV mod/create_revision 不混淆。

## 权限（Allowed / Ask First / Forbidden）

- Allowed：上述 4 个生产文件与 2 个测试文件；在其内部增加私有 helper，不新增生产注释。
- Ask First：确需修改 Backend/KeyIndex、导出新的通用类型、改变 S3，或发现未被分配的调用方。
- Forbidden：旧 Txn alias/shim、本地计数回退、快照/重放实现、源码字符串测试、只为单测加入生产钩子、跨顶层内部模块访问。

## 验证（Verification）

由集成负责人在 TASK-006/007 消费者接通后统一运行，不中途构建：

- V1：镜像测试覆盖稀疏 Put/Delete、有效 compare 失败/空删除、旧号拒绝且不求值 compare；检查精确 KV 版本和结果。对应最终 `cargo test -p server --lib`。
- V2：镜像 Raft 测试覆盖重复/低目标 Advance、Blank/Membership、同批多个结果和发布视图；断言 F、完整 LogId 与数据相符。
- V3：通过显式不同 read_revision 检查稀疏历史、删除前后、负值空读、视图含后写仍按旧目标扫描；检查无旧本地发号和兼容分支。

## 必交证据（Required Evidence）

变更符号与实际调用方清单、S3 符合性、V1～V3 的测试位置和集成命令结果、无旧路径的检查结果；deviation/输入冲突或 none。测试未运行时明确标等待集成，不自行标 COMPLETED。

### Required Evidence 回填（2026-10-17）

- 修改符号：RaftCommand::{Txn{revision,command}, Advance{revision}}、RaftOutcome::{Txn, RevisionReject, Advance, None}（command.rs）；apply_txn(txn, revision)（mvcc/state_machine.rs）；range(command, read_revision)（mvcc/view.rs）；StateMachine/AppliedView 私有 watermark 初始 0（raft/state_machine.rs）。测试：旧号拒绝、空删除推进 F、重复/低目标 Advance、Blank 单独发布（test_apply_blank_publishes_last_applied）、显式历史/负 revision 读。
- V1～V3：`cargo test -p server` 全部通过；审查点①建议 6 已采纳。
- Contract deviation：none。上游冲突：none。

## 停止条件（Stop Conditions）

需要改变 F 所有权、CAS 求值时点或恢复承诺；出现 S3 不足以表达的外部结果；超出写集才能迁移消费者——停止并请求上游修订，不能自行加入 fallback。
