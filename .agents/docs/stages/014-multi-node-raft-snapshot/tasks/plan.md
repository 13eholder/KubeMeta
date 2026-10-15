# 实施计划：多节点 Raft 网络、快照与启动成形

**版本**：修订 2
**状态**：ADR/Spec/Contract 均已通过审查；等待用户批准实施。实施审阅按 R1～R5 合并批次执行，文档更改只由主 agent 进行。

## 依据与语义边界

采用 [ADR-054](../docs/adr/ADR-054-multi-node-raft-network-snapshot.md)、[Spec](../spec/multi-node-raft-snapshot.md)、[接口输入](../spec/interfaces.md) 与[自包含设计](../../../design/raft-network-snapshot-multinode-plan.md)。成形路径、快照内容、传输编码、心跳与 NotLeader 语义已由用户裁决；本计划只安排落点、依赖、写集与检查点。

当前活文档仍把系统描述为单 Store、单 voter、无 Raft 网络、无快照；实现前必须先按已批准决定更新规范正本，不能以现有代码/旧测试反向否决。

## 任务与波次

| 波次 | 任务 | 交付 | 必须先有的输入 |
|---|---|---|---|
| A | TASK-001（编排者执行） | 不变量、依赖白名单、错误模式正本迁移 | 已接受 ADR、已批准 Spec |
| B | TASK-002 | Scheduler Bootstrap V2 持久化与恢复 | TASK-001；S3 |
| B | TASK-004 | Config、双 socket 与通告 | TASK-001；S1 |
| B | TASK-009 | MVCC 逻辑快照记录与 opaque view | TASK-001；S6.2 |
| C | TASK-003 | Scheduler N peer 服务路径与心跳校验 | TASK-002；S3 |
| C | TASK-005 | 拓扑发现、StoreMeta 成员与 PeerNode 映射 | TASK-003、TASK-004；S1/S2/S4.3 |
| D | TASK-006 | Raft wire proto、出站网络与 PeerNode TypeConfig | TASK-005；S4.1/S4.2/S5 |
| E | TASK-007 | 入站 Raft 服务、Raft 实例注册表与 peer listener | TASK-006；S4.4/S5.3 |
| E | TASK-008 | 单 voter → learner → voter 成形与 readiness | TASK-005、TASK-006、TASK-007；S4.2 |
| F | TASK-010 | SnapshotFile、状态机方法、策略与配置 | TASK-004、TASK-008、TASK-009；S6 |
| F | TASK-012 | leader-only 心跳、完整 progress 与 client listener 门禁 | TASK-003、TASK-008、TASK-010；S7.1 |
| F | TASK-013 | NotLeader、gRPC 错误信封与 Go client 路由修正 | TASK-008、TASK-012；S7.2 |
| G | TASK-011 | 快照分块传输与 learner 追赶 | TASK-007、TASK-010；S5/S6 |
| H | TASK-014 | devstart 多节点编排、端到端验收与实然收口 | TASK-011、TASK-012、TASK-013；S8 |

并行只在同波次互不依赖且可写文件不重叠时成立：

- B：TASK-002（scheduler meta/model）、TASK-004（server config/bootstrap bind）、TASK-009（mvcc）互不重叠。
- C：TASK-003 在 B 后独占 scheduler service/metadata；TASK-005 依赖 TASK-003/004，独占 server bootstrap discovery/scheduler client/global_ctx。
- F 内部顺序：TASK-010 → TASK-012 → TASK-013。TASK-010 先完成 `create_raft` 调用点迁移（`node.rs`）；TASK-012 再改 `node.rs` 心跳类型与 `peer.rs::heartbeat_snapshot`；TASK-013 最后改 `peer.rs` NotLeader/execution/service/error proto/Go。`node.rs` 与 `peer.rs` 不得并行写。
- TASK-011 在 TASK-010 后独占 `raft/net.rs` 快照分支与入站 snapshot 路由；TASK-014 最后收口。

## 合并审阅批次

不在单个 TASK 上设独立审阅门禁。实施按 5 个批次推进，每批次结束由主 agent 汇总证据，交给一个 reviewer 做一次合并审阅；通过后才更新合同/Stage 状态并进入下一批次。

| 批次 | 任务 | 合并理由 | 审阅门禁 | 主要证据 |
|---|---|---|---|---|
| R1 | TASK-001、TASK-002、TASK-003 | 规范正本与 Scheduler V2 是后续全部代码的输入 | G1（检查点 B 的 Scheduler 部分） | 文档链接/语义静态检查；`cargo test -p scheduler`；V1 拒绝、N peer 恢复与心跳集合用例 |
| R2 | TASK-004、TASK-005 | 双 socket、通告与拓扑发现共享启动路径 | G2（检查点 B 收口） | config/bootstrap 单节点回归；N Store 注册/发现；两侧 PeerNode 映射一致 |
| R3 | TASK-006、TASK-007、TASK-008 | 出站、入站与成形必须一起证明真实握手 | G3（检查点 C） | 三 RPC 真实 tonic 往返；listen/注册表顺序；单 voter→learner→voter |
| R4 | TASK-009、TASK-010、TASK-011 | 逻辑快照、文件生命周期与安装传输不可分割 | G4（检查点 D） | MVCC 导出/恢复；非空目录拒绝；purge 后 learner 安装追平 |
| R5 | TASK-012、TASK-013、TASK-014 | 心跳、NotLeader 与端到端验收共同决定运行语义 | G5（检查点 E） | leader-only 心跳；follower NotLeader 路由；devstart 3 节点 Range/CAS；全量构建/测试/格式/静态检查 |

TASK-001 完成后，主 agent 先执行检查点 A 的静态自检，再开始 TASK-002/003；G1 仍合并审阅三者，不另设单任务门禁。

## 合并审阅协议

1. 实施子 agent 只改 Contract 的 Allowed 代码/测试路径；不得修改 `.agents/docs/**`、Stage、Contract、Todo、INDEX 或 verify 记录；不得提交。
2. TASK-001 的文档迁移与 TASK-014 的文档收口由主 agent 亲自执行；TASK-014 的代码/脚本部分可委派，但委派单必须显式排除 `.agents/docs/**`。
3. 每批次结束，主 agent 生成审阅包：批次基线到当前的 `jj diff`、涉及合同、任务 AC 证据表、已运行命令与输出、未运行项、偏离。
4. 每批次只设一个 `reviewer`；reviewer 只读，按正确性、并发正确性、错误处理、可读性、架构、性能与合同 AC 检查，给出 PASS 或 BLOCK（带 ID、证据、最小修正）。
5. BLOCK 由主 agent 修复或重新委派代码修复，再送同一 reviewer 复审；非阻断项登记 tech-debt 或就地修复，不扩大范围。
6. PASS 后由主 agent 统一更新 Contract 状态/证据、`todo.md`、`STAGE.md`、`verify/implementation.md`；必要时按批次提交，子 agent 不提交。
7. 未通过 G1 不进入 R2；未通过当前门禁不进入下一批次。同批次内部按任务依赖串行，允许签名先改后迁移的受控中间态，但不得作为可运行交付。

## 中间状态与检查点

允许受控集成批次内生产者先改签名、消费者随后迁移；中间变更不得作为可运行交付提交。每波完成后由集成负责人统一运行受影响检查，不在子任务中途反复跑全量套件。

1. **检查点 A（规范前置）**：TASK-001 完成静态验收；活文档不再与多节点/网络/快照/NotLeader 冲突；未冒称功能已实现。主 agent 自检通过后进入 TASK-002/003；外部审阅并入 G1。
2. **检查点 B（拓扑与配置）**：TASK-002/003 作为同一 Scheduler 集成批次完成并统一验收，R1/G1 在 TASK-003 后；随后 TASK-004/005 完成，R2/G2 收口检查点 B。Scheduler 可持久化/返回 N peer；三个 Store 可完成注册与发现；单节点配置回归。
3. **检查点 C（传输与成形）**：TASK-006/007/008 按序完成（TASK-007 依赖 TASK-006，TASK-008 依赖两者），R3/G3 收口；真实 localhost socket 下三组 Raft 完成单 voter → learner → voter；入站注册表与 peer listener 顺序正确。
4. **检查点 D（快照）**：TASK-009/010/011 完成，R4/G4 收口；leader 预写 + purge 后 learner 通过 install_snapshot 追平；MVCC 历史/水位一致。
5. **检查点 E（运行收口）**：TASK-012/013/014 完成，R5/G5 收口；leader-only 心跳、NotLeader 路由、devstart 3 节点 Range/CAS 与全部命令通过。

## 共享文件与责任

- Scheduler 是单一集成批次：TASK-002 与 TASK-003 之间不设独立检查点，二者共同编译；可运行检查与 `Metadata::open` 验收放在 TASK-003 完成后。
- `scheduler/src/meta_store.rs`、`model.rs`：TASK-002 独占。
- `scheduler/src/metadata.rs`：TASK-002 负责 V2 类型、restore、`BootstrapPlan`/`plan_bootstrap`/`publish_bootstrap` 的 V2 适配；TASK-003 只做必要的服务调用点与测试适配。TASK-002 的 `Metadata::open` 验收在 TASK-003 完成后执行。
- `scheduler/src/service.rs`：TASK-003 独占。
- `server/src/config.rs`、`bootstrap.rs` 的 bind/start 顶层：TASK-004 负责 bind/config；TASK-005 在 TASK-004 后修改 discovery 段；TASK-007 在 TASK-005 后接 `start` 的 peer socket → `bootstrap_node` → `Server::new` 接线。
- `server/src/bootstrap/node.rs`：TASK-007 先加 listener 启动；TASK-008 在其后改 `region_start_timeout_ms` 期限来源。按 E 波次顺序写。
- `server/src/raft.rs` 的 `PeerNode` 定义与 `server/src/lib.rs` re-export：TASK-005 独占；TASK-006 在 TASK-005 后把 `PeerNode` 接入 `TypeConfig::Node`/NetworkFactory；TASK-008 改 RaftStartError/start 函数；TASK-010 改 SnapshotData/快照配置。按 C→D→E→F 顺序，不允许并行写。
- `server/src/scheduler.rs`：TASK-005 独占（新增 GetRegion/GetAllStores/StoreRecord/RegionRoute）；TASK-012 只扩展心跳输入。
- `server/src/node/global_ctx.rs`、`node.rs` 的 RegionMeta/StoreMeta/注册表：TASK-005 与 TASK-007 顺序修改；TASK-012 扩展 HeartbeatSnapshot。
- `server/src/raft/net.rs`：TASK-006 独占基础三 RPC；TASK-011 在 TASK-010 后追加快照分块联调。
- `server/src/raft/state_machine.rs`、`snapshot.rs`：TASK-010 独占。
- `server/src/mvcc/*`：TASK-009 独占。
- `server/src/peer.rs`、`peer/execution.rs`：TASK-008 → TASK-012 → TASK-013 顺序修改；TASK-008 完成成形，TASK-012 改 `heartbeat_snapshot`，TASK-013 再落 NotLeader 错误映射。TASK-012/013 不得并行写 `peer.rs`。
- `server/src/server.rs`：TASK-007（入站 listener 监督/限额）与 TASK-012（心跳/门禁）顺序修改。
- `protos/kubemeta/error.proto`、`client/go/*`：TASK-013 独占；Go 生成由 TASK-013 负责，写集包含 `client/go/client/v3/kv.go` 与 `txn.go` 的调用方适配（若需要）。
- 活文档：TASK-001 的前置正本与 TASK-014 的真实实现收口均由主 agent 亲自执行；同时同步 `.agents/docs/domain/openraft.md` 的本轮事实。sub agent 只读，不写任何 `.agents/docs/**`。

## 风险与应对

| 风险 | 处理 |
|---|---|
| 先改代码后补不变量/白名单 | TASK-001 是 A 波次硬前置；检查点 A 未通过不得进入 B |
| Scheduler V2 旧 key 被静默忽略 | TASK-002 使用新 key + 显式 V1 拒绝；TASK-003 在集成批次完成后覆盖 `Metadata::open`/服务恢复用例 |
| bootstrap 等待 N Store 的竞态 | 有界等待 + 具名 Topology 错误；AlreadyBootstrapped 通过 GetRegion 校验采纳 |
| peer listener/注册表晚于 Peer::start | TASK-007/008 的启动顺序用例；检查点 C 阻断 |
| learner 等待期不可入站 | create_peer 先登记 Raft 实例，add_peer 后登记 Router |
| 心跳由 follower 覆盖 Scheduler | TASK-012 leader-only + 发送前 `current_leader == self`；TASK-003 集合校验 |
| vote/append 线格式偏离或 Fatal 投影错误 | 只编码 `Fatal<u64>`；`APIError(Infallible)` 不可构造；TASK-006 真实往返用例 |
| append 超限 | PayloadTooLarge + entries hint；双侧 tonic 上限；TASK-006/011 |
| 快照安装先发布后落盘 | TASK-010 固定 decode→重建→rename+sync→发布；AC13 |
| 快照临时/正式文件误删 | SnapshotFile remove_on_drop；TASK-010 AC11 |
| fresh-start 被旧快照/旧目录污染 | 非空 region snap_dir fail-fast；TASK-010 AC11 |
| 无节点重入被误当缺陷 | ADR D01 明确；TASK-014 文档写明运行边界 |

## 授权与执行门禁

- ADR/Spec 已通过 StageSpecReviewer；14 份 Contract 已由 ContractReviewer 复审通过，状态 READY。
- 用户批准实施前不写代码、不提交、不改源码；本轮只制定执行计划与文档。
- 实施按 R1→R5 串行；每批次一个合并审阅门禁。TASK-001 的活文档正本由主 agent 亲自迁移，检查点 A 自检通过后才进入 TASK-002/003。
- 子 agent 只执行 Contract 的代码/测试写集；全部 `.agents/docs/**`、Stage、Contract、Todo、INDEX、verify 记录由主 agent 修改。
- 合同状态在批次门禁 PASS 后由主 agent 统一转为 COMPLETED；未通过保持 READY，不以部分证据冒充完成。
- 用户 2026-10-18 追加指令：合并多个任务的审阅；文档更改只由主 agent 执行。实施前仍需用户明确批准。
