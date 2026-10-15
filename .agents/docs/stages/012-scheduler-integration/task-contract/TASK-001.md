# Task Contract：权威文档迁移

## Status

COMPLETED

## Task

- ID：TASK-001
- Source：`../tasks/todo.md` 的 TASK-001（权威文档迁移）。
- Result：五份架构活文档按 Spec 迁移清单成为权威表述，先于任何代码任务。

## Authority Sources

- Repository policy：`AGENTS.md`（文档防腐、唯一正本、活文档不引用 stages/、禁信息黑洞句）；`.agents/docs/architecture/invariants.md`（最高优先级，本任务对其进行修订，内容以 Spec 已批准迁移点为准）。
- ADR：`../docs/adr/ADR-052-cold-start-scheduler-integration.md`（已接受，2026-10-16）。
- Spec：`../spec/integration.md` 修订3 的「权威文档迁移（实施首个任务）」清单。
- Depends on：无。
- Input Revisions：ADR-052 已接受版；Spec 修订3；reviewer 五轮复核一致（2026-10-16）。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---------|---------------------------------|--------------|
| TASK-001/AC-01 | C1 / P1 | V1, V4 |
| TASK-001/AC-02 | C2 / P1 | V1, V4 |
| TASK-001/AC-03 | C3, C4, C5 / P1 | V1, V4 |
| TASK-001/AC-04 | P2 | V2, V3 |

## Change Targets

### C1：invariants.md 受信部署前提与校验职责

- File：`.agents/docs/architecture/invariants.md`（修改）
- Type / Structure：「受信部署前提」节、「MVCC 命令与业务结果」节、「Store 描述与 Peer 登记」节
- Function / Method：不适用
- Current Behavior：裁定生产存在 standalone 与 Scheduler 两种装配形态；Store 空目录由部署方保证；Txn 单 key 约束在 Command 转换时确定；Peer 尚无独立 peer_id 字段。
- Target Behavior：生产仅 Scheduler 装配（region_id 为统一 Allocator 有效值，范围 `[/registry/, /registry0)`，epoch `(1,1)`）；Server 发现已有 Bootstrap 记录为违反不变量，panic!；两阶段启动（先 bind 不 listen、首次 RegionHeartbeat ACK 后 listen）；心跳断流 1s 退避重连、连续 5 次 panic!；peer_id 三方一致性（受信元数据 == Peer == raft metrics）在构造、start 成功、登记前三阶段门禁；peer_url 只登记不监听。校验职责只保留执行安全不变量层面表述（服务端保留 cluster/Region/epoch/范围/CAS compare/读屏障等执行时门禁），业务参数矩阵的协议合同归 api-subset.md 唯一正本，本文件链接而非复述。
- Interface：无代码接口。

### C2：module-boundaries.md 依赖白名单

- File：`.agents/docs/architecture/module-boundaries.md`（修改）
- Current Behavior：要求 bootstrap 持有已监听 listener；无 scheduler 模块；server 不得依赖 scheduler 方向未定义。
- Target Behavior：bootstrap 不再持有已监听 listener（TcpSocket 先 bind）；允许 bootstrap/server → scheduler（拟新增顶层模块）；scheduler 模块仅依赖 proto/tonic 与自有 DTO，不依赖 node/peer/raft；node 根导出只读 HeartbeatSnapshot 供 server 采集，Server 负责 Snapshot → DTO 显式转换；node/peer/raft 不反向依赖网络客户端。同步改写现行失效条款：`Peer::start` 使用 store_id 的条款改为 peer_id 作 OpenRaft NodeId 与唯一 voter、store_id 仅承载节点；`client/v3` 不依赖 compat 的条款改为允许 `client/v3 → internal/compat`（禁止反向依赖 facade）；BootstrapError 五变体的条款补充新增 Scheduler/Network 变体的归属（bootstrap 拥有）；Router 私有条款补充 node 根内部只读 Peer 出口归 node 模块。
- Interface：无代码接口。

### C3：request-flow.md 启动与请求路径

- File：`.agents/docs/architecture/request-flow.md`（修改）
- Current Behavior：standalone 固定 Region 启动流；无 Scheduler 发现与心跳。
- Target Behavior：启动流为 bind socket → GetMembers → AllocId(1) → PutStore → AllocId(2) → Bootstrap → 装配 → 首次 RegionHeartbeat ACK → listen；请求流经 Go Client 发现路由至 Store；心跳双流与断流重连/panic 语义。
- Interface：无代码接口。

### C4：api-subset.md 校验职责

- File：`.agents/docs/architecture/api-subset.md`（修改）
- Current Behavior：规定 Service 在路由前完成业务形状校验，TryFrom 返回业务参数错误。
- Target Behavior：Client 负责业务形状矩阵（空 key、负值、资源范围形状、CAS 四模板）；Server 仅拒绝缺失 wire 字段、数值不可表示与 UnrepresentableRange；执行时门禁（cluster/Region/epoch/范围/CAS compare/读屏障）表述不变。
- Interface：无代码接口。

### C5：overview.md 装配形态

- File：`.agents/docs/architecture/overview.md`（修改）
- Current Behavior：含 standalone 装配描述；Server 持有已监听 listener；peer 从 ctx 读 store_id；Scheduler 接入未实现、client runtime 未实现的形态描述。
- Target Behavior：装配形态与 C1 一致（生产仅 Scheduler 装配、单 Store 单 voter）；Server 两阶段 socket；peer 身份为 Scheduler 分配的 peer_id；Scheduler 接入与 Go Client runtime 为当前能力描述（client/v3 → internal/compat 方向）。
- Interface：无代码接口。

## Preconditions

- ADR-052 已接受；Spec 修订3 已批准（含两项注释规则新增），迁移清单即本任务 Change Targets 的依据。

## Postconditions

- P1：C1～C5 的迁移点全部落地，五份文档互相一致，且与 Spec 迁移清单逐条对应。
- P2：四规则合规：活文档不引用 stages/ 路径与 Stage 编号；无信息黑洞句；同类事实唯一正本（流程→request-flow、不变量→invariants、协议合同→api-subset、依赖白名单→module-boundaries）；头部元数据「最后核实」为纯日期。

## Owns

- 上述五份文档的迁移改写。

## Does Not Own

- `.agents/docs/stages/**`（Stage 记录归主模型）；`docs/client.md`（归 TASK-006）；任何代码文件；Scheduler 已实现行为的再定义（以 Stage 011 已封版合同为准，只读参考）。

## Invariants

- `AGENTS.md` 文档防腐：唯一正本、禁信息黑洞句、活文档不引用 stages/。
- 本任务是把 Spec 已批准迁移点写入权威文档，不创造 Spec 之外的新规则；发现迁移点与现行文档其他条款冲突时停止上报。

## Interfaces

- Consumes：Spec 修订3「权威文档迁移」清单（逐条）。
- Produces：修订后五份活文档（文字层面无代码接口变化）。
- C1～C5 Changes：无代码签名。
- C1～C5 Callers：不适用。

## Allowed

- 修改 C1～C5 列出的五份文档；行文组织（段落顺序、措辞）由执行者决定，语义不得超出 Spec 迁移清单。

## Ask First

- 需要改动五份之外的文档；需要写入 Spec 迁移清单未列出的规则；发现 Stage 011 已封版合同与本清单冲突。

## Forbidden

- 新增 stages/ 路径引用、ADR 编号引用（作为规则依据时）、信息黑洞句；删除与本轮无关的既有裁定；修改任何代码或 proto；把 Spec 未定的实现参数写成规则。

## Verification

- V1：C1～C5 → 逐条对照 Spec 迁移清单核对文档正文 → 每条迁移点在文档中可定位。
- V2：P2 → 在 `.agents/docs/architecture/` 上 grep `stages/`、`Stage 0`、`不承诺|不扩大|不代表|不等于|不预先|不另行` → 无命中（系统行为否定句除外）。
- V3：P2 → 相对链接与索引检查（解析五份文档的相对链接目标存在）→ 全部存在。
- V4：合规 → 变更只涉及五份目标文档 → `jj diff --summary` 受限。

## Required Evidence

- 修改文件清单与每份文档的迁移点对照表
- V1～V4 执行结果
- Contract deviation，或 `none`
- 与真实代码/文档冲突的上游假设，或 `none`
（2026-10-16 验收记录：五份文档迁移点对照表见执行报告；V2 由主模型复跑 architecture/ 合规 grep 无命中；V4 由主模型经 `jj diff --summary` 核验仅五份目标文档变更；deviation `none`；非阻塞事实一条——`conventions/error-handling.md` 仍列 BootstrapError 五变体，待 TASK-004 落地后由主模型在收口阶段同步。）

## Stop Conditions

- Spec 迁移清单与 invariants 其他条款、Stage 011 封版合同冲突。
- 需要修改代码、proto 或五份之外文档才能闭合。
- 发现迁移清单遗漏了必须同步的权威表述（补清单需回上游）。
