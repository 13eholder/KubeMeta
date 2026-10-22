# 执行计划

**修订号**：R4
**状态**：全部实施、真实验证及三包独立新reviewer审查已完成，39项AC已验收；用户于2026-10-23授权封版并分批提交，本次不运行任何校验，不推送远端。

## 两道文档门禁

1. 创建Stage、ADR-062～064、Spec与本Plan/Todo；交由本轮新的`StageDesignGateReview`，逐项讨论并修订至明确AGREE。ADR接受/Spec批准发生在此门禁之后。
2. 仅在门禁1完成后，按已一致输入派生TASK-001～012全部Contract；交由另一名新的`StageContractGateReview`审查整组。不能复用前轮报告reviewer或门禁1 reviewer代替第二门禁。
3. 原两道文档门禁已完成。最新用户授权开始实施直到完成，并免除重复hash检查；按下文分工执行，契约旧SHA仅保存原审查标识，不因正常状态/证据/AC回写反复重钉。实质输入冲突仍停止解决，封版仍由用户决定。

## 实施依赖

任务结果和稳定AC唯一位于[Todo](todo.md)，接口唯一位于[Spec](../spec/server-scheduler-boundaries.md)；Contract只投影执行权限与精确变更对象。TASK-001是活文档/实施门禁，不重新创建当前Stage。

```mermaid
flowchart TD
    T1[TASK-001 正本与门禁] --> T2[TASK-002 错误协议]
    T2 --> T3[TASK-003 KV转换]
    T3 --> T4[TASK-004 控制面转换]
    T3 --> T5[TASK-005 批次取消]
    T4 --> B[WP-A：006/007/008 原子工作包]
    T5 --> B
    T1 --> T9[TASK-009 身份存储]
    B --> T10[TASK-010 恢复链]
    T9 --> T10
    T10 --> T11[TASK-011 依赖清理]
    T11 --> T12[TASK-012 综合验收]
```

TASK-012实际依赖002～011全部完成，图中通过传递边简写。原有依赖全部保留；本次选择同一代码工作包内串行修改，不采用004/005或009的可选并行，以避免bootstrap.rs、node.rs、scheduler.rs等交叠文件反复交接。WP-A包含006→007→008，箭头仅表示同一集成owner的包内编辑顺序，不是前一Contract须先COMPLETED的门禁。004与005实际验收后，主模型把三份契约共同授权、同时核验READY；007建立Client::run，008完成其stop/join，同一owner顺序编辑交叠文件。008结束后运行整链验证，006/007/008各自AC证据分别回写、一并分别验收，此前三者均不得单独宣称COMPLETED。不能引入stub、临时双接口或半个run求独立通过。010须等WP-A三份全部验收及009完成，010/011串行。

## 执行者与合并委派

主模型是全部Markdown与治理状态的唯一写者：执行TASK-001，维护Spec/ADR/Plan/Todo/Contract/Stage及本轮证据，完成TASK-012的C1/C2与文档检查，负责输入核验、接口一致性和逐AC验收。主模型不实现或修补Rust/Go/proto/生成物/代码测试；代码发现交回对应task owner处理。

保留TASK编号与36项AC，合并的是委派会话及连续工作范围，不新增替代Task或删除原Contract。三名代码执行者均使用默认task sub agent，不使用scout、sonic或reviewer承担实现。

| 工作包 | task执行者 | 包含任务与包内顺序 | 可交付检查点 |
|---|---|---|---|
| G1：协议、领域转换与取消 | CodeContracts | 002→003→004→005 | 领域拒绝Rust/Go闭环、command唯一codec、控制面unary期限、批次取消证据 |
| G2：身份基础与通信生命周期 | RuntimeLifecycle | 009→WP-A（006→007→008） | 身份格式/真实I/O、revision取消、心跳代际/ACK、统一stop/join |
| G3：恢复、依赖与最终代码验证 | RecoveryIntegration | 010→011→012的C3及V1/V2代码侧验证 | 公开入口恢复、生产依赖清理、受影响测试迁移和综合运行输出 |

实际批次为：主模型001 → G1及本包验证 → 新reviewer R-G1通过 → G2及本包验证 → 新reviewer R-G2通过 → G3及综合验证、主模型012文档汇总 → 新reviewer R-G3通过 → 主模型最终验收。R-G1/R-G2/R-G3是三个互不相同、未参与实现的新reviewer，均不复用原设计/契约reviewer；G3审查兼做整链最终审查，不另派第四名。代码工作包不并发，前包审查未过不得启动后包；只授予当时READY子任务的Allowed写集。G2先完成009，保留009只依赖001的语义。

除WP-A既有共同授权外，包内跨Task仍有真实门禁：执行者完成当前Task的编辑后报告并暂停该Task写入；主模型授权该检查点验证，确认实际postconditions、回写AC并将其COMPLETED，再核验下一份Contract为READY，向同一执行者续发。初次只下发已READY的子任务，其余契约仅作只读后续背景，不能提前修改。分组不会把002～005或010～012变成新的原子验收例外。

### 下发内容与证据流

- 阅读顺序：项目规则 → invariants及相关architecture/conventions → 对应ADR/Spec → 当前READY Contract与前置Required Evidence → 目标代码和测试。逐包明确允许读取的跨模块内部实现、只读与可写边界；内部可见性不授予跨层调用权。
- 代码写集：当前授权Contract列出的生产代码、schema、工具生成物和测试；TASK-012仅C3交给G3。全部`.agents/docs/`由主模型写；task只提交文件/符号清单、命令、实际输出位置、AC对应结果、偏离及风险，不直接改Markdown、Contract状态或AC勾选。
- 构建/测试/格式化/生成器在统一检查点执行，不在编辑中途反复运行，也不并发启动同一工作区构建。task负责执行具体命令与真实RPC/进程/库场景，主模型核验输出并写证据。若后续Task会删除前一步测试入口，先取得该步独立证据。
- 越界或冻结接口冲突立即停止，交主模型按上游规则修订；禁止主模型顺手改代码、执行者擅自扩权、stub/shim、mock/注入/模拟/冒烟测试。失败由原代码owner修正，不能删业务断言或收窄验收标准。

### 每个工作包的新reviewer门禁

每包完成代码修改、取得对应Contract要求的本轮验证输出，并由主模型整理该包文档与证据后，才新建本包reviewer；reviewer只读，不承担实现或修改文档。每名reviewer先读规则/invariants、对应ADR/Spec、该包Contract及前置证据，再审查实际变更和受影响调用方，最后核对验收输出与文档。

- R-G1：审查002～005的错误协议/Rust-Go分类解码、command领域类型及codec归属、控制面期限、批次取消和该包测试/生成来源。
- R-G2：审查009及WP-A三份契约，重点检查身份格式与持久化顺序、取消/deadline/丢流、心跳代际和ACK门禁、stop/join；消费G1已通过证据，并检查两包交界。
- R-G3：审查010/011/012代码与文档、公开入口恢复、原身份/地址/membership、生产依赖清理及全部36AC综合证据；以最终代码状态核对前两包保证是否仍成立，不仅审最后一包局部差异。

reviewer报告具体文件/符号、严重性、违反的合同及明确结论。发现由原task owner修代码、主模型修文档，补跑受影响验证后交本包同一reviewer复审，直到明确通过且无开放阻断；下一包必须使用另一名新的reviewer，不能复用前包reviewer。若修复涉及已终态Contract，保留原记录，由主模型按规则新增修复Task/READY Contract交原owner，不能覆盖旧终态证据。后包若破坏前包保证，必须补相应回归证据，本包reviewer核对。

主模型在`verify/implementation-gates.md`记录G1/G2的实际reviewer身份、审查版本、发现/修复/验证/复审结果及下一包放行；G3结果写入TASK-012 C2既定的`verify/final-implementation.md`。以上路径在实施时按真实证据创建，本次不预填通过。主模型逐AC验收与reviewer对抗审查职责分离。

TASK-012在综合验证、文档检查及R-G3无开放阻断后才COMPLETED；此前即使C3已交付也不能完成整份契约。全部有效Contract验收、三包审查均通过后，才请求用户封版。

## 检查点

- CP1：002～004后，codec纯行为与Rust/Go协议消费保持。
- CP2：005～008后，revision取消、心跳代际、资源停止整链可运行。
- CP3：009～011后，公开入口固定/首次port0恢复、原地址membership、生产依赖闭环。
- CP4：012后，全部有效Contract的Required Evidence与36项AC齐全，三包各自新reviewer无阻断，R-G3完成最终整链审查，再由用户决定封版。

## Contract状态与输入

Contract第一次落盘均有Stage前向索引，不回链Stage。一般任务只有实际前置验收并复核当前接口/修订号后才READY；WP-A仍为唯一共同授权例外，006～008同owner共同执行、整链后逐份验收。普通任务按原依赖逐项验收续发，不因工作包合并豁免AC。用户已免除重复hash检查，治理状态/证据回写不触发反复重钉。

执行前读取完整Contract，已批准ADR/Spec/Todo有相关语义变更时退回DRAFT并重新核验；未决架构BLOCKED_BY_ARCHITECTURE，禁止自行补设计。状态与偏离立即镜像Stage；终态保留证据，取消残留需实际撤回或有接管验收。

## 验证与风险

Spec V1是允许的命令/测试基线；不得以含Proxy注入的旧全量测试替代门禁。最重要风险是端口恢复与membership失配、worker后取消链断开、陈旧ready、begin_stop/stop早退、持久I/O等待取消导致后台资源未结束。每项对应Spec S3～S6及任务AC；静态审查与真实运行证据分别记录。合并会话增加上下文跨度，用原Contract逐项门禁控制；串行执行牺牲可选并行度，换取共享文件单一owner和清晰接管。

实施按具体Contract取得本轮构建、允许测试、真实RPC/进程与架构证据；主模型做必要链接/索引检查并如实登记每包新reviewer结论，不以文档或历史通过替代行为验证。
