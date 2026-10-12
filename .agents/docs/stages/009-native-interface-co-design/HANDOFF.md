# Stage 009 交接：接任编排与执行调度

**日期**：2026-10-11。
**接收者**：接替主模型、开始编排调度实现 sub agent 的新 agent。
**用途**：工作状态与启动路线，不取代 Spec、API、Todo 或 Contract 的权威正文。

## 1. 当前状态：设计/规划完成，生产实现尚未开始

- 项目：KubeMeta，唯一目标上层应用 Kubernetes v1.35.5，参考 etcd v3.6.5 的必要调用面。
- 活动工作为 [Stage 009](STAGE.md)：原生服务端接口重构，协同定义 Server、Go Client、Scheduler。
- [Spec v2](spec/native-interface-refactor.md)、[API v2](design/native-api-contract.md) 已与 reviewer 达成一致。
- [Plan v1](tasks/plan.md)、[Todo v1](tasks/todo.md)、十二份详细 [Task Contract](task-contract/TASK-001.md) 及执行知识包也已由**同一个** reviewer 复审 `agree`；剩余发现/问题均为0。
- Stage仍draft；十二Task都是pending，十二Contract都是DRAFT。没有任何COMPLETED或实现任务分派，也没有修改生产Rust/Go/proto。
- 上游架构方向已由用户接受，具体执行计划仍保留人类接受/依赖实证/READY门禁。本次用户要求写交接给接任编排agent，不要凭“文档审查通过”虚造实现批准或前置已完成。接任会话明确要求按该计划开始实现后，记录接受并逐项READY，不重新问已关闭的设计问题。

## 2. 本阶段目标与不做范围

### 2.1 要交付

1. 原生 `kubemetapb` 四份完整schema：meta、error、kv、scheduler；Go/Rust从唯一源生成。
2. Rust native服务真实实现Range与CompareAndMutate，保持原Command/Peer/Raft/MVCC业务语义。
3. 必要Go兼容产物：调用者只改业务import前缀后能编译的API/type/helpers、受限Txn表达、纯正规化/结果/错误适配。
4. Scheduler13RPC只定义schema，不实现/启动handler；元数据/error共源。
5. 真实原生RPC及编译见证、受影响测试/生成/活文档联动，最终删除旧etcd wire路径，不留双服务或fallback。

### 2.2 明确不交付

用户选择 **7C**：完整Go Client.New/连接/自动发现/路由/重试运行留后续；本轮不增加Store元数据握手或最小Scheduler。不做Scheduler/TSO运行、恢复/持久化扩展、全范围初始化、Compact/Watch/Lease/Status业务化、补副本/Split/快照、跨Region事务。

必要Go不可用入口按用户要求明确panic，不返回fake成功；不要把源码兼容、生成stub存在或编译通过写成完整K8s运行兼容。原生真实调用者可以直接使用生成stub、显式header/context调用Rust，不经过不可用的Go Client.New。

## 3. 已关闭的设计理念与硬边界

### 3.1 三个契约分开

- **Go兼容调用面**：必要etcd派生结果/error与原调用语法；不是完整clientv3。
- **KubeMeta原生RPC**：真正需要的Region/epoch/元数据/错误；不扩展etcd消息塞路由字段。
- **内部Command**：协议无关的领域输入；proto/tonic只在RPC边界，不进MVCC、Peer日志格式或内部数据。

Go网络runtime延后，但pure参数构造/正常化/结果错误转换是真实现。不能复制完整etcd retry/balancer/watch/keepalive后留下dead weight。

### 3.2 事务与版本

journal源码已核实是单层同key Version等值→Put/ReadCurrent；必要Txn链式语法保留，最终正规化成现有四模板，不需要通用操作树。四模板/flags与字段都已成文，不让worker去查源码或自行选择。

历史请求R控制KV版本，Header/包装Revision取实际当前H或CAS outcome；不要用请求R覆盖返回revision。失败回读必须同一次apply，不随后发Get补响应。List.Count是当前请求区间总匹配数、不受limit；Continue改变start后Count是剩余区间，不是页长或首屏固定prefix总数。

### 3.3 身份与错误

- RegionMismatch只比较region_id；它在当前Peer admission前拒绝，确定未写，可由未来客户端先修正metadata/有限重试，最终再映射。
- 受信元数据的peer_id与实际Peer矛盾说明系统内部错误，发现处fail-fast；不返回PeerMismatch、不交客户端重试或映射。
- 原生业务错误放响应头，类型化变体；未知/缺失kind、矛盾payload不能当成功。
- 无对应etcd sentinel时先看可恢复性和确定性，再决定公开status；未知写不重放。
- cluster_id mismatch是InvalidRequest专用原因，永久拒绝，不透明切集群。
- Rust错误体系不重建；发生处保requested/actual、版本、timeout/reply-lost与可得诊断；不丢来源后猜原因。

### 3.4 保留现有系统保证

生产固定Region1、有限 `[/registry/, /registry0)`、单Store/单voter、fresh-start。配置身份仍初始化StoreMeta，不接Scheduler分配。MVCC仍按组自增，ensure_linearizable＋完整LogId/AppliedView读屏障仍在；不切TSO水位读。

`compact_rev_key`不在生产范围内，仍拒绝，不为journal开特例，不实现Compact。业务模板可复用不是compactor已运行。

admission成功后receiver/permit零await转交不可取消完成任务；RPC取消/超时不归还在途容量或撤销已提交写；读取permit覆盖真实屏障与同步扫描。不要为接口迁移改变这些保证。

## 4. 接任主模型首先读什么

1. 仓库自动注入的AGENTS规则；[系统不变量](../../architecture/invariants.md)、[模块边界](../../architecture/module-boundaries.md)、[错误约定](../../conventions/error-handling.md)、[测试约定](../../conventions/testing.md)、[委派约定](../../conventions/delegation.md)。
2. [ADR-040](docs/adr/ADR-040-native-api-compatibility-boundary.md)、[ADR-041](docs/adr/ADR-041-native-contract-scope-and-errors.md)，以及保存原用户裁决的 [user_design.md](../../../../user_design.md)。
3. Spec/API，然后Plan/Todo；不要重新拆一套任务或重裁定关闭的7C/范围。
4. 下列自包含知识包，再读将要调度的完整Contract。

### 执行者需要的知识已经在文档中

- [执行知识手册](tasks/execution-handbook.md)：K8s方法/用途、Go完整Config/named types/helpers/wrapper/Watch纯方法、结果/error、Rustcaller清单与具体数据预期。
- [兼容六文件素材](design/compatibility-materials.md)：六份完整可落库proto、字段/大小写/编号/gogo options/唯一imports；不要求worker调查闭包。
- [验证recipe](tasks/verification-recipes.md)：完整ABI编译输入、完整Go native薄调用器、完整临时Rustfixture、明确命令/预期。
- [D01–D40追踪](spec/decision-traceability.md)：每项裁决正文归属，非第二套字段契约。

**用户反复强调**：实现sub agent没有本对话K8s/etcd知识，不能再让他们核实外部源码。资料中的source链接只追溯；worker只读自身目标/已列caller作编辑上下文。发现实际code与资料矛盾立即交回主模型，由主模型处理，不让worker外查一个更方便的解释。

## 5. 十二任务与依赖

| ID | 结果 | 直接前置 |
|----|------|----------|
| [001](task-contract/TASK-001.md) | 原生meta/error完整schema | 无 |
| [002](task-contract/TASK-002.md) | KV/Scheduler schema与增量Rust生成 | 001 |
| [003](task-contract/TASK-003.md) | Go module/固定生成工具/来源基线 | 002 |
| [004](task-contract/TASK-004.md) | compat KV/MVCC与基础错误 | 003 |
| [005](task-contract/TASK-005.md) | Watch/Lease/Status/Member消息闭包 | 004 |
| [006](task-contract/TASK-006.md) | Go core ABI/type/明确不可用入口 | 005 |
| [007](task-contract/TASK-007.md) | 真实options/Compare/受限Txn表达 | 006 |
| [008](task-contract/TASK-008.md) | 五方法包装/附属纯方法 | 007 |
| [009](task-contract/TASK-009.md) | 纯DTO正规化/结果/错误适配 | 002、005、007 |
| [010](task-contract/TASK-010.md) | 真实静态epoch与最小错误信息准备 | 002 |
| [011](task-contract/TASK-011.md) | native原子服务切换/全部Rust调用者迁移 | 002、010 |
| [012](task-contract/TASK-012.md) | 跨产物真实验收、ABI见证/活文档 | 008、009、011 |

默认执行顺序001→012；DAG没有环。009不依赖008、Rust010/011不依赖完整Go运行。编辑权限在Contract，Todo是父Task/AC唯一正文；36个局部AC逐项映射C/P/V，别创造另一套验收清单。

### 关键过渡编译安排

- 002新增native输出，但旧etcd exports仍有消费者，暂保留；不双注册协议。
- 010只建epoch/错误data并同步旧mapper匹配；**不删CommandMeta三字段**。
- 011同时改CommandMeta→region_id/epoch、Router验证、Service、注册、所有literal/test caller；最后才删旧service/source/exports。不能先删字段/exports让下一任务修编译，也不加临时默认epoch/Region shim。
- 006先让所有public types互相引用闭合、包可编译；007/008接续实现pure部分，避免“下一task补缺type”。
- 009只import own DTO/rpctypes/标准grpc，不import client/v3或kubernetes，防facade↔compat循环。
- 012只是验收/活文档，不越权补未实现业务；缺陷归原任务或新获批准Task。

## 6. 接任后的调度步骤

1. 消费上面的权威输入和审查记录；当前没有实现进度可“接着跑半个任务”，首个可准备的是TASK-001。
2. 根据接任会话的人类明确接受/执行指令记录Spec/API/计划批准，不将本交接/审查记录冒充批准。依赖没有实际交付之前不能标满足。
3. 对TASK-001核验完整Contract、源版本/前置/AC映射，满足后DRAFT→READY，同步STAGE前向镜像；不一次把十二个改READY。
4. 向执行sub agent传完整READY Contract或精确路径，并明确阅读顺序与知识包；不用重新概述成第二份会漂移的契约，不要求外部研究。
5. **同一时间只允许一个代码写者，包括主模型和任何sub agent**。共享文件的串行接续已有规划；文件不重叠也不能并行改代码。只读review可以独立进行。无需创建锁、检查进程/Git状态或做多余防写者校验。
6. 执行者在权限内实现、按合同验证/回Required Evidence；主模型对AC/接口/权限/来源与实际命令结果验收。代码阶段导出变更按工具政策LSP refs迁本repo caller，不当成重新研究外部知识。
7. 只有有效AC/证据与合规完整，Contract→COMPLETED、Todo勾选，再同步STAGE；前置在真实COMPLETED后才能推动下个Task READY。
8. 有未定架构/错误前提/越权则停止；主模型消解后更新上游/契约及输入修订，相关READY退DRAFT。取消保原ID/原因/变更处置，不把CANCELLED当验收通过。
9. 全Task完成再申请Stage封版。当前没有生产实现或运行验证，不能直接封版/提交。

## 7. 审查与验证：可以信任什么

### 已完成

- [Spec审查](verify/spec-review.md)：原reviewer首轮1major/5minor全部修订，v2复审agree，0未决。
- [任务契约审查](verify/task-contract-review.md)：复用同一Stage009SpecReviewer；首轮agree并发现1minor，执行手册错误地写了不存在的ErrCanceled/ErrDeadlineExceeded alias。已改真实ErrGRPCCanceled/ErrGRPCDeadlineExceeded基础值、明确禁止外推；复审findings/remaining_questions均空。
- [本轮任务文档/IDL检查](verify/task-contract-doc-check.md)：12Contract/36AC映射/DAG/12镜像有效；21文档181相对links与12父Task anchors有效；四输入SHA与Plan一致。
- Native Spec四源已真实protoc编译；当前完整compat六源也真实protoc31.1编译，35个顶层消息、0Service、无stderr；owned temp源/descriptor已删除。

### 尚未发生

没有生产native proto落库，没有Go module/package创建，没有Rust native服务实现，没有真实generator Go ABI/cargo/go业务构建或integration通过，没有Scheduler/TSO、完整SDK或K8s运行。

这些是接任任务的实际目标；不要引用文档/descriptor通过替代业务证明。源码/body/holder getter/text/default/trivial panic/mock echo不作为永久测试。无注入/冒烟、无生产cfg(test)钩子。

## 8. 需要记住的具体陷阱

- `kubernetes.Client.Kubernetes Interface`是公开可替换字段，不只匿名*Client；未来成功New必须设为自身。
- Compat gogo与native现代生成不同；ID/TTL/camel大小写、oneof与named types要保原ABI，不手改pb.go解决错误。
- Compat Status需要DowngradeInfo DTO；这不是Downgrade功能。Watch.events tag11，Compare.range_end tag64；完整素材已固定，不让worker再猜。
- Prefix all-FF/空prefix sentinel不是literal有限上界；native当前不支持无界请求，必须拒绝，不假装扫全keyspace。
- List续页Count是剩余请求范围3→2→1，不是页长，也不固定第一屏总count；所有包装Revision=H，不取R。
- FutureRevision只对应当前MVCC未来R，不导入后续TSO“本组追水位”的概念。
- NoOp delete-none必须deleted0，不因当前外部模板不产生它就编成1；不增加裸delete/多keyCAS。
- 外部metadata未验证前不是受信peer_id不变量来源；本轮KVContext不带peer_id，不能把恶意请求变成系统panic。
- 生产目录/身份fresh前提仍由操作者保证，不顺手增加非空目录检查/恢复/清理数据逻辑。
- 旧字段没消费者后才删，没有“注册两个协议临时fallback”的批准。

## 9. 实际工作区与工具备注

当前Rust代码仍旧etcd wire；`client/`尚不存在；早前讨论的`../kubernetes/_kubemeta_client`路径不可读，不以其为新任务来源。全部必要源码事实已写成知识包，不要求重建它。

Rust-analyzer可用；主模型已查询CommandMeta/PeerError/RegionMeta refs并把caller列入手册/011权限。初次CommandMeta查询曾LSP content-modified，随后成功，不是用户workspace代码异常，不需要防写者诊断。未来编辑按正常工具政策定位。

本轮没改无关用户代码，也没跑Git状态或写者锁。保留用户工作区变更，不回退已有proto/build或其他改动；若代码在接任时与手册不符，主模型负责判定、不要执行者重设计。

历史Stage006存在但INDEX缺行，是原先暂缓的导航缺口，当前未修复；不要宣称全部历史索引完整。本轮只确保009镜像/链接，是否处理历史缺口另按用户范围。

## 10. 接任模型的第一项明确行动

读Spec/API→Plan/Todo→知识包→TASK-001完整Contract，记录接任会话的执行授权/批准状态；在满足门禁后只激活TASK-001一个写任务。把已成文知识原样传给worker，结束时收具体V1/V2证据，逐条验收后才进入TASK-002。不要重新开启K8s/etcd调研、重新询问关闭的设计、并行改代码或把十二DRAFT批量READY。
