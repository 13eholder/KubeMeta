# 实施门禁与工作包审查

**日期**：2026-10-22

## 授权与输入

用户已明确授权执行直到实现、验证和三包审查完成。文档由主模型执行，代码/生成物/测试/调试及真实运行验证由task sub agent执行。G1、G2、G3串行，每包完成验证后新建不同reviewer，修正后由本包reviewer复审，通过才放行后包。封版仍由用户决定。

用户要求停止多余hash检查；实施采用Spec/ADR R1、Plan/Todo R4及当前任务AC编号和真实前置接口核验。契约中保留的SHA256仅标识此前文档审查基线，不对AC勾选、证据和状态回写重新计算、重钉或逐轮检查。输入有实质语义冲突时停止解决，正常证据/状态回写不使后续契约反复失效。工作区只有主模型及其委派agent，按明确写集管理，不引入额外写者核查。

## TASK-001

- C1：已同步module-boundaries、overview、request-flow、api-subset、invariants和error-handling。新owner是已裁定实施目标，文档明确代码迁移中，不冒充实现已完成；invariants只改变中立端口注入机制，发号、结果确定性与读屏障语义保持。
- C2：正式输入为Spec/ADR R1与Plan/Todo R4，任务和36 AC保持；主模型写`.agents/docs/`，代码agent只写当时READY Contract列出的代码/生成物/测试。G1先授权002，003/004/005按实际验收向同一owner续发。
- V1/V3：本轮相对链接、代码块和Stage/Contract状态镜像检查在开始代码前执行；不运行构建或业务验证冒充文档任务验收。
- V2/V4：概念/依赖核对：command持领域与纯codec，Client持全部通信，Node/Peer只消费中立channel；Server唯一监督启动停止；身份I/O与恢复按ADR-064。无新增接口设计，技术输入保持冻结目标。
- 本任务不改生产代码，不修改历史Stage。

## 工作包进度

| 包 | 实施与验证 | 新reviewer | 审查结论 | 后包放行 |
|---|---|---|---|---|
| G1 | 002～005全部验收，机械收尾完成 | ReviewG1（全新） | AGREE；F-1/F-2复核关闭，无开放项 | 放行G2 |
| G2 | 009及WP-A分别验收，退避竞争回归通过 | ReviewG2（全新） | AGREE；规则表述澄清，无阻断 | 放行G3 |
| G3 | 010/011/012及013全部验收，CLI与综合验证完成 | ReviewG3（全新） | AGREE，无阻断 | 实现交付完成，待用户封版 |

后续按真实命令和场景结果补充逐任务AC、发现、修复及审查结论；最终综合证据写入final-implementation.md。

## G1：TASK-002验收

CodeContracts完成编号16领域拒绝、Rust编码、Go typed分类/映射及原有测试迁移。主模型阅读实际错误分支/proto和真实gRPC断言后验收三AC，Go解码器生产实现复用，不额外改写。

- Rust test_range_unrepresentable：1 passed/192 filtered，artifact://65。
- Go四个顶层匹配测试与新增读写/解码子测试通过，artifact://58。
- generate.sh、cargo build --locked -p server成功；test_server_shape_rejections真实gRPC为1 passed/10 filtered，业务拒绝传输OK且无成功payload。
- Rust LSP引用查询无结果，不能将空结果当引用穷尽；以实际调用点搜索、编译及测试补证，纳入R-G1静态审查。
- 写集偏离：编辑前补齐server/tests/server.rs::test_server_shape_rejections跨资源断言，未扩大生产或无关用例权限。

002完成，003已READY并续发原G1 owner；G1整体及reviewer尚未通过，G2不放行。

## G1：TASK-003验收

ExecutionError/OutcomeUnknownCause真实迁入command，KV请求/错误/结果codec统一归command。service只提供真实上下文与Node派发，旧PeerError/peer_error及旧convert文件删除，无alias/shim。主模型阅读新error/codec及service消费实现后验收。

`cargo test --locked -p server --lib command::`为10 passed/179 filtered（artifact://81）；真实test_kv_create_update_delete与test_follower_rpc_validation_precedes_not_leader各1 passed/188 filtered。迁移前LSP为artifact://75，迁移后引用覆盖执行消费者；属性/注释收尾无行为变化，不重复测试，下一004检查点覆盖编译。

补齐context.rs::test_region_mismatch既有消费者最小写集，接口/行为未扩。003三AC完成，004核验READY后续发同一G1 owner；G1包审查及G2放行仍未发生。

## G1：TASK-004/005验收

004：command领域模型及控制面/心跳/TSO codec齐全；Client发现固定cluster，unary消费原绝对期限；Peer直接生产完整领域心跳，无Server镜像转换。13 codec测试（artifact://94）、真实Scheduler链路（96）、心跳（98）、发现重试（104）、Node心跳快照2项（101）及真实Peer心跳1项（106）通过。主模型阅读实际模型、Client发现/错误及TSO结果后验收。LSP确认context旧helper仅剩声明后删除，由005编译覆盖。

005：写批次取消局部关联，正常完成/无关排队不会中断当前取号；纯状态3项通过（artifact://136），真实并发写1项通过（artifact://133）。RevisionReject至多3次替换、原deadline、permit与close门禁保持。主模型核对寿命关联和实际输出后验收。

G1的002～005三AC各自完成。CodeContracts停止修改，下一步新建R-G1独立审查；G2尚未放行。

## R-G1首轮审查

全新reviewer `ReviewG1`独立阅读G1实际代码/生成物/消费者/测试与运行证据，明确AGREE，无正确性阻断。其未重复运行构建或测试，也未计算hash。逐项核验领域拒绝、codec归属、unary期限及批次取消竞争路径，确认G2未来工作未混入本包。

两项收尾：F-1发现两个新增测试注释，交原CodeContracts仅删两行，断言不变；F-2由主模型修正004证据为“未新增抑制属性，沿用command既有allow”，不声称整个模块无dead_code抑制。两项均无行为变化，不重复测试；等代码owner回报后由本reviewer确认收尾，再放行G2。

## R-G1复核与G2放行

ReviewG1定点核对两个新增注释已删除、断言未变，004证据措辞已准确反映既有allow。最终明确“G1维持AGREE，无开放阻断项与非阻断遗留，G2放行”。未重跑构建/测试/hash。

主模型据此核验009 READY；004/005真实前置已满足，WP-A三份共同READY。新的RuntimeLifecycle task先执行009并取得真实I/O/格式证据，再续发006～008共同实现。三份尚未实施，不提前COMPLETED。

## G2：TASK-009验收

RuntimeLifecycle实现固定I8格式与Allocated/Bound身份记录、只读load及同步持久化。主模型阅读identity.rs确认正式文件完整解码、临时文件写→sync文件→rename→sync目录及新目录项同步，I/O路径与source保真。同步函数返回覆盖真实完成，后续装配调用须保留该完成凭证。

`cargo test --locked -p server --lib test_identity_`最终4 passed/187 filtered（artifact://245）。格式/版本/尾随字节、真实重开、缺失目录不创建、临时文件忽略、其他文件保持、损坏正式记录与真实I/O source均覆盖；首次测试目录准备问题修正后重验。无掉电/kill证据，不声称crash测试通过。

009三AC完成，现向同一G2 owner续发WP-A三份共同READY，按006→007→008编辑，联合验证后分别验收。

## G2：WP-A联合验收

RuntimeLifecycle按006→007→008完成中立revision端口、完整领域watch、Client通信driver及Server统一启动/停止。主模型阅读实际TSO worker、Node字段/资源所有权、Server无await监听门禁及统一停止，三契约各三AC在008终点分别验收。

- revision filter 6项通过（artifact://312）；首次stop_settles_revision零匹配不计通过，新增真实Peek停止用例后精确filter1项通过（315）。
- 心跳最终11项通过（323），代际/监听身份各1项（306/308）；真实N=1/N=3、完整心跳/leader变化（263/265/267）、修复后N=3心跳（320）及真实Scheduler停止/source链（325）通过。
- 启动中取消、预完成shutdown、begin_stop后stop各1项（312）；TaskSet单消费者/归零（310）、peer关闭（283）、公开Server地址/CAS（301）通过；server/scheduler二进制构建成功（304）。其他fixture/真实Raft回归见RuntimeLifecycle返回的281～299。
- 主模型发现普通进度更新提前结束重试退避，以及进入退避前身份变化已被seen的竞争，原owner修正并增加标准watch回归。固定原截止点、及时身份撤销与typed关闭保持。
- 子agent无LSP设备，主模型代理references：Node.start24/new11/observe3、Peer.new11、Client.run3、readiness29、RevisionRequest46、allocate10、peek4，调用者迁移已覆盖；不把设备缺失写成LSP已执行。
- 用户已接受ADR-065与Spec S5 R2，保留OpenRaft失败构造tick仅上游取消的库边界，项目资源仍实际收尾；无掉电/kill或构造失败tick join运行证明。

G2实现及九项WP-A AC完成，原owner停写，现创建新的R-G2审查；G3尚不放行。

## R-G2审查与G3放行

全新的ReviewG2逐项审查006～009实际代码、消费者和测试，明确AGREE，无阻断。核对revision关闭/丢流/原期限，身份watch和ACK/readiness，启动owner与统一stop/join，以及身份同步提交；确认Spec R2/ADR-065边界不扩大到项目自有资源。

主模型澄清后reviewer撤回更改迁移原注释的建议，确认必须原样保留；修正“Proxy丢响应属允许路径”的错误表述，此类注入本阶段禁止，且G2 AC未消费该用例。受影响旧Proxy/文案残留由010/012迁移。跨Region失败计数为当前单Region前提外的观察，本轮不扩功能。

最终ReviewG2再次确认AGREE、无阻断、G3可放行。主模型据此核验010 READY，交新的RecoveryIntegration task执行；011/012仍待实际前置验收。

## G3真实恢复发现与013接管

RecoveryIntegration在已接入身份的真实N3恢复中保留旧KvClient，正常Serving::stop等待Server::run结束，立即Server::bind仍因原client地址AddrInUse失败；精确用例server::tests::test_server_restart_identity_n3，artifact://381。该新失败不重复跑来确认。

当前两个socket helper未配SO_REUSEADDR，且run退出drop(serving)未证明接受连接终结；根因须结合TIME_WAIT与连接owner核实。不能加sleep/重绑重试、换端口或drop旧客户端掩盖。

RecoveryIntegration已明确暂停全部写入/检查，保留010五个文件改动与失败用例。主模型新增TASK-013 READY交原RuntimeLifecycle，仅拥有server.rs停止/socket及指定server单测；不改010身份流程。修复后交回G3继续010，最终R-G3审查包括013。

## TASK-013修复验收与010恢复执行

原生命周期owner复用已有PeerIo/取消registry，没有复制第二套IO。正常/错误退出先关闭client接受连接并驱动tonic，driver及Node/Raft/TaskSet收尾后等待serving JoinHandle，再关peer；完成Handle从Option移走避免二次poll。两socket使用标准SO_REUSEADDR支持Linux原端口立即复用，活监听占用仍拒绝。

原失败381对应N3回归修复后1 passed（392）；真实错误保留连接/source并立即重绑1 passed（394）；占用拒绝1 passed（396）；预完成shutdown/finalizer各1 passed（398）；server/scheduler二进制构建成功（400）。主模型阅读ClientServer/StopOutcome收尾与输出后验收013三AC；无sleep/retry/换端口/drop客户端规避。

固定tonic/Tokio事实由主模型核对并沉淀domain/tonic-server-lifecycle.md，不宣称跨平台/掉电验证。013 owner停写，恢复RecoveryIntegration对010的独占写入；010尚需N1固定/port0及其余恢复矩阵，不能据013单项通过提前完成。

## G3：TASK-010验收

RecoveryIntegration保留013修复，完成两状态身份恢复。主模型阅读prepare_bind、Allocated先持久后注册、Bound先核对完整远端图再同ID注册和持久Bound先于资源，控制面查询均用原deadline。

N1公开Server固定/首次port0恢复2 passed（404），N3旧KvClient保持恢复1 passed（392）；6项地址/身份/cluster/mapping路径（426）、AlreadyBootstrapped3项（408）、join5项（410）、原期限与启动取消各1项（412/414）通过。公开测试核对历史数据、mod revision及后续revision单调；F直接观察限下层真实恢复用例（416），与公开入口复用同一Node/存储恢复调用链合证，不声称公开API直接暴露F。

主模型刷新LSP后prepare_bind/assemble各2引用（声明+唯一Server生产调用），未遗漏接口消费者。010三AC验收，011核验READY并续发同一G3 owner；旧无调用Proxy支撑在011写集内清理。

## G3：TASK-011验收与最终综合验证

生产Cargo依赖无独立Scheduler服务crate，标准SocketAddrV4替代旧CanonicalAddress与server广告工具，bootstrap不再反向引用server。无消费者Proxy/State/丢响应方法删除；原真实Scheduler harness仍作dev依赖使用。

动态peer端口1过（429）、恢复/冲突6过（431）、公开N1固定/port0恢复2过（433）、server二进制build成功（435）。主模型阅读实际Cargo分组/标准地址入口及之前LSP引用清单后验收011三AC。旧N3通过证据392保持，不无谓重跑。

002～011及013全部前置已验收，012 READY；原G3 owner执行允许的测试/真实进程/RPC综合验证及C3消费者收尾，主模型并行完成活文档/最终证据，第三名新R-G3审查前不将012完成。

## R-G3最终整链审查与交付

第三名全新ReviewG3审核最终状态的全部受影响代码、生成物、消费者/测试与文档，独立复核G1/G2保证未回退，重点核对公开身份恢复、013连接资源终结、SO_REUSEADDR实际行为、错误来源/primary+cleanup与panic、依赖/旧出口清理。最终明确AGREE，无阻断，012/AC-03可回写。

非阻断符号说明：013使用已有真实N3/typed错误持连接回归证明关闭合同，没有新增同义test_shutdown_closes_client_connections；对应行为均已证明。多Region失败计数建议为当前受信单Region范围外，保留当前语义，不新增功能。

主模型据实际综合验证、活文档与最终审查结论验收012，所有13契约COMPLETED、39项AC完成。最终仅做文档终态/链接/映射检查，不计算hash或重复业务验证；实现交付完成，Stage封版待用户确认。
