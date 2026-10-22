# 本轮任务与验收条件

**修订号**：R4
**状态**：原36项AC及013修复3项共39项全部完成，三包分别由新reviewer明确AGREE；用户于2026-10-23授权封版，本次仅封版与分批提交，不运行校验。

Spec定义行为，ADR定义决定；本文件只定义任务结果/依赖/AC，精确编辑边界在任务1一致后派生Contract。TASK编号承接调查报告；TASK-001中的Stage/ADR/Spec创建由本次文档工作完成，其剩余实现责任为活文档机制同步和执行门禁，不能递归要求实现者重新创建当前Stage。

执行分工以[Plan的工作包与门禁](plan.md)为准：主模型执行001及012的C1/C2、全部文档/治理；G1=002～005、G2=009与006～008、G3=010/011及012的C3和代码侧验证。普通包内逐任务验收再续发，WP-A保留共同READY与整链后分别验收。每包完成验证后分别新建R-G1/R-G2/R-G3 reviewer，通过后才启动下一包；012待综合验证、文档检查及R-G3最终整链审查通过才完成。

## TASK-001：同步边界正本与实施门禁

依赖：无。对应Spec：S1/S7、I1～I8；ADR-062～064。

- [x] AC-01：module-boundaries/overview/request-flow/api-subset同步新owner；invariants只修订取号注入机制措辞，正确性语义不变。
- [x] AC-02：已一致Spec中的command、Client、Node生命周期与身份出口作为实际实现输入，来源版本可定位。
- [x] AC-03：编码前所有委派契约经过门禁，已满足的依赖、写集、验证映射可检查；不将DRAFT下发实现。

验证：本轮文档检查及架构审阅，实施证据独立记录。

## TASK-002：恢复领域拒绝协议

依赖：TASK-001。对应Spec：S1/I1；ADR-062/D3。

- [x] AC-01：UnrepresentableRange独立变体16，结构错误仍InvalidRequest。
- [x] AC-02：Go按类型分类读不重试、写不相容保守未知，不靠文本；Rust结果合同相同。
- [x] AC-03：生成物经既有生成器，失败无execution/result且gRPC OK。

验证：proto生成、Rust range行为、Go compat分类/解码，见后续Contract。

## TASK-003：迁移执行错误及KV转换

依赖：TASK-002。对应Spec：S1/I1；ADR-062/D1～D2。

- [x] AC-01：ExecutionError真实定义于command，旧PeerError别名/旧转换出口删除，无command反向依赖。
- [x] AC-02：验证顺序、CAS四分支、Range结果、真实范围及未知写确定性保持。
- [x] AC-03：纯codec与真实RPC行为分别验证，不用wiring/文本断言。

验证：command codec测试与真实Kv调用。

## TASK-004：统一控制面模型与codec

依赖：TASK-003。对应Spec：I2～I4；ADR-062/D1。

- [x] AC-01：控制面、心跳、TSO转换完整覆盖Spec I2～I4，结果对应请求并校验。
- [x] AC-02：decoder不返回scheduler::Error，Client包装typed错误；无command反向依赖。
- [x] AC-03：Peer直接生产单一领域心跳，F/index/成员真实且不扩展RPC能力。

验证：codec边界/响应校验与真实Scheduler调用。

## TASK-005：修正写批次取消范围

依赖：TASK-003。对应Spec：S4；ADR-063/D4。

- [x] AC-01：正常旧批完成、无关排队取消不取消本批取号。
- [x] AC-02：当前成员取消/过期可剔除，最后成员退出结束等待。
- [x] AC-03：RevisionReject重入、原deadline、permit和close门禁保持。

验证：批次状态转换和真实并发写。

## TASK-006：切换revision请求响应端口

依赖：TASK-004、TASK-005实际验收；TASK-006～008共同作为WP-A授权。包内006→007→008为编辑顺序，三份在008整链检查点后分别验收，不要求先单独完成006。对应Spec：S4/I4/I6～I7；ADR-063/D4。

- [x] AC-01：Node/Peer无具体scheduler依赖，Node只在start调用帧透传sender，全部fixture迁移。
- [x] AC-02：排队/重试/reply共享原deadline，取消未完成交换丢流，无迟到串配。
- [x] AC-03：receiver关闭结清所有reply，不阻塞于心跳，不重放未知业务写。

验证：真实TSO与标准channel取消/期限/关闭，保留语义测试；在TASK-008结束的WP-A联合检查点证明，不能先将006单独标COMPLETED。

## TASK-007：切换心跳生产消费与门禁

依赖：WP-A共同外部前置TASK-004、TASK-005实际验收；包内消费006的编辑结果与冻结接口，不要求006先COMPLETED。对应Spec：S3/I3/I5～I7；ADR-063/D1～D3。

- [x] AC-01：Node只发布领域watch，Client不持Node；Pending/Active区分，本地健康独立网络。
- [x] AC-02：失势取消旧流，普通进度不重置期限；旧ACK/发送成功/陈旧readiness不开门。
- [x] AC-03：报告周期/失败边界保持；driver由Server在start后监督，输入异常关闭可观察。

验证：代际纯状态与真实N=1/N=3心跳/角色/监听门禁；在TASK-008结束的WP-A联合检查点证明，不能用不完整driver独立验收。

## TASK-008：统一启动监督和退出

依赖：WP-A共同外部前置TASK-004、TASK-005实际验收；包内在006/007编辑后完成集成，不要求其先COMPLETED。对应Spec：S5/I5～I7；ADR-063/D5。

- [x] AC-01：预完成shutdown无新远端副作用；启动中取消保留资源owner并收尾。
- [x] AC-02：普通运行失败返回保真RunError，所有长驻任务stop/join，非预期退出可观察。
- [x] AC-03：begin_stop不导致stop早退，reply结清后数据TaskSet单消费者归零，peer最后关闭，primary/cleanup保留。

验证：真实启动/协作关闭与允许的I/O错误路径，阶段资源审阅；作为WP-A整链检查点，006/007/008各自AC独立回写后一起分别验收。

## TASK-009：实现身份格式和持久化

依赖：TASK-001。对应Spec：S6/I8；ADR-064/D1/D3。

- [x] AC-01：Allocated/Bound保存实际地址，固定版本完整解码，损坏/未知版本拒绝。
- [x] AC-02：文件/目录同步与rename顺序正确，I/O保留来源，失败不发布成功。
- [x] AC-03：真实目录保存/重开及格式测试证明实际边界，无自动迁移或虚称掉电验证。

验证：纯格式边界、真实文件读写重开及同步顺序审阅。

## TASK-010：接入身份恢复完整启动链

依赖：TASK-008、TASK-009。对应Spec：S2/S6/I7～I8；ADR-064/D2～D4。

- [x] AC-01：固定端口/首次port0经公开入口同配置同目录重启，身份/实际地址/数据/F保持。
- [x] AC-02：两状态cluster核验、同ID同地址幂等注册，冲突/端口占用失败无覆盖。
- [x] AC-03：拓扑查询原deadline不续期，AlreadyBootstrapped严格采纳，Allocated/Bound明确分流。

验证：N=1/N=3公开Server恢复、真实bind冲突、纯格式拒绝。

## TASK-011：清理反向依赖

依赖：TASK-010。对应Spec：S7/I5/I7；ADR-063/D6。

- [x] AC-01：cargo tree生产边无独立scheduler crate，仅测试保留服务harness。
- [x] AC-02：IPv4/动态首次端口与恢复原端口、双bind先于远端副作用保持。
- [x] AC-03：bootstrap无server导入、旧网络/转换出口无残留、无alias/shim。

验证：依赖图/LSP与真实动态地址启动。

## TASK-012：综合验收与文档回沉淀

依赖：TASK-002～011及新增013全部完成。对应Spec：A01～A10/V1；ADR-062～065。

- [x] AC-01：覆盖全部Spec成功标准，真实路径/状态测试/依赖审查均有本轮输出，不复用历史通过记录。
- [x] AC-02：旧路径全部移除、fixture/消费者齐全，无范围外重构或兼容脚手架。
- [x] AC-03：活文档与实现及链接索引一致，每个有效Contract完成且证据齐全才可请求封版。

验证：按各Contract及综合验证矩阵执行；Stage不因本次文档审查而封版。

## TASK-013：正常关闭后的连接收束与原端口重绑

依赖：TASK-008；接收TASK-010真实N3恢复暴露的关闭/重绑问题，对应Spec S5/S6及原008/010验收义务。010和最终012验收须等待本修复。Contract：[TASK-013](../task-contract/TASK-013.md)。

- [x] AC-01：保持旧KvClient存活，正常Server关闭后立即同配置同目录恢复，原client/peer地址可重绑，活监听占用仍拒绝。
- [x] AC-02：Server返回覆盖项目client连接/资源终结，不以drop/abort冒充完成，不先等待graceful drain阻塞数据收尾，primary/cleanup保真。
- [x] AC-03：真实N3失败回归及关闭/占用/错误路径均有新证据，无sleep重试、换端口或丢弃客户端规避，保留010既有改动。

验证：Contract V1～V3；原失败artifact://381不重复确认，修复后验证。原36项AC不变，新增3项修复AC纳入最终验收。
