# ADR-065：OpenRaft构造失败的任务所有权边界

## 状态

已接受（2026-10-22，用户明确选择保留固定依赖并明确库边界）。R1。

## 上下文

OpenRaft 0.9.25先spawn tick，再读取初始存储；读取失败时尚未返回Raft，局部TickHandle的Drop只发送取消，公共API不向调用方提供失败路径的tick JoinHandle。该固定版本事实已在[领域记录K11](../../../../domain/openraft.md)核实。即使外层等待Raft::new返回，也无法证明此时库内tick已退出。

原S5要求启动工作保留owner和真实完成凭证；若将它解释为调用方能join上述失败路径库内任务，就超出固定依赖实际能力。执行者已在实现前报告，主模型向用户提出保留依赖并明确边界、或扩展修改OpenRaft两种方案；用户选择前者。

## 决定

保留固定OpenRaft版本及既有feature。S5的项目资源义务覆盖Server/Node/Client直接拥有的任务、阻塞工作、已创建Peer和成功返回的Raft资源：保留真实owner，等待构造/阻塞工作实际返回，成功资源纳入停止流程，不能丢future或abort冒充完成。

Raft::new初始读取失败而未返回句柄时，库内tick只有上游Drop取消保证；项目传播真实启动错误，明确记录该路径未取得tick join凭证。既有K10中库内worker公开能力边界同样保持。成功返回的Raft仍显式shutdown，项目自己的TaskSet、driver及已持资源仍按既定顺序终结，不能借此免除项目关闭义务。

## 影响与验证

[Spec S5](../../spec/server-scheduler-boundaries.md)修订为R2，只澄清上述库边界；I1～I8签名、消息、正常关闭顺序及任务AC正文不变。活动生命周期契约引用本决定。G2/G3 reviewer须核对没有把库取消写成已join，也没有将例外扩大到项目driver、Peer创建future、阻塞I/O或TaskSet。

通过真实启动/协作关闭、标准channel取消及资源来源审阅取得项目侧证据；当前阶段不注入存储失败或kill，不伪造构造失败tick已退出的运行结论。
