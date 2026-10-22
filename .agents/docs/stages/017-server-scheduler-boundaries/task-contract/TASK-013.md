# Task Contract：TASK-013 正常关闭后的连接收束与原端口重绑

## Status

COMPLETED

修订号：R1。2026-10-23原RuntimeLifecycle完成修复，主模型阅读ClientServer/统一收尾和真实回归输出后验收三AC。013属G3最终审查范围，010 owner可恢复写入。

## Task

- ID：TASK-013
- Source：[父任务](../tasks/todo.md)，TASK-013。
- Result：修复真实N=3正常关闭后保留旧KvClient时原端口AddrInUse，确保Server返回覆盖项目侧连接/资源收束；原008终态证据保留。

## Authority Sources

- 项目规则、[系统不变量](../../../architecture/invariants.md)、[错误约定](../../../conventions/error-handling.md)、[测试边界](../../../conventions/testing.md)。
- [Spec R2](../spec/server-scheduler-boundaries.md) S5/S6与I7，[ADR-063 R1](../docs/adr/ADR-063-client-channels-and-lifecycle.md)、[ADR-064 R1](../docs/adr/ADR-064-store-identity-and-address-recovery.md)、[ADR-065 R1](../docs/adr/ADR-065-openraft-constructor-failure-boundary.md)。
- 前置：008已完成；010已接入身份但未验收，原G3 owner明确停写。实际失败为server::tests::test_server_restart_identity_n3，artifact://381，旧KvClient保持存活、Serving::stop等待run后立即bind返回AddrInUse。
- 输入按上述修订、实际接口及AC核验，不做hash。库内tick例外仅限ADR-065，不能扩大到tonic/项目任务。

## Acceptance Mapping

| Task AC | Change Targets / Postconditions | Verification |
|---|---|---|
| TASK-013/AC-01 | C1/C2 / P1 | V1/V3 |
| TASK-013/AC-02 | C2 / P2 | V2/V3 |
| TASK-013/AC-03 | C1/C2 / P3 | V1/V2/V3 |

## Change Targets

### C1：原地址重绑

- File：`server/src/server.rs`（仅修改bind_client_socket/bind_peer_socket与必要私有socket helper）。
- Type / Structure：现有TcpSocket、BindErrorSource，结构不变。
- Current Behavior：两个bind helper未配置SO_REUSEADDR，建立过连接后的原端口立即重绑出现真实AddrInUse；仍需区分TIME_WAIT与活监听者占用。
- Target Behavior：用平台标准socket能力支持正常停止后原地址立即重绑；活监听者占用仍失败。保持先双bind后远端副作用，错误路径/source不丢失，不添加重试/等待/新端口fallback。
- Interface：C1保持现有签名、IPv4与公开Server API，真实占用拒绝不变。

### C2：client连接与生命周期结束

- File：`server/src/server.rs`（修改Server::run停止段及私有收尾）；`server/src/server/raft.rs`（仅开放既有PeerConnections/PeerIo/CloseConnections到server父模块的pub(super)可见性，PeerIo::new同级，新增CloseConnections::new构造出口）；`server/tests/unit/server.rs`（仅连接保持/关闭/立即重绑真实回归，含现有test_server_restart_identity_n3；拟新增test_shutdown_closes_client_connections）。
- Type / Structure / Function：Server::run、ExitEvent/RunFailure/StopOutcome；既有IO取消机制复用于client，不复制第二套registry/wrapper。Peer RPC/PeerServer行为不变。
- Current Behavior：退出时drop(serving)，尚无证据证明已接受client连接与KvStore/Node引用随run返回结束；真实N3持旧客户端时恢复失败。
- Target Behavior：停止接纳，驱动并等待已接受client连接终结与项目资源释放，不能先无限等graceful drain阻塞revision/Raft/TaskSet收尾；正常停止、通信失败及已结束client服务分支均正确，保留primary/cleanup与panic传播。
- Interface：C2不改配置、通道消息或公开run/bind签名，不覆盖010已完成身份接线。具体内部组织由执行者决定。

## Preconditions

- 失败已真实观察，不再为了确认重复运行旧失败；按新回归验证修复。
- 仅本owner写上述文件；RecoveryIntegration已停写，无需额外写者/hash核查。

## Postconditions

- P1：C1/C2使正常关闭后不丢旧KvClient也可立即同配置同目录重启，client/peer原地址保持，真实占用仍失败。
- P2：C2保证项目侧连接/资源实际终结，不drop/abort冒充关闭，不先等client drain造成关停死锁，primary/cleanup保真。
- P3：C1/C2通过真实N3失败回归及连接/错误路径验证，不使用sleep重试或丢客户端掩盖；010改动完整保留。

## Owns

- 当前server停止/原socket复用修复及指定回归；任务归G3综合修复，代码交原生命周期owner。

## Does Not Own

- 不改bootstrap身份/拓扑、Peer/Node/Raft/TSO算法，不改Scheduler或依赖，不写任何Markdown/治理状态。

## Invariants

- S5关闭admission、结清revision、Raft/TaskSet收尾和peer最后关闭义务保持；S6复用原实际地址与membership，未知写不重放。
- ADR-065库例外不适用于本次client连接收束。

## Interfaces

- bind_client_socket/bind_peer_socket、Server::bind/run和六个crate根导出不变；变化限私有实现。
- 消费者：生产Server::run/bind及unit/server.rs真实Serving fixture；010身份记录与bootstrap接口只读保留。
- 仅增加server内部可见性与`CloseConnections::new(Arc<Mutex<PeerConnections>>)->Self`，供Server::run复用现有IO取消；不新增顶层/外部API。主模型LSP已核对PeerConnections6、PeerIo15、CloseConnections4处引用，均在既有server/raft.rs。

## Allowed

- 只改C1/C2路径/符号，允许必要私有helper，完成报告列清单。读取server/scheduler全源码/测试、proto及tonic/Tokio固定依赖源码以定位根因。
- 代码完成后统一执行V1～V3和本次格式检查；LSP不可用由主模型代理，不虚称查询成功。

## Ask First

- 必须改其他文件、依赖或冻结语义时停止并报告精确最小扩权。

## Forbidden

- 不写Markdown，不计算hash，不新增注释/依赖/兼容shim/mock/注入/模拟/冒烟/测试hook，不添加sleep、重绑重试、端口fallback、主动drop旧客户端来绕过失败，不吞错误。

## Verification

- V1：`cargo test --locked -p server --lib test_server_restart_identity_n3 -- --nocapture`，保留旧KvClient，正常停止后立即bind/run恢复，原身份/地址/数据不变。
- V2：新增/现有真实关闭连接与typed错误收尾用例、预完成shutdown用例，确认不重复poll已完成serving future、不阻塞数据收尾；给出实际filter及非零匹配数。
- V3：LSP引用/边界与错误来源审阅、活监听占用真实拒绝；必要使用固定tonic/Tokio源码证明future/连接终结，不以平台假设冒充观察。

## Required Evidence

- 原失败：artifact://381。修复后N3旧KvClient保持且原地址立即恢复1 passed（392），真实Scheduler关闭持连接/source/立即重绑1 passed（394），client/peer活监听占用拒绝1 passed（396），预完成shutdown/finalizer各1 passed（398）；二进制构建成功（400）。
- 修改：server.rs的ClientServer、client_exit与统一收尾、两个socket helper；unit/server.rs真实回归；获批server/raft.rs仅开放内部可见性并新增CloseConnections::new。
- 根因与边界：原helper未启用标准SO_REUSEADDR，且drop serving future不等待独立连接任务。现复用既有PeerIo取消，等待tonic serving JoinHandle及其watcher资源完成，Node/Raft/TaskSet先收尾，peer最后关闭；已消费JoinHandle不重复await，primary/cleanup保留。
- 主模型LSP核对复用前registry/IO/guard引用6/15/4处，阅读真实关闭顺序，固定tonic0.14.6与Tokio1.53.1源码事实沉淀domain/tonic-server-lifecycle.md。无新依赖/注释、sleep/retry/fallback或丢客户端规避。
- Contract deviation：按批准最小扩权复用server/raft.rs现有IO；无产品/API偏离。仅Linux真实活监听/重绑已验证，不声称跨平台或掉电/kill保证。010五文件身份改动完整保留，原owner已停写交回G3。

## Stop Conditions

- 越界、冻结语义/不变量冲突、无法真实证明终结或必须增加禁止机制时停止上报；保留010现有改动，不回滚用户或其他agent工作。
