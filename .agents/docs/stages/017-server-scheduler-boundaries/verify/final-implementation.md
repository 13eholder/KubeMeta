# 实现综合验收与工作包审查

**日期**：2026-10-23
**当前结论**：全部实现、代码侧综合验证及活文档完成；三包分别由全新ReviewG1/ReviewG2/ReviewG3明确AGREE，无阻断。13契约COMPLETED、39项AC验收；用户于2026-10-23授权封版，本次仅封版与分批提交，未运行任何新校验。

## 输入、分工与范围

执行Spec R2、ADR-062～065及Plan/Todo R4。主模型写全部文档与治理，CodeContracts负责G1，RuntimeLifecycle负责G2并接管013修复，RecoveryIntegration负责G3。用户已授权执行并取消重复hash/额外写者核查；本报告不计算hash。

原12任务36项AC保留，真实N3关闭/重绑失败新增TASK-013及3项修复AC，总计13契约/39项AC。旧终态契约证据保留，013承接缺陷而不覆盖008历史验收；最终审查以当前代码为准。

## 成功标准与实际证明

| 标准 | 当前实现/行为 | 本轮主要证据 |
|---|---|---|
| A01 领域/codec唯一owner | ExecutionError、KV/控制面/心跳/TSO纯转换归command，service只取真实上下文并派发 | 最终command过滤器15项通过，artifact://440；G1审查与LSP消费者核对 |
| A02 领域拒绝 | proto独立变体16，Rust保留类型，Go读不重试、写保守Unknown，诊断不分类 | 真实gRPC形状拒绝用例及Rust/Go分类解码；最终Go compat重新运行通过 |
| A03 中立端口 | Node不持具体Client或长期revision sender，PeerExecution只持标准sender，Client不持Node | Node/Peer字段与实际调用链、LSP引用及最终构建 |
| A04 心跳/ACK门禁 | 完整Pending/Active、身份代际、流代际/ACK与最新readiness核对；普通进度不续期限或提前结束退避 | 最终心跳11项通过，artifact://444；真实N1/N3、代际与监听门禁场景 |
| A05 revision生命周期 | 独立有界mpsc/oneshot，原期限覆盖排队/交换，取消丢流，关闭结清reply | revision6项（442）、写批次3项（446）、真实Peek stop用例（315）、并发写（133） |
| A06 启动/停止 | 入口shutdown监督、资源owner、begin_stop与stop分离，Client/reply→Raft/TaskSet→client transport完成→peer最后关闭 | 启动取消/预完成/真实错误各1过（452/453/454），TaskSet/peer证明及013连接收束 |
| A07 公开恢复 | N1固定/首次port0与N3同配置同目录恢复保持身份、实际地址和业务数据，后续revision单调 | N1两项（433）、N3保留旧client恢复（469）、真实CLI完整读写/重启；F直接检查限下层416并与公开调用链合证 |
| A08 冲突不覆盖 | Allocated/Bound先核对cluster/完整映射，损坏/版本/地址/占用拒绝，不自动补身份 | 身份4项（448）、恢复/冲突6项（431）、AlreadyBootstrapped3项（408）、join5项（410） |
| A09 依赖清理 | server生产树无独立scheduler服务crate，bootstrap不引server，旧类型/流/广告工具无残留 | cargo tree normal、标准SocketAddrV4切换与删除前LSP核对；最终build457 |
| A10 消费与证据 | 受影响调用者/fixtures迁移；旧Proxy注入支撑删除；活文档同步，最终新reviewer检查全部保证 | 各契约Required Evidence、本文CLI/测试记录和文档检查；ReviewG3最终AGREE，无阻断 |

## 最终代码状态的验证

以下均为本次实施的实际命令/场景，未用以往会话通过记录代替。多个filter可能覆盖同一测试，不能把表中数字简单相加当独立用例总数。

| 命令或filter | 实际结果 | 输出 |
|---|---|---|
| cargo build --locked -p server --bin server -p scheduler --bin scheduler | 成功 | artifact://457 |
| cargo tree -p server --edges normal --depth 1 | 无独立scheduler生产边；dev harness仍正常使用 | RecoveryIntegration本轮工具记录 |
| cargo test --locked -p server --lib command:: | 15 passed | artifact://440 |
| cargo test --locked -p server --lib test_revision_ | 6 passed | artifact://442 |
| cargo test --locked -p server --lib test_heartbeat_ | 11 passed | artifact://444 |
| cargo test --locked -p server --lib test_write_batch_ | 3 passed | artifact://446 |
| cargo test --locked -p server --lib test_identity_ | 4 passed | artifact://448 |
| test_start_cancel_keeps_created_groups_for_stop | 1 passed | artifact://452 |
| test_precompleted_shutdown_has_no_scheduler_side_effects | 1 passed | artifact://453 |
| test_scheduler_failure_returns_typed_run_error | 1 passed，保持已建立client并验证退出/原址复用 | artifact://454 |
| cargo test --locked -p server --test server test_server_restart_identity_ -- --nocapture | 2 passed，固定/首次port0 | artifact://433 |
| cargo test --locked -p server --lib test_server_restart_identity_n3 -- --nocapture | 1 passed，旧client保持 | artifact://469 |
| cargo test --locked -p server --lib test_restart_address_ -- --nocapture | 6 passed | artifact://431 |
| test_start_dynamic_peer_port | 1 passed | artifact://429 |
| test_already_bootstrapped_ / test_join_ | 3 passed / 5 passed | artifact://408、410 |
| test_restart_with_persistent_state_joins_and_restores_the_watermark | 1 passed，仅其下层Node/存储范围 | artifact://416 |
| client/go：go test -count=1 ./internal/compat -run 'TestErrorDecision(Classify\|Map)\|TestDecode(Range\|Cas)Response' | 通过，实际四个顶层测试 | RecoveryIntegration本轮工具记录 |

曾出现artifact://312末组0 tests，不计通过；新增真实test_stop_settles_revision后精确filter为1 passed（315）。失败/零匹配没有被删断言或改文案掩盖。

## 真实CLI进程路径

运行构建后的独立scheduler/server二进制，临时Go驱动使用本项目生成的真实gRPC client；不是mock、代理丢响应或生产测试钩子。

1. 首次启动，Create得到revision 2，Get读回v1。
2. 保持旧Go client对象，正常SIGINT停止Server，等待退出；Scheduler继续运行。
3. 原配置、原data/snap目录重启，client地址仍为127.0.0.1:37087，peer地址仍为127.0.0.1:43823；cluster、Store 1、Region 2、Peer 3、epoch及完整成员映射保持，Scheduler状态JSON前后相同。
4. 旧client读回v1/mod revision 2；Update得到revision 3，再读回v2。
5. 两次Server、Scheduler与Go driver均正常退出，退出码0；临时配置/数据/Go驱动均清理，无.tmp-stage012-*或stage012_driver_tmp.go残留。

具体端口/ID是本次观察，不是配置默认值或固定协议身份。公开API不暴露F，CLI与公开恢复用例检查历史值/mod revision/单调revision；F的直接检查由同一恢复链使用的下层真实用例与源码调用链共同支撑，不把Range响应头当作直接F观察。

## AC与契约索引

| Task | 有效AC | 实施/证据 | 审查关系 |
|---|---|---|---|
| [001](../task-contract/TASK-001.md) | AC-01～03 | 活文档/实施门禁通过 | 主模型文档验收 |
| [002](../task-contract/TASK-002.md) | AC-01～03 | 协议及Rust/Go消费通过 | ReviewG1 AGREE |
| [003](../task-contract/TASK-003.md) | AC-01～03 | 执行错误/KV codec迁移通过 | ReviewG1 AGREE |
| [004](../task-contract/TASK-004.md) | AC-01～03 | 控制面模型/codec/unary期限通过 | ReviewG1 AGREE |
| [005](../task-contract/TASK-005.md) | AC-01～03 | 写批次取消与真实并发通过 | ReviewG1 AGREE |
| [006](../task-contract/TASK-006.md) | AC-01～03 | revision端口/取消/关闭通过 | ReviewG2 AGREE |
| [007](../task-contract/TASK-007.md) | AC-01～03 | 心跳/门禁/退避竞争通过 | ReviewG2 AGREE |
| [008](../task-contract/TASK-008.md) | AC-01～03 | 启动/统一停止通过；后续013修复保留原证据 | ReviewG2 AGREE；最终检查含013 |
| [009](../task-contract/TASK-009.md) | AC-01～03 | 身份格式/真实文件I/O通过 | ReviewG2 AGREE |
| [010](../task-contract/TASK-010.md) | AC-01～03 | 公开恢复/冲突矩阵通过 | ReviewG3 AGREE |
| [011](../task-contract/TASK-011.md) | AC-01～03 | 标准地址/依赖与旧Proxy清理通过 | ReviewG3 AGREE |
| [012](../task-contract/TASK-012.md) | AC-01～03 | 综合验证/文档/最终审查全部通过，已COMPLETED | ReviewG3 AGREE |
| [013](../task-contract/TASK-013.md) | AC-01～03 | 真实N3失败381→修复392，最终469；连接/原址复用与错误路径通过 | ReviewG3整链AGREE |

## 审查记录

- ReviewG1：全新reviewer，技术AGREE；两处新增测试注释删除、既有allow证据措辞修正后，定点复核无开放项。
- ReviewG2：另一名新reviewer，AGREE；撤回修改迁移原注释的建议，修正Proxy注入不被允许的规则表述；G2证据未消费注入路径，G3已删除其受影响残留。
- ReviewG3：第三名全新reviewer，完整审查最终状态全部受影响生产/测试/生成物/调用方与文档；核对010两状态恢复、013资源/原地址修复及G1/G2全部保证，明确AGREE、无阻断，允许回写012/AC-03。未重复构建/测试/hash。
- 非阻断说明：013实际复用真实N3及typed错误持连接用例覆盖关闭合同，未新增同义test_shutdown_closes_client_connections，行为与证据对应；多Region失败计数建议属于当前单Region受信拓扑之外，本轮不扩功能。迁移原注释保持，不改旧类型字样。

## 限度

实施阶段未运行故障注入、模拟、冒烟或掉电/kill实验，不宣称全量workspace测试通过。OpenRaft构造失败未返回句柄时库内tick只有已批准的上游取消保证（ADR-065）；项目直接拥有资源仍实际收尾。SO_REUSEADDR与真实占用/恢复行为仅在当前Linux验证，未声称跨平台实测。构建存在既有unused-import及heartbeat_snapshot警告，未新增抑制属性。用户已授权封版，本次未重跑上述验证，也未运行其他校验。
