# ADR-071：分阶段启动、当前错误重试与统一生命周期监督

## 状态

已接受，R4（2026-10-31）；两条 reviewer 明确 AGREE R4。只保留现有首次成形、自然恢复和有界失败；实现及本轮行为验收完成，两条 reviewer 对最新代码明确 AGREE 实施 R4。

## 日期

2026-10-31

## 上下文

用户明确系统尚未运行，无需历史兼容或历史请求拒绝；启动与提供服务不是原子的，阶段间正常错误由客户端重试。设计只应解决当前装配与当前模型自己的重启，不能为假想历史、未来规模或任意故障点扩展协调机制。

依据为[系统不变量](../../../../architecture/invariants.md)、[ADR-070](ADR-070-persistent-identity-runtime-address.md) 和 [Spec](../../spec/startup-identity.md)。

## 决定

### D1：启动分阶段可见

bind、运行登记、peer listen、Peer stage、成员成形及业务开放按本地顺序推进，不增加跨 Store 原子开门或零错误屏障。连接不可用、目标尚未 stage/ready、选主和发现暂不可用，沿当前错误出口返回。

Raft 调用由 OpenRaft 按原预算重试；业务读和确定未生效写由当前 Go Client 处理。已发送未知写不自动重放。当前 cluster/Region/peer/epoch、范围、admission 与读屏障门禁仍有效，它们不是历史请求过滤。

### D2：只按当前记录补齐

双 socket 按本次配置先 bind；run 打开既有 SharedStorage，一次取得当前身份/Region/Raft 痕迹。无身份且无业务状态才分配身份；身份提交后登记，完整 Region 提交后建组；已有记录复用，不反复探测目录。

删除独立身份文件装配与重复启动计划。NodeStorage.start 直接枚举 StoreMeta.regions，具体首次成形或恢复由真实 Raft 初始化事实决定，不由描述条数冒充。

### D3：地址 driver 先于组启动

元数据和 NodeStorage 装配后，Server 先运行受监督 Client driver，再启动 peer listener 和各组。地址查询及 Pending 登记不等待 Active/readiness；Node.start 像透传 revision 端口一样透传地址端口给 create_raft，现有 NetworkFactory 拥有所需缓存。

复制入站先于 stage 到达可以正常失败；不原子化 listener、Router 与 Raft。Node 保持已有先构造/stage 本地集合、再逐组 start/register 的资源归属。

### D4：复用首次成形，恢复不重新初始化

- Raft pristine 且角色允许 bootstrap：沿现有 singleton initialize、learner、追平、全 voter 和完整应用门禁进行首次成形。
- 其他路径不再 initialize，由 OpenRaft 恢复快照/日志、选主和复制，再沿现有 start_join 等待完整成员与应用进度。
- 元数据已落盘而 Raft pristine 仍可首次成形；已有 vote/log 不清空、不重新分配身份，也不被当作成员已经完整。
- 未完成成形、vote-only、learner/joint 或无 quorum 状态保留事实；未达到现有门禁时在原期限内等待或失败。

不新增“任意新 leader 自动补 learner/续 joint”的角色驱动修复循环、远程管理 RPC 或持久阶段。首次成形中断的组可能再次等待到期失败；正常重启能力不能被描述为应用目标成员必然自动补完。

### D5：监督与取消沿现有 owner

组启动期间同时监督 driver/peer；保留首个失败，发 stop，等待已固定的 start future 完成资源交接，再统一 finalize_stop。不能 drop/abort 创建 future 后假装资源结束，也不重复消费完成结果。

地址 worker 停止时主动 close receiver、取消在途 unary、结清排队及 reply，不等待 Network sender 自然 drop。保持先收束自有 driver、再停止 Raft 的既有顺序；库内部完成凭证边界不扩大。

### D6：当前失败边界明确

driver 启动后的注册/查询按既有周期和预算恢复；assemble 内首次登记后 Scheduler 重开仍可有界失败，不新增另一套后台 worker。数据与身份已提交的事实保留供下次启动。

正常过渡错误、真实存储/任务失败和内部身份不变量分别处理。V12 验收资源收束与目录/端口可再打开，不意味着首次成形被中断后必然补完。

## 取舍

保留已有首次成形算法、自然恢复、局部 ready 门禁和统一收尾；删除新增成员修复器、跨节点启动屏障、历史请求识别及泛化重试。失败时不清状态、不补造身份、不重放未知写。

## 后果

设计只承诺当前第一次启动、完整成形后的同版本重启和有界失败。阶段间正常拒绝不被升级为身份损坏；当前不变量与资源安全保持，未增加额外故障恢复或兼容能力。

实际结果：地址driver先行、分阶段就绪、创建资源交接与统一停止已落地；真实进程中的暂时不可达、换址发现及正常SIGTERM收束均有[验收记录](../../verify/design-review.md#真实进程证据)。首次成形中断后的有界失败仍是当前恢复边界。
