# Spec：Scheduler TSO 与 Server 水位读写接入

**版本**：修订 4
**日期**：2026-10-17
**状态**：语义依据已获用户批准；本轮进行文档审查，代码尚未实现。

## 1. 目标、用户与完成定义

为 Kubernetes 存储适配提供真实全局 revision 来源，完成 Scheduler→Server→Raft→MVCC 的整体切换，使预分配号码、Region 已封闭水位、历史版本和对外响应具有一致语义。使用者是后续实施 agent、原型部署操作者和原生/Go 客户端开发者。

成功意味着 Tso 双向流真实运行，写使用外部 revision，Range 使用新鲜 peek 与水位屏障，所有相关错误、取消、分页和生产装配完成迁移，且本次验收有真实证据。只有 handler、schema 或可编译结构不能算完成。

上游决定为 [ADR-053](../docs/adr/ADR-053-tso-watermark-read-write.md)。完整协议、状态转移、并发规则及安全论证集中在[自包含实施设计](../../../design/tso-scheduler-server-implementation.md)。实施设计保持可独立交接，不添加对其他文档的依赖；本 Spec 负责阶段要求、验证安排与交付边界。

## 2. 前提与范围

固定前提：单节点、单 Store、单 voter；动态 cluster/store/region/peer 身份；Region 范围 `[/registry/, /registry0)`，epoch `(1,1)`；peer_url 仅登记；Store 空目录启动，MVCC 不恢复。继续先 bind 不 listen、完成元数据装配与首 RegionHeartbeat ACK 后 listen 的启动顺序。

Scheduler TSO 元数据独立持久化，正常重开从持久化上界继续。此项只证明 TSO 号码不复用，不能扩展成整个 Store 数据恢复、旧 Scheduler 格式迁移或不停机升级。

| 纳入 | 排除 |
|---|---|
| Tso 运行时、持久化上界与全局串行化 | ID allocator 的语义重构 |
| Server TSO 句柄、合批、有序写提案 | Go 客户端自行取号或承担读屏障 |
| F、Advance、RevisionReject、稀疏历史读 | Watch、Lease、Compact、Split、补副本 |
| deadline、取消、回执与 permit 生命周期 | 快照、多节点 Raft、容灾、旧日志兼容 |
| 当前调用方、活文档与行为测试同步 | 修改已封版阶段、无关项目或公共依赖升级 |

## 3. 阶段要求

以下条目是实施设计在本阶段的投影；不得借简写省略其边界。

| 要求 | 必须满足的行为 | 设计章节 | 验收编号 |
|---|---|---|---|
| R01 全局发号 | C/H 分离，先 durable 后发布，初始 C=1，按下界取区间；窗口只持久化上界 | 3、4 | AC01～AC03 |
| R02 数值与协议 | 有符号范围，计算时溢出 fail-fast；peek/count 模式、负下界拒绝、FIFO 响应、常量区间计算 | 4.3、5 | AC04、AC05 |
| R03 写语义 | MVCC 消费 r；有效无变更写推进 F 与头 revision；旧号拒绝无业务效果 | 7.1、7.2 | AC06、AC07 |
| R04 读屏障 | Advance max 幂等，完整 AppliedView，正常不足等待、成功屏障后缺失 fail-fast | 8 | AC08、AC10 |
| R05 Range | 新鲜 C 与快照 R 分离；FutureRevision 基于 C；稀疏快照、空库、KV 实际版本和分页稳定 | 9 | AC09、AC10、AC12、AC15 |
| R06 并发与取消 | 发出前冻结 peek 批次；按取号次序 admission；取消不串流、不回收、不提前释放在途 permit | 6、7.3 | AC11、AC13 |
| R07 错误与重提 | 原 deadline；TSO 可废号重取；仅 RevisionReject 首次外最多 3 次重提；区分 NotAdmitted/OutcomeUnknown | 6.3、7.3 | AC07、AC13 |
| R08 生产装配 | 真 TSO 句柄注入；TSO 下界直接取 F，不复用心跳日志进度；保持现有心跳语义，无本地发号回退 | 11 | AC14 |
| R09 保持边界 | 原生 KV 校验分工与路由门禁保持；原生负 revision 仍成功空结果；不扩大业务范围 | 1、2、9 | AC15 |

共享语义必须先冻结再分派代码：Raft Txn 携带 r、Advance 携带 T、内部结果可区分 RevisionReject、AppliedView 共同承载 F/MVCC/LogId/membership、TSO 调用具有原绝对 deadline。领域类型不得依赖 proto/tonic。精确 Rust 签名及装配输入已整理为[接口输入修订 2](./interfaces.md)，随 Plan/Contract 提交批准；未获批准前不并行分派可写任务。该接口细化保持既定外部行为，不新增恢复或心跳语义。

## 4. 当前代码与目标落点

| 文件/结构 | 当前职责或事实 | 目标变化 |
|---|---|---|
| `scheduler/src/service.rs` 的 Tso handler | 立即 UNIMPLEMENTED | 有界、顺序、一请求一响应，协议拒绝与 fatal 分开 |
| `scheduler/src/allocator.rs` 的 Allocator | u64 ID 与每批 issued 状态 | 只读参考提交生命周期；保留原 ID 行为 |
| `scheduler/src/meta_store.rs`、`metadata.rs` | 编码存储与硬状态提交 | 增加 TSO 上界记录和统一提交，不能绕过 poison |
| 拟新增 Scheduler TSO 业务状态 | 尚不存在 | 共同串行化 C/H、窗口计算、取消安全发布 |
| `server/src/scheduler.rs` | 控制面与心跳客户端 | 新增 TSO exchange 和有界合批/流关联能力 |
| `server/src/bootstrap.rs`、`server/src/server.rs`、node 装配 | 创建 Peer 与生命周期监督 | 注入窄句柄、监督任务收束，保持原启动门禁 |
| `server/src/peer.rs` 的 Peer 写/读路径 | 直接提案与 ensure_linearizable | 有序取号、确定性换号重提、peek/Advance 和终态 permit |
| `server/src/command.rs` 的 RaftCommand/RaftOutcome | 旧 Txn 形状 | 显式 r、Advance、RevisionReject；同步所有调用方 |
| `server/src/raft/state_machine.rs` 的 StateMachine/AppliedView | MVCC 加 LogId 发布 | StateMachine 唯一持有 F，按日志转移并完整发布 |
| `server/src/mvcc/state_machine.rs` 的 MvccStateMachine | apply 内部 revision+1 | 显式消费 r；无变化不生成版本；去掉本地发号 |
| MVCC 读取路径、`server/src/service/kv.rs` | 当前 view revision 与响应 | 稀疏快照可读，头 revision 与 KV 实际版本分离 |
| `client/go/internal/compat` 与相关客户端调用方 | 结果解码、错误分类、请求路由 | 核对分页与错误映射；不引入 TSO 请求 |

修改应覆盖必要模块根导出、配置装配和测试调用方，不机械局限于表中主文件；越过本 Spec 职责范围则先报告。此表是目标定位，不是尚未建立的多 agent 写权限分配。

## 5. 技术栈、工程风格与依赖

Rust edition 2024，现有 workspace 使用 Tokio 1、tonic/prost 0.14、OpenRaft =0.9.25（storage-v2、serde）、bincode 2、ArcSwap、imbl 和共享 RocksDB crate。Go module 为 `github.com/13eholder/KubeMeta/client`，声明 Go 1.25。依赖以现有 Cargo.lock/go.mod 为准，不为了本轮升级依赖。

生产模块依赖方向：Peer 消费网络模块根导出的窄句柄，node 仅负责装配传递；网络模块不反向持有 node/peer/raft；raft→mvcc/command，mvcc→command；service 经 node/command/peer 处理请求而不直接扫描 MVCC。

真实代码风格示例来自现有 `server/src/raft/state_machine.rs`：

```rust
pub(crate) fn load(&self) -> Arc<AppliedView> {
    self.published.load_full()
}
```

沿用不透明 reader 出口和不可变视图，不对外暴露可变 State。可见性默认收紧；不新增代码注释，迁移保留已有注释，随删除失效路径清除绑定的过时说明。真实运行错误保留来源，内部不变量和 TSO 溢出按明确边界 fail-fast。测试使用现有 `test_<场景>_<行为>` 命名，不新增生产注入钩子。

## 6. 项目结构与命令

| 目录 | 用途 |
|---|---|
| `scheduler/src/`、`scheduler/tests/` | Scheduler 业务与测试 |
| `server/src/`、`server/tests/unit/`、`server/tests/` | 数据路径、镜像单元测试、跨模块集成测试 |
| `protos/kubemeta/`、`crates/` | 共享 wire 与基础机制；生成物由生成流程维护 |
| `client/go/` | Go 兼容客户端、开发启动器与模块测试 |
| 本阶段的 `spec/`、`docs/adr/`、`verify/` | 阶段规格、决定与本轮证据 |

后续实现的完整命令如下。本轮文档审查不运行构建/测试，不把未来命令当作已通过证据。

| 工作目录 | 命令 | 目的 |
|---|---|---|
| 项目根 | `cargo build --workspace --bins` | 构建真实服务二进制 |
| 项目根 | `cargo fmt --all -- --check` | 集成后格式检查 |
| 项目根 | `cargo test -p scheduler` | Scheduler 单包行为 |
| 项目根 | `cargo test -p server` | Server 单元及集成行为 |
| 项目根 | `cargo test --workspace` | 集成后 workspace 回归 |
| 项目根 | `cargo clippy --workspace --all-targets -- -D warnings` | 集成后静态检查 |
| `client/go/` | `go test ./...` | Go 客户端与转换回归 |
| `client/go/` | `go test -race ./...` | Go 并发回归 |
| `client/go/` | `go run ./cmd/devstart` | 启动真实冷启动开发部署；仅供实现后正式场景使用 |

开发启动器使用本轮临时工作目录和默认端口 2379/2380/2381，退出时收束自身子进程并删除自身目录。运行前确认端口可用，不删除用户目录、不重用已有 Store 业务状态；启动器启动成功本身不证明 TSO 语义通过。

## 7. 验收与验证策略

完整 AC01～AC15 的输入、结果定义唯一维护在自包含实施设计第 13 节。本 Spec 的 R01～R09 表映射到全部 AC；后续 Task 必须继承稳定编号，不重新编号或缩减边界。

| 验证分组 | 对应 AC | 证据要求 |
|---|---|---|
| Scheduler 状态/协议 | AC01～AC05 | 实际端点与记录状态、拒绝前后无副作用、正常重开、受检边界 |
| Raft/MVCC 转移 | AC06～AC10 | 显式日志输入与版本结果、同一视图的一致性、有效空操作和拒绝区别 |
| 并发与生命周期 | AC07、AC11、AC13 | 可重现的调度边界、关联次序、deadline 和 permit 终态 |
| Range/Client | AC09、AC10、AC12、AC15 | 稀疏历史、固定分页快照、头/KV 分离与参数职责 |
| 生产集成 | AC14 及相关 AC | 真实 Scheduler、Server、客户端的 Range/CAS 输出，证明不依赖测试装配 |

测试边界：确定性单元测试与真实正常路径集成；不做故障注入、模拟集群、崩溃恢复实验或用 mock 回声替代行为证据。源码字符串、私有命名和纯转发断言不是验收；不得通过生产测试开关改变执行语义。旧测试因语义切换失效时更新消费者可见的行为断言，纯实现细节/文字绑定的测试应删除，不重新固定新文字。

TSO 正常重开验收仅打开关闭 Scheduler 的真实元数据，不重新启动有业务数据的 Store。边界算术与状态机非法候选可直接在单元层构造；不能把正常输入测试扩张成故障注入套件。

具体场景脚本、Rust 测试符号与多 agent Contract 在实现规划时确定。最终记录命令、退出状态、日志路径、各 AC 的真实结果与未运行项；未验证项不能记为通过。

## 8. 三层权限与实施门禁

**始终做到**：

- 一次切换全部生产调用方，删除本地自增和旧数据读屏障路径；保留 Peer 启动就绪所需的 Raft 能力。
- 先同步已批准的不变量变化与依赖白名单，再编写依赖这些变化的代码；每类事实更新唯一活文档正本。
- 将输出结果、异常路径和取消一起纳入生命周期；执行有界、可观察的错误传播。
- 集成后验证本次产物，更新当前阶段证据和真实实现状态。

**先请求裁定或授权**：

- 改变已冻结的外部语义、校验责任、恢复范围或公开 proto。
- 新增依赖、通用框架、范围外功能，或需要触碰已封版阶段/无关项目。
- 当前源码不能建立本文受信前提，且继续实现需要另设兼容或恢复机制。

**永远不在本阶段做**：

- 无 TSO 时退回本地 revision、旧 peek 或旧视图。
- 结果未知时重放业务写，回收已分配号码，取消后提前释放在途 permit。
- 把未运行测试、旧阶段证据或 reviewer 同意当成实现验收。
- 未获得代码执行授权、未冻结共享接口就分派可写 agent；只读文档审查不需要代码 Contract。

## 9. 当前状态与交付物

已批准的产品与正确性决策无剩余开放项。窗口步长、内部队列容量、精确 Rust 签名及文件内组织属于既定语义内的实施规划，不由执行者重新选择协议。

阶段语义文档已完成 reviewer 审查；当前按用户指令补齐[Plan](../tasks/plan.md)、[Task](../tasks/todo.md)、精确接口与任务契约。全部任务尚未执行，契约初始 DRAFT，待计划/接口批准及各自门禁核对后转 READY。代码与功能验收属于后续实施；本阶段保持 draft，不预填 COMPLETED 或功能通过状态。
