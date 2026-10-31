# 启动与身份重构实施计划

**版本**：R4
**状态**：R4已由主模型独立实现，行为验收与两条reviewer审查通过；2026-11-01经用户批准封版
**日期**：2026-10-31

本计划只安排当前系统首次运行与自身重启需要的改动。架构决定见 [ADR-070](../docs/adr/ADR-070-persistent-identity-runtime-address.md)、[ADR-071](../docs/adr/ADR-071-phased-startup-and-retry.md)，有效行为以 [Spec R4](../spec/startup-identity.md) 为准；任务和 AC 在 [todo.md](todo.md)。

## 1. 本轮重新审视的结论

| 设计项 | R4 处理 | 当前需求依据 |
|---|---|---|
| 历史身份文件/数据/请求检测与拒绝 | 删除，包括现有 Scheduler 旧 Bootstrap 拒绝链和专用测试 | 系统尚未运行，没有该类消费者或数据 |
| 本地额外版本字节、Scheduler 替代 Store 前缀 | 删除；直接编码当前值，复用现行 `0x04` 键与既有 helper | 不需要为辨别先前模型另开格式 |
| 强制新建 raft/storage.rs、移除 Store serde | 取消强制要求；SharedStorage 原位置扩充，只落必要标量/Region | 现有 owner 与封装已经足够 |
| Node 级 PeerConnections、跨未来多组共享、single-flight | 删除预设；现有 Factory 内共享成功缓存 | 足以覆盖当前重复 new_client 路径 |
| 任意新 leader 补 learner/续 joint 修复循环 | 删除新增活性承诺 | 复用首次成形与自然恢复；未满足条件允许原期限失败 |
| 元数据先持久化、当前缺身份 fail-fast | 保留 | 本实现自身即可产生提交先于建组的中间态 |
| 地址端口、driver 前移、当前缓存实例安全 | 保留最小实现 | 地址不落盘后仍需当前发现；不能让组等尚未运行的 driver |
| 当前请求安全、未知写不重放、stop 结清 | 保留 | 执行正确性与资源安全，与历史兼容无关 |

当前 Kubernetes/etcd 客户端语义、已有 proto 和 Server 入口能满足需求就复用；不为历史调用添加别名、适配器或拒绝分支，也不为消除旧名字顺手重命名无关结构。

## 2. 执行依赖

```mermaid
flowchart TD
    T1["TASK-001 R2基线已完成"] --> T12["TASK-012 R3范围收窄已完成"]
    T12 --> T13["TASK-013 R4当前需求重审"]
    T13 --> T2["TASK-002 领域描述"]
    T13 --> T4["TASK-004 Scheduler"]
    T13 --> T5["TASK-005 地址端口"]
    T2 --> T3["TASK-003 SharedStorage就地扩充"]
    T3 --> T7["TASK-007 首次成形/自然恢复"]
    T2 --> T7
    T4 --> T6["TASK-006 Client driver"]
    T5 --> T6
    T7 --> T8["TASK-008 Factory共享缓存"]
    T6 --> T8
    T4 --> T10["TASK-010 Go发现缓存"]
    T3 --> T9["TASK-009 启动/停止接线"]
    T4 --> T9
    T6 --> T9
    T7 --> T9
    T8 --> T9
    T9 --> T11["TASK-011 当前行为验收"]
    T10 --> T11
```

TASK-001/012/013 的设计完成证据保持。用户本轮要求主模型独立完成 TASK-002～TASK-011；只在代码完成后委派 reviewer，不使用其他 sub agent，Stage 保持 draft。

## 3. 实施批次与文件 owner

主模型按下列职责顺序完成一次当前模型切换并统一验证；本轮不委派可编辑子任务，不创建实现委派 Contract。代码完成后 reviewer 只读审查，主模型负责修复与最终验收。

| 切片 | 主要文件 | 边界 |
|---|---|---|
| 领域描述 | command/meta.rs、command/control.rs、context.rs 及直接消费者 | 复用 Region/Peer；只移除重复模型，不强制修改无关派生 |
| 本地持久化 | raft/log_store.rs 的 SharedStorage、必要 snapshot/store.rs inventory 与测试 | 不要求拆新存储文件，不改快照封装 |
| Scheduler | meta_store.rs、metadata.rs、service.rs 与对应测试 | 同一 owner 处理 claims/登记；删除历史 Bootstrap 分类/拒绝，复用现有键/codec |
| 地址端口/Client | 必要 command 端口、纯 codec、scheduler driver/heartbeat | 复用已有 revision 端口模式但独立队列；不新建第二套控制面 |
| Raft/网络 | peer.rs、raft/net.rs、wire.rs 与直接泛型消费者 | Factory 内最小缓存，无 Node 全局管理层、single-flight 或成员修复器 |
| 启动集成 | server.rs、node.rs、bootstrap.rs、bootstrap/topology.rs、bootstrap/node.rs | 统一 owner 持根出口；删除独立 identity.rs，当前创建/收尾一次交接 |
| Go 消费者 | runtime.go、kv.go、txn.go 与直接行为测试 | 当前发现/缓存安全，不改泛化写重放规则 |

本轮所有实现文件由主模型持有，测试 fixture 随消费路径同步迁移，不留同义别名、默认假身份或 no-op。上述职责边界继续约束依赖，未授予跨模块内部生产依赖。

## 4. 验收与不扩展的部分

有效验收为 Spec V01～V05、V07～V12；V06 的历史识别/拒绝要求撤销，不替换为新的历史检查。保留当前正常重开、当前缺身份/损坏、连接发现/并发、未知写和收尾证据。

首次成形算法复用现有实现。当前数据已有 vote/log 时不再次 initialize、不清状态；未满足完整成员/applied 门禁可按原期限失败。正常进程重启不扩展为任意成形中断点必然补完；V12 只验证真实收束与资源可重新打开。

快照仅承接 Node 类型变化，既有文件封装、records、CRC 与构建/传输/安装保持。地址暂不可发现、peer 尚未 stage/ready 或选主期间正常返回错误，由当前调用方按原预算处理，不建立原子开门。

## 5. 集成后执行的命令

本轮已执行的命令、场景和结果统一保存在 [review 记录](../verify/design-review.md#本轮实现与验证)；下表保留复验入口。

| 工作目录 | 命令/场景 | 目标 |
|---|---|---|
| 项目根 | `cargo test --locked --workspace --no-fail-fast` | 全工作区当前行为与必要状态边界，不因单目标失败跳过其他目标 |
| 项目根 | `cargo build --locked -p server -p scheduler --bins` | 当前真实进程入口 |
| client/go | `go test ./client/v3/... ./internal/compat/...` | 现有业务、重试、缓存与 Close |
| client/go | `go test -race ./client/v3/... ./internal/compat/...` | 工具链支持时检查当前并发 |
| client/go | 设置既有 `KUBEMETA_LIVE_SCHEDULER` 指向真实 Scheduler 后，`go test ./client/v3 -run '^TestLive' -count=1` | NotLeader、未登记发现重试、主动取消 Get/Txn 的连接隔离与独立读写 |
| client/go | `go build ./cmd/devstart` 后执行启动器 `-replicas=3 -base-port=33379` | 空状态首次真实 Range/CAS 与正常 SIGTERM；先确认独立端口可 bind |
| 独立临时目录 | 当前完整成形后正常停止/重开、换端点；同一个公开 Go Client | 当前实现重启与发现恢复，不用首次启动冒充重启 |
| 实际存储/Raft API | 元数据已提交但 pristine、已有初始化事实、当前缺身份/损坏及正常取消 | V03/V04/V12；不新增 joint 修复、故障注入或历史拒绝测试 |
| 当前文档 | 链接/索引/有效版本/任务依赖检查 | 只证明文档一致性 |

## 6. 交付门禁

变更只按当前模型落实到全部消费方；不增加历史识别/拒绝或未来框架。保留当前数据错误来源、身份不变量与结果确定性；不以版本过滤代替它们。

设计分歧、撤回项与实际结论在[review记录](../verify/design-review.md)留痕。有效任务和契约验收完成后，用户于2026-11-01批准封版；分批提交保持已审查实现内容不变。
