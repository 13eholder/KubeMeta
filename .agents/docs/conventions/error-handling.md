# 错误处理原则与模式

**范围**：当前 KubeMeta 单节点、单 voter Multiple-Raft 骨架；覆盖内部装配、外部请求、启动/运行失败与存储适配。**来源与状态**：系统不变量已裁定；Stage 007 的 ADR/Spec/Task 已获用户整体接受并于 2026-09-23 实施验收（`ConfigLoadError`/`BindError` 已落地）。下文为约定行为；`Server::serve` 导出签名不在薄包装范围。

## 先按失败性质决定行动

| 失败性质 | 处理模式 | 实例与边界 |
|---|---|---|
| 内部不变量破坏 | 在发现处 fail-fast，不返回普通可恢复 `Result` 并继续服务 | 重复/非法/重叠 Region 描述、重复 Peer 登记、为未描述 Region 创建 Peer；同组线性读屏障成功后完整已发布应用水位落后；落盘成功回调先于同步写入或回调重复/遗漏 |
| 外部请求失败 | 返回可捕获的类型化请求错误，在服务边界显式转换为 gRPC 状态 | 未注册 Region（含 0）当前为 `Unavailable`；路由 Region 与 Peer 不匹配为 `RegionMismatch`→`Internal`，**不是**不变量 panic；越界 key 为 `KeyOutOfRegion`→`FailedPrecondition` |
| 真实运行失败 | 尽快返回实际可达的错误与诊断，不以不变量 panic 代替 | 配置读/解析、目录创建、DB 打开/编解码、Raft 初始化/就绪、网络绑定；库函数立即返回，启动入口立即停止启动并报告可得来源链。直接 DB 打开可保留原始错误；经 OpenRaft storage trait 的 DB 故障只保留其 `StorageError`/`AnyError` 诊断快照 |
| 业务正常结果 | 保持业务返回值，不生成系统错误 | Txn compare 失败、删除不存在的 key 不推进业务 revision；未来 revision 数值上限不在当前范围 |

这里的 **fail-fast** 指不能继续处理被破坏的不变量，不规定每种构建模式使用哪种进程退出机制。真实启动失败也应快速终止启动：库层返回错误与 CLI 立即退出并不矛盾（当前 CLI 对启动失败逐层输出 source 链后 `exit(1)`）。调用栈可用于辅助定位，但不能代替在第三方接口边界实际可得的 I/O/DB/Raft 诊断；不得把库内部所有真实故障改成 panic。受信部署前提（单 voter、Region 1、启动前空目录）不是运行时已验证的保证，不借错误改造补做空目录校验或恢复机制。

## 类型与来源边界

1. **最小透明包装**：库导出 `Config::load` 与 `Server::bind` 返回可分类错误（已落地）。按实际可达的底层 Rust 类型包装，`source()` 指向所持有的错误；`Config::load` 的来源是 `std::io::Error` 和 `toml::de::Error`，`Server::bind` 涉及 `std::io::Error`、直接 DB 打开的 RocksDB 错误及 OpenRaft 实际返回类型（已按 openraft 0.9.25 源码核验并冻结，见 Stage 007 TASK-002 合同）。若几个操作同样返回 `std::io::Error`（如目录与套接字），**不因阶段不同而增加公开变体**；仅当调用方确有不同处置动作时另议阶段信息。
2. 不从错误字符串、布尔标志或错误链 downcast 推导公开类别；不把不同原始错误统一装入 `Box<dyn Error>`/`anyhow::Error`，迫使调用方 downcast 才能进行常规分类。多个底层类型需要一个返回类型时，使用只透明持有来源的最小枚举或必要组合层；不为每个纯转发函数创造同义错误层。`anyhow` 可以用于最后只需报告、不再按类别决策的出口；本阶段不改 `Server::serve` 公开签名。
3. **第三方来源有边界**：直接 `SharedStorage::open` 的 DB 打开失败可保留原始 `rust_rocksdb::Error`；`RaftLogStore` 内保留 `LogStoreError` 的 DB/codec 来源，但 OpenRaft storage trait 出口按规定转换为 `StorageError`。OpenRaft `AnyError` 只保存类型名/文本等诊断快照，不持有可 downcast 的原始 RocksDB 错误对象；`Server::bind` 接到这类失败时只能透明包装 OpenRaft 返回的错误和可得诊断，不承诺还原已丢失的 DB source。

下例示意薄包装的形态；已落地类型以 `server/src/lib.rs` 与 `config.rs` 的实际定义为准：

```rust
#[derive(Debug, thiserror::Error)]
pub enum ConfigLoadError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Toml(#[from] toml::de::Error),
}
```

## 请求、复制与回调的结果确定性

- 写入按 permit/admission、成功入队后的回执等待、应用结果区分。当前单 voter 普通 Txn 的 OpenRaft 回执内层拒绝可按已核实路径归 `Unavailable`；外层 receiver 丢失或 admission 后超时是 `OutcomeUnknown`，当前映射 `DeadlineExceeded`，**不能据超时断言未提交或承诺盲目安全重试**。此内层拒绝结论不推广到多节点 `ForwardToLeader` 的所有路径。admission 成功后 permit 与 receiver 的转交不可引入提前释放容量的 await。
- 读屏障失败/超时返回可捕获 `Unavailable`，不能无屏障读旧视图；屏障成功后同组 `AppliedView.last_applied` 必须达到完整 `read_log_id`，不是仅比较 index 或 MVCC revision，不达标 fail-fast。状态机 apply 返回前应发布包含应用进度的完整视图，Blank/Membership/无业务变化也要推进进度。
- `RaftLogStore::append` 成功回调必须发生在约定的同步持久化之后，每次恰好一次；真实写/codec 失败要经 `StorageError` 出口传播，不能作为 panic。失败回调与返回值使用同一次 `StorageError` 转换的同一 Logs/Write 分类；日志落盘不等于已实现 MVCC 崩溃恢复。

## 实施与核验门禁

Stage 007 已完成迁移（2026-09-23 四任务验收）：`Config::load -> Result<Config, ConfigLoadError::{Io,Toml}>`、`Server::bind -> Result<Server, BindError>`（七变体与调用方清单见 Stage 007 TASK-002 合同及 local://TASK-002-type-freeze.md）；`create_peer` 未描述 ID fail-fast；`SharedStorage::open` 直返 `rust_rocksdb::Error`；`Server::serve` 保持 `anyhow::Result`（最终报告出口，符合第 2 条豁免）。后续若再出现可恢复化倒退或同源 I/O 拆阶段变体，按本文与不变量纠正。验证要求不变：分别证明内部冲突 fail-fast、请求错误可捕获、真实启动失败立即退出并按路径保留直接来源或 OpenRaft 诊断快照、写结果未知不被误判及回调时序；不以错误措辞或无意义 mock echo 代替行为证据。

**优先级**：[系统不变量与错误边界](../architecture/invariants.md)裁定具体不变量，优先于本文；[Stage 007 ADR-036](../stages/007-error-and-invariants/docs/adr/ADR-036-error-boundaries-and-invariants.md)记录本轮决策与验收状态；[OpenRaft 0.9.25](../domain/openraft.md)记录特定版本下回执、屏障与存储 trait 的核实事实。阅读链接不是完成本约定的前提，上述规则与适用限制均已在正文写出。
