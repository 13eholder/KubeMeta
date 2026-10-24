# ADR-066：Server 单一发布点与阻塞执行边界

## 状态

已接受（2026-10-24，用户授权按 Server 全量审查报告实施全部修改，实施前）。

## 日期

2026-10-24

## 输入版本

依据 [Server 全量审查](../../spec/server-review.md) R1；OpenRaft 行为基线为项目已核实的 0.9.25。

## 上下文

Server 已有 service/node/peer/raft/mvcc 分层，但写结果确定性、快照 current、停止顺序和持久状态探测存在具体正确性风险。相同概念还分别由 metrics 与 AppliedView、native 错误与领域错误、三套 MVCC 后端和多套任务监督表达。快照已将部分文件工作移入阻塞任务，Raft 日志和启动资源准备却仍直接阻塞 runtime worker。

## 决定

### D1：结果确定性在写回执边界保守判定

读 Advance 与写 Txn 分开映射 OpenRaft 错误。写回执的 `ForwardToLeader` 不宣称确定未生效，保留 leader hint 并归入结果未知；只有确定未入队或确定未执行的失败才归为 NotAdmitted。ExecutionError 在发生点区分为 ReadUnavailable、NotAdmitted、OutcomeUnknown 等类型，codec 不再通过额外路径参数猜测类别。

### D2：SnapshotStore 只有一个 current，发布要么完整发生要么不发生

每 Region 仅保存一个 current 元数据项。过期判断、正式文件替换与 current 登记属于同一发布操作；Obsolete 不覆盖、不删除正式文件。快照序号恢复后从现有最大值的下一位开始。构建捕获不可变 MVCC 视图，在阻塞任务中流式编码记录；安装保留解码、校验、文件持久化、发布完整视图的顺序。

### D3：同步机制与异步边界固定分工

RocksDB、目录、身份文件和快照编解码使用同步句柄，在受控阻塞执行段运行；OpenRaft 要求的 AsyncRead/AsyncWrite/AsyncSeek 只在 SnapshotFile 边界适配。Raft 写调用保持顺序，日志落盘回调仍在真实同步写成功后恰好完成一次。文件错误统一使用 fs_err 的路径上下文。

### D4：停止先排空应用工作，再关闭 Raft

Node.begin_stop 只关闭新接纳与外部生产者。Node.stop 等待数据 TaskSet 稳定归零并保留错误，再逐组 shutdown Raft，最后由 Server 关闭监听和清理 Router。TaskSet 处理动态数据任务；固定 worker 共用监督与 join 辅助逻辑，不构造通用任务框架。

### D5：领域与发布视图各有唯一正本

command 非 codec 部分不持有 protobuf 类型，远端拒绝转换为中立类型。AppliedView 同时发布 MVCC、watermark、完整 LogId 与 membership；心跳的成员和应用信息从同一视图读取。生产 MVCC 仅保留 PrefixBackend，删除未启用的备选后端与命令空壳。

### D6：运行配置与并发故障按拥有者隔离

配置边界直接产生 SocketAddrV4、非零容量和有效时间间隔，后续模块不重复解析。Region 心跳按 Region 独立计数并并发交换，单 Region 故障不清零或阻塞其他 Region。通用连接 IO 与 Raft 服务分离，热路径键拆分不分配临时 Vec。

## 替代方案与后果

- 保留 `ForwardToLeader -> NotLeader`：代码更少，但会把冲突截断后的未知写误报为安全重试，拒绝。
- 先 rename 再判断快照新旧：无法避免重复 ID 覆盖 current，拒绝。
- 为所有存储操作自研异步封装：重复 Tokio/fs_err/RocksDB 已有机制，拒绝；仅保留明确阻塞执行边界。
- 合并所有任务为一种 supervisor：动态数据任务与固定 worker 的注册和关闭语义不同，拒绝大型抽象，仅复用固定 worker 的收尾逻辑。
- 同时保留三种 MVCC 后端：可用于性能探索，但当前没有生产选择依据，维护三份语义实现，拒绝。

本轮会改变内部错误类型、快照编码和配置 Rust 构造接口；项目处于 beta，不保留兼容 alias。性能收益不作未测量承诺，首要结果是正确性、资源边界和概念一致性。
