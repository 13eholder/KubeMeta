# 任务与验收条件

## TASK-001：建立 Stage 与审查正本

- [x] AC-01：保存 19 项完整审查，建立已接受 ADR、Plan、Todo 与 INDEX。
- [x] AC-02：实现期间所有偏离和验证写入当前 Stage，不追溯修改过往 Stage。

依赖：无。验证：文档与链接检查。范围：当前 Stage 文档。

## TASK-002：修正写结果与领域错误

- [x] AC-01：写回执 ForwardToLeader 归入 OutcomeUnknown 并保留 leader hint，读 Advance 保持 NotLeader。
- [x] AC-02：NotAdmitted/ReadUnavailable 在发生点定型，删除 UnavailablePath，codec 与 service 全部迁移。
- [x] AC-03：command 非 codec 不再持 native::Error，远端拒绝保留中立类别与诊断。

依赖：TASK-001。验证：command/peer 单元测试与 `cargo test -p server` 通过。范围：command、peer/execution、service。

## TASK-003：修复 current 快照发布

- [x] AC-01：Obsolete 不覆盖或删除正式 current；重复安装与重复构建保持可打开。
- [x] AC-02：恢复快照序号不复用，current 元数据只有一项。
- [x] AC-03：构建与安装共用同一发布规则，失败不部分发布。

依赖：TASK-001。验证：snapshot 真实文件测试通过，含重复 current 与重启序号场景。范围：raft/snapshot、state_machine。

## TASK-004：统一 Raft 持久化边界

- [x] AC-01：vote/committed/purged/log 任一存在均使 region_has_state=true。
- [x] AC-02：日志和 wire 尾随字节均返回类型化错误，不 panic、不静默接受。
- [x] AC-03：RocksDB 点查、迭代、同步写不在 runtime worker 执行；append 回调时序和一次完成保持。

依赖：TASK-001。验证：log_store/wire 测试、存储调用审阅和完整测试通过。范围：raft/log_store、raft/wire。

## TASK-005：先排空任务再关闭 Raft

- [x] AC-01：Node.stop 在 TaskSet 稳定归零后才 shutdown 各组。
- [x] AC-02：TaskSet 遇到取消错误仍继续消费至归零，并保留首个错误。
- [x] AC-03：begin_stop、单消费者和 panic fail-fast 语义保持。

依赖：TASK-002、TASK-004。验证：tasks/node 测试与关闭顺序审阅通过。范围：tasks、node。

## TASK-006：收敛 MVCC 与键拆分

- [x] AC-01：生产仅保留 PrefixBackend，删除 Backend trait、备选后端及未启用命令空壳。
- [x] AC-02：split_key 热路径不分配 Vec，现有资源前缀行为不变。
- [x] AC-03：删除相关 allow(dead_code/unused_imports)，无旧导出残留。

依赖：TASK-001。验证：mvcc/command 测试与 Clippy 通过。范围：mvcc、command。

## TASK-007：流式快照构建

- [x] AC-01：get_snapshot_builder 仅捕获不可变视图与元数据，不收集/排序完整 records。
- [x] AC-02：阻塞任务流式编码与解码记录，包含墓碑，严格拒绝损坏与尾随数据。
- [x] AC-03：恢复后的 MVCC、watermark、LogId 和 membership 与构建点一致。

依赖：TASK-003、TASK-006。验证：snapshot/state_machine 真实文件测试通过。范围：mvcc、raft/snapshot、state_machine。

## TASK-008：完整 AppliedView

- [x] AC-01：每次发布同时包含 MVCC、watermark、完整 LogId 与 membership。
- [x] AC-02：心跳的成员和应用信息读取同一视图，启动 membership 核对仍完整。
- [x] AC-03：恢复快照后立即发布完整视图。

依赖：TASK-007。验证：state_machine/peer 测试与完整集成测试通过。范围：raft/state_machine、peer。

## TASK-009：隔离 Region 心跳并收敛 Scheduler

- [x] AC-01：失败计数按 Region 独立，成功只清零本 Region。
- [x] AC-02：单 Region 建流/ACK 等待不阻塞其他 Region，readiness 代际关联保持。
- [x] AC-03：unary 重试与 TSO Allocate/Peek 共用实现，原 deadline、退避和取消语义不变。

依赖：TASK-002。验证：scheduler 现有测试和真实 Scheduler 关闭测试通过。范围：server/scheduler 模块。

## TASK-010：复用请求与 worker 生命周期

- [x] AC-01：读写共用一个 CallerLifetime，两个队列均用短临界区同步锁。
- [x] AC-02：固定 worker 的 stop/join/panic/cleanup 逻辑复用，TaskSet 动态任务语义不变。
- [x] AC-03：primary 与全部 cleanup 错误保留，panic 仍优先 fail-fast。

依赖：TASK-005、TASK-009。验证：tasks/server/scheduler 测试与关闭审阅通过。范围：peer/execution、tasks、server、scheduler。

## TASK-011：类型化配置与统一启动 I/O

- [x] AC-01：地址在配置边界解析，非零容量/间隔在入口拒绝，无后续重复解析 expect。
- [x] AC-02：config/bootstrap/identity 使用 fs_err，保留可操作 source 链。
- [x] AC-03：身份持久化、目录、DB 打开和状态扫描经受控阻塞执行段完成。

依赖：TASK-004。验证：config/bootstrap 测试与真实启动恢复测试通过。范围：config、bootstrap、server。

## TASK-012：中立连接 IO

- [x] AC-01：ConnectionIo/ConnectionSet 移出 Raft 服务，client/peer 共用中立实现。
- [x] AC-02：双 socket 使用同一 bind helper，先 bind 后 Scheduler 副作用保持。
- [x] AC-03：关闭连接并等待 tonic 服务结束的行为不变。

依赖：TASK-010、TASK-011。验证：server 连接关闭现有测试通过。范围：server 模块。

## TASK-013：综合验证、文档与 reviewer 闭环

- [x] AC-01：架构活文档同步实际行为，无过时双源描述；链接和 INDEX 本次检查通过。
- [x] AC-02：格式、编译、Clippy、允许的现有测试均取得本轮真实结果。
- [x] AC-03：reviewer 读取最终变更并完成对抗审查；全部阻断修复复审至明确一致，无开放问题。

依赖：TASK-002～012。验证：最终命令输出、reviewer 结论和 Stage 证据。
